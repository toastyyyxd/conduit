const std = @import("std");
const conduit = @import("conduit");

const Conduit = conduit.Conduit;
const View = conduit.View;
const Item = u64;
const ItemBytes = @sizeOf(Item);

const CAPACITY: u64 = 4096;
const CONTENTION_CAPACITY: u64 = 16;
const REPS: usize = 3;
const WARMUP_FRACTION: usize = 8;
const BUDGET_NS: u64 = 30 * std.time.ns_per_s;

const CONTENTION_WINDOW_NS: u64 = 400 * std.time.ns_per_ms;
const CONTENTION_SMT_WINDOW_NS: u64 = 800 * std.time.ns_per_ms;

/// Keeps consumed payloads observable so the compiler cannot delete the copies.
var checksum_sink = std.atomic.Value(u64).init(0);

fn QueueWithPriority(comptime concurrency: anytype, comptime ordering: anytype, comptime priority: anytype) type {
    return Conduit(.{
        .Item = Item,
        .structure = .aos,
        .concurrency = concurrency,
        .ordering = ordering,
        .priority = priority,
        .ExternalMutable = []Item,
        .ExternalImmutable = []const Item,
        .Internal = View(Item),
    });
}

fn Queue(comptime concurrency: anytype, comptime ordering: anytype) type {
    return QueueWithPriority(concurrency, ordering, .none);
}

fn PriorityQueue(comptime concurrency: anytype) type {
    return QueueWithPriority(concurrency, .fifo, .exact_wait);
}

fn allocQueue(comptime Q: type, capacity: u64) ![]u8 {
    return std.heap.page_allocator.alignedAlloc(
        u8,
        std.mem.Alignment.fromByteUnits(Q.alignOf()),
        Q.sizeOf(capacity),
    );
}

fn nowNs(io: std.Io) u64 {
    return @intCast(std.Io.Clock.awake.now(io).toNanoseconds());
}

// std.Io has no affinity API; pinning is inherently OS specific.
fn pinTo(cpu: usize) void {
    var set: std.os.linux.cpu_set_t = @splat(0);
    set[cpu / @bitSizeOf(usize)] = @as(usize, 1) << @intCast(cpu % @bitSizeOf(usize));
    std.os.linux.sched_setaffinity(0, &set) catch {};
}

fn sleepNs(io: std.Io, ns: u64) void {
    std.Io.sleep(io, std.Io.Duration.fromNanoseconds(@intCast(ns)), .awake) catch {};
}

const ClaimKind = enum { some, exact, priority };

const Timing = struct {
    median_ns: u64,
    min_ns: u64,
    max_ns: u64,

    fn throughput(self: Timing, items: usize) f64 {
        return @as(f64, @floatFromInt(items)) * 1e9 / @as(f64, @floatFromInt(self.median_ns));
    }
};

fn Harness(
    comptime Q: type,
    comptime producers: usize,
    comptime consumers: usize,
    comptime batch: usize,
    comptime capacity: u64,
    comptime claim: ClaimKind,
) type {
    return struct {
        fn producer(ring: *Q, go: *std.atomic.Value(bool), per_producer: usize, base: u64, id: usize, slot: usize) void {
            pinTo(slot);
            var buf: [batch]Item = undefined;
            while (!go.load(.acquire)) std.atomic.spinLoopHint();
            var sent: usize = 0;
            var next = base;
            while (sent < per_producer) {
                const n = @min(batch, per_producer - sent);
                for (0..n) |i| buf[i] = next + i;
                var wrote: u64 = 0;
                if (comptime claim == .some) {
                    wrote = ring.pushSome(buf[0..n]);
                } else if (comptime claim == .exact) {
                    if (ring.push(buf[0..n])) wrote = n;
                } else {
                    if (id == 0) {
                        if (ring.pushPriority(buf[0..n])) wrote = n;
                    } else if (ring.push(buf[0..n])) {
                        wrote = n;
                    }
                }
                if (wrote == 0) {
                    std.atomic.spinLoopHint();
                } else {
                    sent += @intCast(wrote);
                    next += wrote;
                }
            }
        }

        fn consumer(ring: *Q, go: *std.atomic.Value(bool), consumed: *std.atomic.Value(usize), total: usize, slot: usize) void {
            pinTo(slot);
            var buf: [batch]Item = undefined;
            while (!go.load(.acquire)) std.atomic.spinLoopHint();
            var sum: u64 = 0;
            while (consumed.load(.monotonic) < total) {
                const n = ring.popSome(buf[0..]);
                if (n == 0) {
                    std.atomic.spinLoopHint();
                } else {
                    for (buf[0..@intCast(n)]) |value| sum +%= value;
                    _ = consumed.fetchAdd(@intCast(n), .monotonic);
                }
            }
            _ = checksum_sink.fetchAdd(sum, .monotonic);
        }

        fn run(io: std.Io, mem: []u8, total: usize, deadline: u64) !?Timing {
            std.debug.assert(total % producers == 0);
            var elapsed: [REPS]u64 = undefined;
            var measured: usize = 0;
            for (&elapsed) |*sample| {
                if (nowNs(io) >= deadline) break;
                const ring = Q.initInSlice(mem, capacity);
                var go = std.atomic.Value(bool).init(false);
                var consumed = std.atomic.Value(usize).init(0);

                var threads: [producers + consumers]std.Thread = undefined;
                var spawned: usize = 0;
                for (0..producers) |i| {
                    const base = @as(u64, @intCast(i)) * @as(u64, @intCast(total));
                    threads[spawned] = try std.Thread.spawn(.{}, producer, .{
                        ring, &go, total / producers, base, i, i,
                    });
                    spawned += 1;
                }
                for (0..consumers) |i| {
                    threads[spawned] = try std.Thread.spawn(.{}, consumer, .{
                        ring, &go, &consumed, total, producers + i,
                    });
                    spawned += 1;
                }

                const start = nowNs(io);
                go.store(true, .release);
                for (threads[0..spawned]) |t| t.join();
                sample.* = nowNs(io) - start;
                measured += 1;
            }

            if (measured == 0) return null;
            const samples = elapsed[0..measured];
            std.sort.pdq(u64, samples, {}, std.sort.asc(u64));
            return .{
                .median_ns = samples[measured / 2],
                .min_ns = samples[0],
                .max_ns = samples[samples.len - 1],
            };
        }
    };
}

fn measureRow(comptime H: type, io: std.Io, mem: []u8, total: usize, deadline: u64) !?Timing {
    if (nowNs(io) >= deadline) return null;
    _ = try H.run(io, mem, total / WARMUP_FRACTION, deadline);
    return H.run(io, mem, total, deadline);
}

fn latencyRun(io: std.Io, comptime Q: type, measured: usize) ![]u64 {
    const warmup: usize = 10_000;
    const total = warmup + measured;

    const req_mem = try allocQueue(Q, CAPACITY);
    defer std.heap.page_allocator.free(req_mem);
    const resp_mem = try allocQueue(Q, CAPACITY);
    defer std.heap.page_allocator.free(resp_mem);
    const req = Q.initInSlice(req_mem, CAPACITY);
    const resp = Q.initInSlice(resp_mem, CAPACITY);
    const samples = try std.heap.page_allocator.alloc(u64, measured);
    errdefer std.heap.page_allocator.free(samples);

    const Echo = struct {
        fn run(a: *Q, b: *Q, n: usize) void {
            pinTo(1);
            var v: [1]Item = undefined;
            var done: usize = 0;
            while (done < n) {
                if (a.pop(v[0..])) {
                    std.mem.doNotOptimizeAway(v[0]);
                    while (!b.push(v[0..])) std.atomic.spinLoopHint();
                    done += 1;
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };

    pinTo(0);
    const echo = try std.Thread.spawn(.{}, Echo.run, .{ req, resp, total });
    var msg: [1]Item = undefined;
    var v: [1]Item = undefined;
    for (0..total) |i| {
        msg[0] = nowNs(io);
        const start = msg[0];
        while (!req.push(msg[0..])) std.atomic.spinLoopHint();
        while (!resp.pop(v[0..])) std.atomic.spinLoopHint();
        std.mem.doNotOptimizeAway(v[0]);
        if (i >= warmup) samples[i - warmup] = nowNs(io) - start;
    }
    echo.join();
    return samples;
}

fn percentile(samples: []const u64, p: usize) u64 {
    return samples[(samples.len - 1) * p / 100];
}

const ContentionRun = struct {
    items: u64,
    retries: u64,
    designated_items: u64,
    designated_retries: u64,
};

const ContentionTiming = struct {
    items_per_second: f64,
    ns_per_item: f64,
    retries_per_item: f64,
    designated_share: f64,
    designated_retries_per_item: f64,
    spread: f64,
};

fn contentionWindow(
    io: std.Io,
    comptime Q: type,
    mem: []u8,
    comptime producers: usize,
    comptime consumers: usize,
    comptime claim: ClaimKind,
    window_ns: u64,
) !ContentionRun {
    const ring = Q.initInSlice(mem, CONTENTION_CAPACITY);
    var go = std.atomic.Value(bool).init(false);
    var stop = std.atomic.Value(bool).init(false);
    var consumed = std.atomic.Value(u64).init(0);
    var retries = std.atomic.Value(u64).init(0);
    var designated_items = std.atomic.Value(u64).init(0);
    var designated_retries = std.atomic.Value(u64).init(0);

    const Ctx = struct {
        fn producer(
            r: *Q,
            go_flag: *std.atomic.Value(bool),
            stop_flag: *std.atomic.Value(bool),
            retry_count: *std.atomic.Value(u64),
            designated_count: *std.atomic.Value(u64),
            designated_retry_count: *std.atomic.Value(u64),
            id: usize,
            slot: usize,
        ) void {
            pinTo(slot);
            var buf: [1]Item = undefined;
            while (!go_flag.load(.acquire)) std.atomic.spinLoopHint();
            var value: u64 = @as(u64, @intCast(id)) << 32;
            while (!stop_flag.load(.acquire)) {
                buf[0] = value;
                var wrote: u64 = 0;
                if (comptime claim == .some) {
                    wrote = r.pushSome(buf[0..]);
                } else if (comptime claim == .exact) {
                    if (r.push(buf[0..])) wrote = 1;
                } else if (id == 0) {
                    if (r.pushPriority(buf[0..])) wrote = 1;
                } else if (r.push(buf[0..])) {
                    wrote = 1;
                }
                if (wrote == 0) {
                    _ = retry_count.fetchAdd(1, .monotonic);
                    if (id == 0) _ = designated_retry_count.fetchAdd(1, .monotonic);
                    std.atomic.spinLoopHint();
                } else {
                    if (id == 0) _ = designated_count.fetchAdd(1, .monotonic);
                    value +%= 1;
                }
            }
        }

        fn consumer(
            r: *Q,
            go_flag: *std.atomic.Value(bool),
            stop_flag: *std.atomic.Value(bool),
            consumed_count: *std.atomic.Value(u64),
            retry_count: *std.atomic.Value(u64),
            slot: usize,
        ) void {
            pinTo(slot);
            var buf: [1]Item = undefined;
            while (!go_flag.load(.acquire)) std.atomic.spinLoopHint();
            var sum: u64 = 0;
            var idle: usize = 0;
            while (true) {
                if (r.popSome(buf[0..]) != 0) {
                    sum +%= buf[0];
                    idle = 0;
                    _ = consumed_count.fetchAdd(1, .monotonic);
                } else {
                    _ = retry_count.fetchAdd(1, .monotonic);
                    std.atomic.spinLoopHint();
                    if (stop_flag.load(.acquire)) {
                        idle += 1;
                        if (idle > 8) break;
                    }
                }
            }
            _ = checksum_sink.fetchAdd(sum, .monotonic);
        }
    };

    var threads: [producers + consumers]std.Thread = undefined;
    var spawned: usize = 0;
    for (0..producers) |i| {
        threads[spawned] = try std.Thread.spawn(.{}, Ctx.producer, .{
            ring, &go, &stop, &retries, &designated_items, &designated_retries, i, i,
        });
        spawned += 1;
    }
    for (0..consumers) |i| {
        threads[spawned] = try std.Thread.spawn(.{}, Ctx.consumer, .{
            ring, &go, &stop, &consumed, &retries, producers + i,
        });
        spawned += 1;
    }

    go.store(true, .release);
    sleepNs(io, window_ns);
    const items = consumed.load(.monotonic);
    const retry_count = retries.load(.monotonic);
    const designated_count = designated_items.load(.monotonic);
    const designated_retry_count = designated_retries.load(.monotonic);
    stop.store(true, .release);
    for (threads[0..spawned]) |t| t.join();
    return .{
        .items = items,
        .retries = retry_count,
        .designated_items = designated_count,
        .designated_retries = designated_retry_count,
    };
}

fn contentionRow(
    io: std.Io,
    comptime Q: type,
    comptime producers: usize,
    comptime consumers: usize,
    comptime claim: ClaimKind,
) !ContentionTiming {
    const window_ns = if (producers + consumers > 8) CONTENTION_SMT_WINDOW_NS else CONTENTION_WINDOW_NS;
    const mem = try allocQueue(Q, CONTENTION_CAPACITY);
    defer std.heap.page_allocator.free(mem);

    _ = try contentionWindow(io, Q, mem, producers, consumers, claim, window_ns / 2);
    var runs: [REPS]ContentionRun = undefined;
    for (&runs) |*run| run.* = try contentionWindow(io, Q, mem, producers, consumers, claim, window_ns);

    var items: [REPS]u64 = undefined;
    var retries: [REPS]u64 = undefined;
    var designated_items: [REPS]u64 = undefined;
    var designated_retries: [REPS]u64 = undefined;
    for (runs, 0..) |run, i| {
        items[i] = run.items;
        retries[i] = run.retries;
        designated_items[i] = run.designated_items;
        designated_retries[i] = run.designated_retries;
    }
    std.sort.pdq(u64, &items, {}, std.sort.asc(u64));
    std.sort.pdq(u64, &retries, {}, std.sort.asc(u64));
    std.sort.pdq(u64, &designated_items, {}, std.sort.asc(u64));
    std.sort.pdq(u64, &designated_retries, {}, std.sort.asc(u64));

    const median_items = items[REPS / 2];
    const median_retries = retries[REPS / 2];
    const median_designated_items = designated_items[REPS / 2];
    const median_designated_retries = designated_retries[REPS / 2];
    const window_s = @as(f64, @floatFromInt(window_ns)) / 1e9;
    const count = @as(f64, @floatFromInt(median_items));
    return .{
        .items_per_second = count / window_s,
        .ns_per_item = if (median_items == 0) std.math.inf(f64) else @as(f64, @floatFromInt(window_ns)) / count,
        .retries_per_item = if (median_items == 0) std.math.inf(f64) else @as(f64, @floatFromInt(median_retries)) / count,
        .designated_share = if (median_items == 0) 0 else @as(f64, @floatFromInt(median_designated_items)) / count * 100.0,
        .designated_retries_per_item = if (median_designated_items == 0) std.math.inf(f64) else @as(f64, @floatFromInt(median_designated_retries)) / @as(f64, @floatFromInt(median_designated_items)),
        .spread = if (median_items == 0) 0 else @as(f64, @floatFromInt(items[REPS - 1] - items[0])) / count * 100.0,
    };
}

const BenchMode = struct {
    name: []const u8,
    Q: type,
    producers: usize,
    consumers: usize,
    claim: ClaimKind = .some,
};

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    pinTo(4);
    const bench_start = nowNs(io);
    const deadline = bench_start + BUDGET_NS;

    const modes = .{
        BenchMode{ .name = "spsc fifo", .Q = Queue(.spsc, .fifo), .producers = 1, .consumers = 1 },
        BenchMode{ .name = "mpsc fifo", .Q = Queue(.mpsc, .fifo), .producers = 2, .consumers = 1 },
        BenchMode{ .name = "mpsc fifo exact", .Q = Queue(.mpsc, .fifo), .producers = 2, .consumers = 1, .claim = .exact },
        BenchMode{ .name = "mpsc fifo priority", .Q = PriorityQueue(.mpsc), .producers = 2, .consumers = 1, .claim = .priority },
        BenchMode{ .name = "spmc fifo", .Q = Queue(.spmc, .fifo), .producers = 1, .consumers = 2 },
        BenchMode{ .name = "mpmc fifo", .Q = Queue(.mpmc, .fifo), .producers = 2, .consumers = 2 },
        BenchMode{ .name = "mpmc fifo exact", .Q = Queue(.mpmc, .fifo), .producers = 2, .consumers = 2, .claim = .exact },
        BenchMode{ .name = "mpmc fifo priority", .Q = PriorityQueue(.mpmc), .producers = 2, .consumers = 2, .claim = .priority },
        BenchMode{ .name = "spsc unordered", .Q = Queue(.spsc, .unordered), .producers = 1, .consumers = 1 },
        BenchMode{ .name = "mpsc unordered", .Q = Queue(.mpsc, .unordered), .producers = 2, .consumers = 1 },
        BenchMode{ .name = "spmc unordered", .Q = Queue(.spmc, .unordered), .producers = 1, .consumers = 2 },
        BenchMode{ .name = "mpmc unordered", .Q = Queue(.mpmc, .unordered), .producers = 2, .consumers = 2 },
    };
    const batches = .{ 1, 8, 64, 256 };

    std.debug.print(
        "Conduit throughput, AoS {d} B items, ring {d} slots, {d} reps (median)\n",
        .{ ItemBytes, CAPACITY, REPS },
    );
    std.debug.print(
        "{s:<18} {s:>5} {s:>14} {s:>10} {s:>9} {s:>12}\n",
        .{ "mode", "batch", "M items/s", "ns/item", "GB/s", "spread" },
    );
    inline for (modes) |mode| {
        inline for (batches) |batch| {
            const total: usize = if (batch == 1) 2_000_000 else 8_000_000;
            const H = Harness(mode.Q, mode.producers, mode.consumers, batch, CAPACITY, mode.claim);
            const mem = try allocQueue(mode.Q, CAPACITY);
            defer std.heap.page_allocator.free(mem);
            if (try measureRow(H, io, mem, total, deadline)) |t| {
                const ops: f64 = t.throughput(total);
                const ns_per_item: f64 = @as(f64, @floatFromInt(t.median_ns)) / @as(f64, @floatFromInt(total));
                const spread: f64 = @as(f64, @floatFromInt(t.max_ns - t.min_ns)) /
                    @as(f64, @floatFromInt(t.median_ns)) * 100.0;
                std.debug.print(
                    "{s:<18} {d:>5} {d:>14.3} {d:>10.2} {d:>9.2} {d:>11.1}%\n",
                    .{ mode.name, batch, ops / 1e6, ns_per_item, ops * @as(f64, @floatFromInt(ItemBytes)) / 1e9, spread },
                );
            } else {
                std.debug.print("{s:<18} {d:>5} {s}\n", .{ mode.name, batch, "skipped (budget)" });
            }
        }
    }

    // Producer 0 uses pushPriority in the priority row and push in the exact
    // row. All other producers use push in both rows, so only producer 0's wait
    // moves from the caller into the queue. Internal priority spins are not
    // external retries and therefore do not inflate the retry counters.
    std.debug.print(
        "\nPriority admission: MPMC FIFO, 4P1C full, batch 1, ring {d} slots\n",
        .{CONTENTION_CAPACITY},
    );
    std.debug.print(
        "{s:<18} {s:>12} {s:>12} {s:>16} {s:>16}\n",
        .{ "producer 0", "M items/s", "share", "own retries/item", "all retries/item" },
    );
    const priority_modes = .{
        BenchMode{ .name = "exact", .Q = Queue(.mpmc, .fifo), .producers = 4, .consumers = 1, .claim = .exact },
        BenchMode{ .name = "priority", .Q = PriorityQueue(.mpmc), .producers = 4, .consumers = 1, .claim = .priority },
    };
    inline for (priority_modes) |mode| {
        if (nowNs(io) < deadline) {
            const t = try contentionRow(io, mode.Q, mode.producers, mode.consumers, mode.claim);
            std.debug.print(
                "{s:<18} {d:>12.3} {d:>11.1}% {d:>16.2} {d:>16.2}\n",
                .{ mode.name, t.items_per_second / 1e6, t.designated_share, t.designated_retries_per_item, t.retries_per_item },
            );
        } else {
            std.debug.print("{s:<18} {s}\n", .{ mode.name, "skipped (budget)" });
        }
    }

    // Ring 16 and batch 1: producers stay full, consumers stay empty, and both
    // sides collide on the claim path. 4P1C and 1P4C cover each backpressure
    // direction, and 8P8C puts every pair on SMT siblings.
    std.debug.print("\nMaximum contention: MPMC, batch 1, ring {d} slots\n", .{CONTENTION_CAPACITY});
    std.debug.print(
        "{s:<22} {s:>12} {s:>10} {s:>12} {s:>9}\n",
        .{ "topology", "M items/s", "ns/item", "external retries/item", "spread" },
    );
    const contention_modes = .{
        BenchMode{ .name = "4P4C fifo", .Q = Queue(.mpmc, .fifo), .producers = 4, .consumers = 4 },
        BenchMode{ .name = "4P4C unordered", .Q = Queue(.mpmc, .unordered), .producers = 4, .consumers = 4 },
        BenchMode{ .name = "4P1C fifo (full)", .Q = Queue(.mpmc, .fifo), .producers = 4, .consumers = 1 },
        BenchMode{ .name = "4P1C unordered (full)", .Q = Queue(.mpmc, .unordered), .producers = 4, .consumers = 1 },
        BenchMode{ .name = "1P4C fifo (empty)", .Q = Queue(.mpmc, .fifo), .producers = 1, .consumers = 4 },
        BenchMode{ .name = "1P4C unordered (empty)", .Q = Queue(.mpmc, .unordered), .producers = 1, .consumers = 4 },
        BenchMode{ .name = "8P8C fifo (SMT)", .Q = Queue(.mpmc, .fifo), .producers = 8, .consumers = 8 },
        BenchMode{ .name = "8P8C unordered (SMT)", .Q = Queue(.mpmc, .unordered), .producers = 8, .consumers = 8 },
    };
    inline for (contention_modes) |mode| {
        if (nowNs(io) < deadline) {
            const t = try contentionRow(io, mode.Q, mode.producers, mode.consumers, .some);
            std.debug.print(
                "{s:<22} {d:>12.3} {d:>10.2} {d:>12.2} {d:>8.1}%\n",
                .{ mode.name, t.items_per_second / 1e6, t.ns_per_item, t.retries_per_item, t.spread },
            );
        } else {
            std.debug.print("{s:<22} {s}\n", .{ mode.name, "skipped (budget)" });
        }
    }

    std.debug.print("\nPing-pong handoff latency, 2 SPSC rings, 1 item in flight\n", .{});
    std.debug.print("{s:<18} {s:>8} {s:>8} {s:>8} {s:>8}\n", .{ "mode", "p50 us", "p90 us", "p99 us", "max us" });
    const latency_modes = .{
        BenchMode{ .name = "spsc fifo", .Q = Queue(.spsc, .fifo), .producers = 1, .consumers = 1 },
        BenchMode{ .name = "spsc unordered", .Q = Queue(.spsc, .unordered), .producers = 1, .consumers = 1 },
    };
    inline for (latency_modes) |mode| {
        if (nowNs(io) < deadline) {
            const samples = try latencyRun(io, mode.Q, 200_000);
            defer std.heap.page_allocator.free(samples);
            std.sort.pdq(u64, samples, {}, std.sort.asc(u64));
            std.debug.print(
                "{s:<18} {d:>8.3} {d:>8.3} {d:>8.3} {d:>8.3}\n",
                .{
                    mode.name,
                    @as(f64, @floatFromInt(percentile(samples, 50))) / 1e3,
                    @as(f64, @floatFromInt(percentile(samples, 90))) / 1e3,
                    @as(f64, @floatFromInt(percentile(samples, 99))) / 1e3,
                    @as(f64, @floatFromInt(percentile(samples, 100))) / 1e3,
                },
            );
        } else {
            std.debug.print("{s:<18} {s}\n", .{ mode.name, "skipped (budget)" });
        }
    }
    std.debug.print("\nbench wall time: {d:.2} s\n", .{
        @as(f64, @floatFromInt(nowNs(io) - bench_start)) / 1e9,
    });
}
