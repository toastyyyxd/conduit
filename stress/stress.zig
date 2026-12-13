const std = @import("std");
const build_options = @import("build_options");
const conduit = @import("conduit");

const Item = u64;
const CAP: u64 = 4096;
const MAX_BATCH: usize = 16;
const ID_SHIFT: u6 = 48;
const SEQUENCE_MASK: u64 = (@as(u64, 1) << ID_SHIFT) - 1;

fn Queue(comptime concurrency: anytype, comptime ordering: anytype) type {
    return conduit.Conduit(.{
        .Item = Item,
        .structure = .aos,
        .concurrency = concurrency,
        .ordering = ordering,
        .priority = .exact_wait,
        .ExternalMutable = []Item,
        .ExternalImmutable = []const Item,
        .Internal = conduit.View(Item),
    });
}

const SpscFifo = Queue(.spsc, .fifo);
const MpscFifo = Queue(.mpsc, .fifo);
const SpmcFifo = Queue(.spmc, .fifo);
const MpmcFifo = Queue(.mpmc, .fifo);
const SpscUnordered = Queue(.spsc, .unordered);
const MpscUnordered = Queue(.mpsc, .unordered);
const SpmcUnordered = Queue(.spmc, .unordered);
const MpmcUnordered = Queue(.mpmc, .unordered);

fn nowNs(io: std.Io) u64 {
    return @intCast(std.Io.Clock.awake.now(io).toNanoseconds());
}

fn pinTo(cpu: usize) void {
    var set: std.os.linux.cpu_set_t = @splat(0);
    set[cpu / @bitSizeOf(usize)] = @as(usize, 1) << @intCast(cpu % @bitSizeOf(usize));
    std.os.linux.sched_setaffinity(0, &set) catch {};
}

fn Aggregates(comptime producers: usize) type {
    return struct {
        count: [producers]u64 = @splat(0),
        sum: [producers]u64 = @splat(0),
        xor: [producers]u64 = @splat(0),
        last: [producers]u64 = @splat(0),
        seen: [producers]bool = @splat(false),
        violations: u64 = 0,
    };
}

fn expectedSum(last_seq_exclusive: u64) u64 {
    // Divide an even factor before multiplication. Dividing the wrapped product
    // loses every overflow bit and fails once long runs produce enough items.
    if (last_seq_exclusive % 2 == 0) {
        return (last_seq_exclusive / 2) *% (last_seq_exclusive -% 1);
    }
    return last_seq_exclusive *% ((last_seq_exclusive -% 1) / 2);
}

fn expectedXor(last_seq_exclusive: u64) u64 {
    // XOR of 0..n-1.
    return switch (last_seq_exclusive % 4) {
        0 => 0,
        1 => last_seq_exclusive -% 1,
        2 => 1,
        else => last_seq_exclusive,
    };
}

fn runConfig(io: std.Io, comptime Q: type, comptime producers: usize, comptime consumers: usize, comptime name: []const u8, duration_s: u32) !void {
    const allocator = std.heap.page_allocator;
    const bytes = Q.sizeOf(CAP);
    const alignment = comptime std.mem.Alignment.fromByteUnits(Q.alignOf());
    const mem = try allocator.alignedAlloc(u8, alignment, bytes);
    defer allocator.free(mem);
    const ring = Q.initInSlice(mem, CAP);

    var stop_producers = std.atomic.Value(bool).init(false);
    var stop_consumers = std.atomic.Value(bool).init(false);
    var produced_total = std.atomic.Value(u64).init(0);
    var consumed_total = std.atomic.Value(u64).init(0);
    var errors = std.atomic.Value(u64).init(0);
    var per_producer: [producers]std.atomic.Value(u64) = undefined;
    for (&per_producer) |*p| p.* = std.atomic.Value(u64).init(0);
    var aggregates: [consumers]Aggregates(producers) = undefined;
    for (&aggregates) |*a| a.* = .{};

    const Ctx = struct {
        ring: *Q,
        stop_producers: *std.atomic.Value(bool),
        stop_consumers: *std.atomic.Value(bool),
        produced: *std.atomic.Value(u64),
        consumed: *std.atomic.Value(u64),
        errors: *std.atomic.Value(u64),
        per_producer: *[producers]std.atomic.Value(u64),

        fn producer(ctx: *@This(), id: usize, slot: usize) void {
            pinTo(slot);
            var buf: [MAX_BATCH]Item = undefined;
            var seq: u64 = 0;
            var batch: usize = 1;
            var call: usize = 0;
            while (!ctx.stop_producers.load(.acquire)) {
                for (0..batch) |i| {
                    buf[i] = (@as(u64, @intCast(id)) << ID_SHIFT) | ((seq + i) & SEQUENCE_MASK);
                }
                var wrote: u64 = 0;
                if (id == 0 and call % 5 == 0) {
                    if (comptime Q == MpscFifo or Q == MpmcFifo) {
                        if (ctx.ring.pushPriority(buf[0..batch])) wrote = batch;
                    } else if (ctx.ring.push(buf[0..batch])) {
                        wrote = batch;
                    }
                } else if (call % 7 == 0) {
                    if (ctx.ring.push(buf[0..batch])) wrote = batch;
                } else {
                    wrote = ctx.ring.pushSome(buf[0..batch]);
                }
                if (wrote == 0) {
                    std.atomic.spinLoopHint();
                } else {
                    seq +%= wrote;
                    _ = ctx.produced.fetchAdd(wrote, .monotonic);
                    _ = ctx.per_producer[id].fetchAdd(wrote, .monotonic);
                    batch = switch (batch) {
                        1 => 2,
                        2 => 4,
                        4 => 8,
                        8 => 16,
                        else => 1,
                    };
                }
                call += 1;
            }
        }

        fn consumer(ctx: *@This(), slot: usize, agg: *Aggregates(producers)) void {
            pinTo(slot);
            var buf: [MAX_BATCH]Item = undefined;
            var empty_checks: usize = 0;
            while (true) {
                const n = ctx.ring.popSome(buf[0..]);
                if (n == 0) {
                    if (ctx.stop_consumers.load(.acquire)) {
                        empty_checks += 1;
                        if (empty_checks > 64) return;
                    }
                    std.atomic.spinLoopHint();
                    continue;
                }
                empty_checks = 0;
                for (buf[0..@intCast(n)]) |value| {
                    const id = @as(usize, @intCast(value >> ID_SHIFT));
                    const seq = value & SEQUENCE_MASK;
                    if (id >= producers) {
                        agg.violations += 1;
                        continue;
                    }
                    if (agg.seen[id]) {
                        // This consumer must see each producer's items in increasing order.
                        if (seq <= agg.last[id]) agg.violations += 1;
                    } else {
                        agg.seen[id] = true;
                    }
                    agg.last[id] = seq;
                    agg.count[id] +%= 1;
                    agg.sum[id] +%= seq;
                    agg.xor[id] ^= seq;
                }
                _ = ctx.consumed.fetchAdd(n, .monotonic);
            }
        }
    };

    var ctx = Ctx{
        .ring = ring,
        .stop_producers = &stop_producers,
        .stop_consumers = &stop_consumers,
        .produced = &produced_total,
        .consumed = &consumed_total,
        .errors = &errors,
        .per_producer = &per_producer,
    };

    var threads: [producers + consumers]std.Thread = undefined;
    var spawned: usize = 0;
    for (0..producers) |i| {
        threads[spawned] = try std.Thread.spawn(.{}, Ctx.producer, .{ &ctx, i, i });
        spawned += 1;
    }
    for (0..consumers) |i| {
        threads[spawned] = try std.Thread.spawn(.{}, Ctx.consumer, .{ &ctx, producers + i, &aggregates[i] });
        spawned += 1;
    }

    const duration_ns = @as(u64, duration_s) * std.time.ns_per_s;
    const report_ns = std.math.clamp(duration_ns / 10, std.time.ns_per_s, 60 * std.time.ns_per_s);
    const start = nowNs(io);
    var next_report = start + report_ns;
    var early_error = false;
    while (true) {
        const now = nowNs(io);
        if (now - start >= duration_ns) break;
        if (errors.load(.monotonic) > 0) {
            early_error = true;
            break;
        }
        if (now >= next_report) {
            const items = consumed_total.load(.monotonic);
            const secs = @as(f64, @floatFromInt(now - start)) / 1e9;
            std.debug.print("  [{s}] {d:.0}s {d} items {d:.2} M items/s\n", .{ name, secs, items, @as(f64, @floatFromInt(items)) / secs / 1e6 });
            next_report += report_ns;
        }
        // Sleep rather than spin so the coordinator does not steal a worker core.
        std.Io.sleep(io, std.Io.Duration.fromMilliseconds(10), .awake) catch {};
    }
    const elapsed = nowNs(io) - start;
    stop_producers.store(true, .release);
    for (threads[0..producers]) |t| t.join();
    // Producers are joined, so draining is bounded: let consumers finish the ring.
    stop_consumers.store(true, .release);
    for (threads[producers..]) |t| t.join();

    var failures: u64 = 0;
    var consumed_by_producer: [producers]u64 = @splat(0);
    for (&aggregates) |*agg| {
        failures += agg.violations;
        for (0..producers) |id| {
            consumed_by_producer[id] +%= agg.count[id];
        }
    }
    var consumed_sum: u64 = 0;
    for (0..producers) |id| {
        const n = per_producer[id].load(.monotonic);
        consumed_sum +%= consumed_by_producer[id];
        if (consumed_by_producer[id] != n) failures += 1;
        var got_sum: u64 = 0;
        var got_xor: u64 = 0;
        for (&aggregates) |*agg| {
            got_sum +%= agg.sum[id];
            got_xor ^= agg.xor[id];
        }
        if (got_sum != expectedSum(n)) failures += 1;
        if (got_xor != expectedXor(n)) failures += 1;
    }
    const produced = produced_total.load(.monotonic);
    const drained = consumed_total.load(.monotonic);
    if (drained != produced or consumed_sum != produced) failures += 1;
    if (!ring.isStable()) failures += 1;
    if (ring.estimateCountLower() != 0 or ring.estimateCountHigher() != 0) failures += 1;

    var payload: [64]Item = undefined;
    for (&payload, 0..) |*v, i| v.* = @as(u64, i) + 1;
    while (!ring.push(payload[0..])) std.atomic.spinLoopHint();
    const dst_mem = try allocator.alignedAlloc(u8, alignment, bytes);
    defer allocator.free(dst_mem);
    const dst = Q.initInSlice(dst_mem, CAP);
    if (!dst.import(ring)) failures += 1;
    var moved: [64]Item = undefined;
    if (dst.pop(moved[0..]))
        for (moved, payload) |got, want| if (got != want) {
            failures += 1;
        };
    if (!ring.isStable() or !dst.isStable()) failures += 1;

    const items_per_second = @as(f64, @floatFromInt(produced)) / (@as(f64, @floatFromInt(elapsed)) / 1e9);
    std.debug.print(
        "{s:<16} {d:>5}s produced={d} consumed={d} {d:.2} M items/s failures={d}{s}\n",
        .{ name, duration_s, produced, drained, items_per_second / 1e6, failures, if (early_error) " (aborted on first error)" else "" },
    );
    if (failures != 0) {
        std.debug.print("STRESS FAILED: {s} reported {d} invariant violations\n", .{ name, failures });
        return error.StressFailed;
    }
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const duration_s = @max(build_options.duration_s, 1);
    const wanted = build_options.config;
    std.debug.print("conduit stress: config={s} duration={d}s\n", .{ wanted, duration_s });

    var ran_any = false;
    inline for (.{
        .{ "spsc_fifo", SpscFifo, 1, 1 },
        .{ "mpsc_fifo", MpscFifo, 2, 1 },
        .{ "spmc_fifo", SpmcFifo, 1, 2 },
        .{ "mpmc_fifo", MpmcFifo, 2, 2 },
        .{ "spsc_unordered", SpscUnordered, 1, 1 },
        .{ "mpsc_unordered", MpscUnordered, 2, 1 },
        .{ "spmc_unordered", SpmcUnordered, 1, 2 },
        .{ "mpmc_unordered", MpmcUnordered, 2, 2 },
    }) |spec| {
        const name = spec[0];
        const Q = spec[1];
        const producers = spec[2];
        const consumers = spec[3];
        if (std.mem.eql(u8, wanted, "all") or std.mem.eql(u8, wanted, name)) {
            try runConfig(io, Q, producers, consumers, name, duration_s);
            ran_any = true;
        }
    }
    if (!ran_any) {
        std.debug.print("unknown config {s}; expected one of: all, spsc_fifo, mpsc_fifo, spmc_fifo, mpmc_fifo, spsc_unordered, mpsc_unordered, spmc_unordered, mpmc_unordered\n", .{wanted});
        return error.UnknownConfig;
    }
    std.debug.print("conduit stress: ok\n", .{});
}
