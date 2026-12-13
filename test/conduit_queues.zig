const std = @import("std");
const conduit = @import("conduit");
const Conduit = conduit.Conduit;
const View = conduit.View;

fn allocQueue(comptime Q: type, capacity: u64) ![]u8 {
    return std.heap.page_allocator.alignedAlloc(
        u8,
        std.mem.Alignment.fromByteUnits(Q.alignOf()),
        Q.sizeOf(capacity),
    );
}

fn mark(seen: []std.atomic.Value(u8), failures: *std.atomic.Value(usize), index: usize) void {
    if (seen[index].swap(1, .monotonic) != 0) {
        _ = failures.fetchAdd(1, .monotonic);
    }
}

// ---------------------------------------------------------------------------
// Configs under test.
// ---------------------------------------------------------------------------

const U32AosMpmcFifo = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .mpmc,
    .ordering = .fifo,
    .cross_cluster = true,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const U32AosMpmcFifoPriority = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .mpmc,
    .ordering = .fifo,
    .priority = .exact_wait,
    .cross_cluster = true,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const U32AosMpscFifo = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .mpsc,
    .ordering = .fifo,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const U32AosSpmcFifo = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .spmc,
    .ordering = .fifo,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const U64AosSpscFifo = Conduit(.{
    .Item = u64,
    .structure = .aos,
    .concurrency = .spsc,
    .ordering = .fifo,
    .cross_cluster = false,
    .ExternalMutable = []u64,
    .ExternalImmutable = []const u64,
    .Internal = View(u64),
});

const U32AosSpscUnordered = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .spsc,
    .ordering = .unordered,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const Job = struct {
    payload: u64,
    load: u32,
};
const JobExternalMutable = struct {
    payload: []u64,
    load: []u32,
};
const JobExternalImmutable = struct {
    payload: []const u64,
    load: []const u32,
};
const JobInternal = struct {
    payload: View(u64),
    load: View(u32),
};

const SoaJobMpmcUnordered = Conduit(.{
    .Item = Job,
    .structure = .soa,
    .concurrency = .mpmc,
    .ordering = .unordered,
    .cross_cluster = false,
    .ExternalMutable = JobExternalMutable,
    .ExternalImmutable = JobExternalImmutable,
    .Internal = JobInternal,
});

const SoaJobSpscFifo = Conduit(.{
    .Item = Job,
    .structure = .soa,
    .concurrency = .spsc,
    .ordering = .fifo,
    .cross_cluster = false,
    .ExternalMutable = JobExternalMutable,
    .ExternalImmutable = JobExternalImmutable,
    .Internal = JobInternal,
});

// api

test "aos mpmc fifo transfers and estimates" {
    const Q = U32AosMpmcFifoPriority;
    const capacity: u64 = 32;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var in: [16]u32 = undefined;
    for (&in, 0..) |*v, i| v.* = @intCast(i);

    try std.testing.expect(ring.push(in[0..16]));
    try std.testing.expectEqual(@as(u64, 8), ring.pushSome(in[0..8]));
    try std.testing.expect(!ring.push(in[0..16])); // no room for 16
    try std.testing.expect(ring.pushPriority(in[0..4]));
    try std.testing.expectEqual(@as(u64, 4), ring.pushSome(in[0..4]));
    // The previous four pushes filled all 32 slots: tiered claims fit nothing.
    try std.testing.expectEqual(@as(u64, 0), ring.pushTiered(2, .{ 8, 4 }, in[0..8]));
    try std.testing.expectEqual(@as(u64, 0), ring.pushTiered(2, .{ 2, 1 }, in[0..2]));

    var out: [32]u32 = undefined;
    try std.testing.expectEqual(@as(u64, 8), ring.popSome(out[0..8]));
    try std.testing.expect(ring.pop(out[0..4]));
    try std.testing.expectEqual(@as(u64, 4), ring.popSome(out[0..4]));
    try std.testing.expect(ring.popPriority(out[0..2]));
    try std.testing.expectEqual(@as(u64, 4), ring.popTiered(2, .{ 4, 2 }, out[0..4]));
    try std.testing.expectEqual(@as(u64, 2), ring.popTiered(2, .{ 2, 1 }, out[0..2]));
    const drained = ring.popSome(out[0..32]);
    try std.testing.expectEqual(@as(u64, 8), drained);

    try std.testing.expect(ring.isStable());
    try std.testing.expectEqual(@as(u64, 0), ring.estimateCountLower());
    try std.testing.expectEqual(@as(u64, 0), ring.estimateCountHigher());
}

test "callbacks see runtime-free views and errors still consume" {
    const Q = U32AosMpmcFifoPriority;
    const capacity: u64 = 32;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var next: u32 = 100;
    var produced: u64 = 0;
    produced += ring.produceSome(4, &next, void, struct {
        fn run(counter: *u32, view: View(u32)) void {
            for (view.first) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
            for (view.second) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
        }
    }.run);
    try std.testing.expectEqual(@as(u64, 4), produced);
    try std.testing.expect(ring.producePriority(2, &next, void, struct {
        fn run(counter: *u32, view: View(u32)) void {
            for (view.first) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
            for (view.second) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
        }
    }.run));
    try std.testing.expectEqual(@as(u64, 2), ring.produceTiered(2, .{ 2, 1 }, &next, void, struct {
        fn run(counter: *u32, view: View(u32)) void {
            for (view.first) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
            for (view.second) |*slot| {
                slot.* = counter.*;
                counter.* += 1;
            }
        }
    }.run));

    var sum: u64 = 0;
    const Sum = struct {
        fn run(total: *u64, view: View(u32)) void {
            for (view.first) |v| total.* += v;
            for (view.second) |v| total.* += v;
        }
    };
    try std.testing.expect(ring.computePriority(4, &sum, void, Sum.run));
    try std.testing.expectEqual(@as(u64, 100 + 101 + 102 + 103), sum);

    sum = 0;
    try std.testing.expectEqual(@as(u64, 2), ring.computeSome(2, &sum, void, Sum.run));
    try std.testing.expectEqual(@as(u64, 104 + 105), sum);

    const Fail = struct {
        fn run(_: void, _: View(u32)) error{Boom}!void {
            return error.Boom;
        }
    };
    const remaining_before = ring.estimateCountHigher();
    try std.testing.expectError(error.Boom, ring.compute(2, {}, error{Boom}, Fail.run));
    try std.testing.expectEqual(remaining_before - 2, ring.estimateCountHigher());
}

test "import moves a stable source ring" {
    const Q = U32AosMpmcFifo;
    const capacity: u64 = 16;
    const src_mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(src_mem);
    const dst_mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(dst_mem);
    const src = Q.initInSlice(src_mem, capacity);
    const dst = Q.initInSlice(dst_mem, capacity);

    var data: [6]u32 = .{ 10, 11, 12, 13, 14, 15 };
    try std.testing.expect(src.push(data[0..]));
    try std.testing.expect(dst.import(src));
    try std.testing.expectEqual(@as(u64, 6), dst.estimateCountLower());
    try std.testing.expectEqual(@as(u64, 0), src.estimateCountLower());

    var out: [6]u32 = undefined;
    try std.testing.expectEqual(@as(u64, 6), dst.popSome(out[0..]));
    for (out, data) |got, expected| {
        try std.testing.expectEqual(expected, got);
    }
}

test "soa single-thread transposition and fifo single-role layout" {
    const Q = SoaJobSpscFifo;
    const capacity: u64 = 16;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var payload = [8]u64{ 1, 2, 3, 4, 5, 6, 7, 8 };
    var load = [8]u32{ 10, 20, 30, 40, 50, 60, 70, 80 };
    try std.testing.expect(ring.push(.{ .payload = payload[0..8], .load = load[0..8] }));

    var out_payload: [8]u64 = undefined;
    var out_load: [8]u32 = undefined;
    try std.testing.expectEqual(@as(u64, 5), ring.popSome(.{
        .payload = out_payload[0..5],
        .load = out_load[0..5],
    }));
    for (out_payload[0..5], out_load[0..5], 1..6) |got_payload, got_load, i| {
        try std.testing.expectEqual(@as(u64, i), got_payload);
        try std.testing.expectEqual(@as(u32, @intCast(i * 10)), got_load);
    }
    try std.testing.expect(ring.isStable());
}

// single role should still use counters

const SPSC_TOTAL: u64 = 50_000;
const MPSC_PER_PRODUCER: u32 = 10_000;
const MPSC_PRODUCERS: usize = 2;
const MPSC_TOTAL: usize = MPSC_PRODUCERS * @as(usize, MPSC_PER_PRODUCER);
const SPMC_TOTAL: u64 = 30_000;
const MPMC_PER_PRODUCER: u32 = 8_000;
const MPMC_PRODUCERS: usize = 2;
const MPMC_CONSUMERS: usize = 2;
const MPMC_TOTAL: usize = MPMC_PRODUCERS * @as(usize, MPMC_PER_PRODUCER);
const SOA_PER_PRODUCER: u64 = 8_000;
const SOA_PRODUCERS: usize = 2;
const SOA_CONSUMERS: usize = 2;
const SOA_TOTAL: usize = SOA_PRODUCERS * @as(usize, SOA_PER_PRODUCER);

fn spscProducer(ring: *U64AosSpscFifo) void {
    var next: u64 = 0;
    while (next < SPSC_TOTAL) {
        var buf: [16]u64 = undefined;
        const n: usize = @intCast(@min(@as(u64, 16), SPSC_TOTAL - next));
        for (0..n) |i| buf[i] = next + i;
        const wrote = ring.pushSome(buf[0..n]);
        if (wrote == 0) {
            std.atomic.spinLoopHint();
        } else {
            next += wrote;
        }
    }
}

test "spsc fifo concurrent preserves order (regression)" {
    const Q = U64AosSpscFifo;
    const capacity: u64 = 64;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const producer = try std.Thread.spawn(.{}, spscProducer, .{ring});
    var out: [32]u64 = undefined;
    var got: u64 = 0;
    var mismatches: usize = 0;
    while (got < SPSC_TOTAL) {
        const n = ring.popSome(out[0..]);
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (0..n) |i| {
            if (out[i] != got) mismatches += 1;
            got += 1;
        }
    }
    producer.join();
    try std.testing.expectEqual(@as(usize, 0), mismatches);
}

fn mpscProducer(ring: *U32AosMpscFifo, producer_id: u32) void {
    var next: u32 = 0;
    while (next < MPSC_PER_PRODUCER) {
        var buf: [8]u32 = undefined;
        const n: usize = @intCast(@min(@as(u32, 8), MPSC_PER_PRODUCER - next));
        for (0..n) |i| buf[i] = (producer_id << 24) | (next + @as(u32, @intCast(i)));
        const wrote = ring.pushSome(buf[0..n]);
        if (wrote == 0) {
            std.atomic.spinLoopHint();
        } else {
            next += @intCast(wrote);
        }
    }
}

test "mpsc fifo concurrent delivers every value once (regression)" {
    const Q = U32AosMpscFifo;
    const capacity: u64 = 256;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), MPSC_TOTAL);
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    var threads: [MPSC_PRODUCERS]std.Thread = undefined;
    for (&threads, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, mpscProducer, .{ ring, @as(u32, @intCast(i)) });
    }

    var failures = std.atomic.Value(usize).init(0);
    var out: [16]u32 = undefined;
    var got: usize = 0;
    while (got < MPSC_TOTAL) {
        const n = ring.popSome(out[0..]);
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (out[0..@intCast(n)]) |value| {
            const producer_id = value >> 24;
            const sequence = value & 0x00FF_FFFF;
            const index = @as(usize, producer_id) * MPSC_PER_PRODUCER + @as(usize, sequence);
            mark(seen, &failures, index);
            got += 1;
        }
    }
    for (&threads) |*t| t.join();
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
}

fn spmcProducer(ring: *U32AosSpmcFifo) void {
    var next: u64 = 0;
    while (next < SPMC_TOTAL) {
        var buf: [8]u32 = undefined;
        const n: usize = @intCast(@min(@as(u64, 8), SPMC_TOTAL - next));
        for (0..n) |i| buf[i] = @as(u32, @intCast(next + i));
        const wrote = ring.pushSome(buf[0..n]);
        if (wrote == 0) {
            std.atomic.spinLoopHint();
        } else {
            next += wrote;
        }
    }
}

fn spmcConsumer(
    ring: *U32AosSpmcFifo,
    seen: []std.atomic.Value(u8),
    consumed: *std.atomic.Value(usize),
    failures: *std.atomic.Value(usize),
) void {
    var out: [16]u32 = undefined;
    while (consumed.load(.monotonic) < SPMC_TOTAL) {
        const n = ring.popSome(out[0..]);
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (out[0..@intCast(n)]) |value| {
            mark(seen, failures, @as(usize, value));
        }
        _ = consumed.fetchAdd(@intCast(n), .monotonic);
    }
}

test "spmc fifo concurrent delivers every value once (regression)" {
    const Q = U32AosSpmcFifo;
    const capacity: u64 = 256;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), @intCast(SPMC_TOTAL));
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    var consumed = std.atomic.Value(usize).init(0);
    var failures = std.atomic.Value(usize).init(0);

    const producer = try std.Thread.spawn(.{}, spmcProducer, .{ring});
    var consumers: [2]std.Thread = undefined;
    for (&consumers) |*t| {
        t.* = try std.Thread.spawn(.{}, spmcConsumer, .{ ring, seen, &consumed, &failures });
    }
    producer.join();
    for (&consumers) |*t| t.join();

    try std.testing.expectEqual(@as(usize, @intCast(SPMC_TOTAL)), consumed.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
}

fn mpmcProducer(ring: *U32AosMpmcFifo, producer_id: u32) void {
    var next: u32 = 0;
    while (next < MPMC_PER_PRODUCER) {
        var buf: [8]u32 = undefined;
        const n: usize = @intCast(@min(@as(u32, 8), MPMC_PER_PRODUCER - next));
        for (0..n) |i| buf[i] = (producer_id << 24) | (next + @as(u32, @intCast(i)));
        const wrote = ring.pushSome(buf[0..n]);
        if (wrote == 0) {
            std.atomic.spinLoopHint();
        } else {
            next += @intCast(wrote);
        }
    }
}

fn mpmcConsumer(
    ring: *U32AosMpmcFifo,
    seen: []std.atomic.Value(u8),
    consumed: *std.atomic.Value(usize),
    failures: *std.atomic.Value(usize),
) void {
    var out: [16]u32 = undefined;
    while (consumed.load(.monotonic) < MPMC_TOTAL) {
        const n = ring.popSome(out[0..]);
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (out[0..@intCast(n)]) |value| {
            const producer_id = value >> 24;
            const sequence = value & 0x00FF_FFFF;
            const index = @as(usize, producer_id) * MPMC_PER_PRODUCER + @as(usize, sequence);
            mark(seen, failures, index);
        }
        _ = consumed.fetchAdd(@intCast(n), .monotonic);
    }
}

test "mpmc fifo concurrent delivers every value once" {
    const Q = U32AosMpmcFifo;
    const capacity: u64 = 256;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), MPMC_TOTAL);
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    var consumed = std.atomic.Value(usize).init(0);
    var failures = std.atomic.Value(usize).init(0);

    var producers: [MPMC_PRODUCERS]std.Thread = undefined;
    for (&producers, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, mpmcProducer, .{ ring, @as(u32, @intCast(i)) });
    }
    var consumers: [MPMC_CONSUMERS]std.Thread = undefined;
    for (&consumers) |*t| {
        t.* = try std.Thread.spawn(.{}, mpmcConsumer, .{ ring, seen, &consumed, &failures });
    }
    for (&producers) |*t| t.join();
    for (&consumers) |*t| t.join();

    try std.testing.expectEqual(@as(usize, MPMC_TOTAL), consumed.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
}

test "fifo priority producer waits for a full reservation" {
    const Q = U32AosMpmcFifoPriority;
    const capacity: u64 = 8;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var fill: [8]u32 = .{ 0, 1, 2, 3, 4, 5, 6, 7 };
    try std.testing.expect(ring.push(fill[0..]));
    const Priority = struct {
        fn run(r: *Q) void {
            var buf = [_]u32{9};
            std.debug.assert(r.pushPriority(buf[0..]));
        }
    };
    const priority = try std.Thread.spawn(.{}, Priority.run, .{ring});
    while (ring.debugLoadCounter(.producer, .claimed) != capacity + 1)
        std.atomic.spinLoopHint();

    // The priority reservation occupies the next free slot before this normal call.
    var extra = [_]u32{100};
    try std.testing.expect(!ring.push(extra[0..]));
    var first: [1]u32 = undefined;
    try std.testing.expect(ring.pop(first[0..]));
    priority.join();
    try std.testing.expectEqual(@as(u32, 0), first[0]);

    var out: [8]u32 = undefined;
    try std.testing.expect(ring.pop(out[0..]));
    const expected = [8]u32{ 1, 2, 3, 4, 5, 6, 7, 9 };
    for (out, expected) |got, want| try std.testing.expectEqual(want, got);
    try std.testing.expect(ring.isStable());
}

test "fifo priority consumer waits for an empty reservation" {
    const Q = U32AosMpmcFifoPriority;
    const mem = try allocQueue(Q, 8);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, 8);

    var out = [1]u32{0};
    const Priority = struct {
        fn run(r: *Q, dst: *[1]u32) void {
            std.debug.assert(r.popPriority(dst[0..]));
        }
    };
    const priority = try std.Thread.spawn(.{}, Priority.run, .{ ring, &out });
    while (ring.debugLoadCounter(.consumer, .claimed) != 1)
        std.atomic.spinLoopHint();

    var input = [1]u32{42};
    try std.testing.expect(ring.push(input[0..]));
    priority.join();
    try std.testing.expectEqual(@as(u32, 42), out[0]);
    try std.testing.expect(ring.isStable());
}

fn soaProducer(ring: *SoaJobMpmcUnordered, producer_id: u64) void {
    var next: u64 = 0;
    while (next < SOA_PER_PRODUCER) {
        var payload: [8]u64 = undefined;
        var load: [8]u32 = undefined;
        const n: usize = @intCast(@min(@as(u64, 8), SOA_PER_PRODUCER - next));
        for (0..n) |i| {
            const value = (producer_id << 24) | (next + i);
            payload[i] = value;
            load[i] = @intCast(value);
        }
        const wrote = ring.pushSome(.{ .payload = payload[0..n], .load = load[0..n] });
        if (wrote == 0) {
            std.atomic.spinLoopHint();
        } else {
            next += wrote;
        }
    }
}

fn soaConsumer(
    ring: *SoaJobMpmcUnordered,
    seen: []std.atomic.Value(u8),
    consumed: *std.atomic.Value(usize),
    failures: *std.atomic.Value(usize),
) void {
    var payload: [16]u64 = undefined;
    var load: [16]u32 = undefined;
    while (consumed.load(.monotonic) < SOA_TOTAL) {
        const n = ring.popSome(.{ .payload = payload[0..], .load = load[0..] });
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (0..@intCast(n)) |i| {
            const value = payload[i];
            if (load[i] != @as(u32, @intCast(value))) {
                _ = failures.fetchAdd(1, .monotonic);
            }
            const producer_id = value >> 24;
            const sequence = value & 0x00FF_FFFF;
            const index = @as(usize, producer_id) * @as(usize, SOA_PER_PRODUCER) + @as(usize, sequence);
            mark(seen, failures, index);
        }
        _ = consumed.fetchAdd(@intCast(n), .monotonic);
    }
}

test "unordered soa concurrent keeps fields paired" {
    const Q = SoaJobMpmcUnordered;
    const capacity: u64 = 256;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), SOA_TOTAL);
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    var consumed = std.atomic.Value(usize).init(0);
    var failures = std.atomic.Value(usize).init(0);

    var producers: [SOA_PRODUCERS]std.Thread = undefined;
    for (&producers, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, soaProducer, .{ ring, @as(u64, @intCast(i)) });
    }
    var consumers: [SOA_CONSUMERS]std.Thread = undefined;
    for (&consumers) |*t| {
        t.* = try std.Thread.spawn(.{}, soaConsumer, .{ ring, seen, &consumed, &failures });
    }
    for (&producers) |*t| t.join();
    for (&consumers) |*t| t.join();

    try std.testing.expectEqual(@as(usize, SOA_TOTAL), consumed.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
}

test "unordered spsc remains correct" {
    const Q = U32AosSpscUnordered;
    const capacity: u64 = 64;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var next: u32 = 0;
    const Producer = struct {
        fn run(r: *Q, counter: *u32) void {
            while (counter.* < 20_000) {
                var buf: [8]u32 = undefined;
                const n: usize = @intCast(@min(@as(u32, 8), 20_000 - counter.*));
                for (0..n) |i| buf[i] = counter.* + @as(u32, @intCast(i));
                const wrote = r.pushSome(buf[0..n]);
                if (wrote == 0) {
                    std.atomic.spinLoopHint();
                } else {
                    counter.* += @intCast(wrote);
                }
            }
        }
    };
    const producer = try std.Thread.spawn(.{}, Producer.run, .{ ring, &next });

    var out: [8]u32 = undefined;
    var got: u32 = 0;
    var mismatches: usize = 0;
    while (got < 20_000) {
        const n = ring.popSome(out[0..]);
        if (n == 0) {
            std.atomic.spinLoopHint();
            continue;
        }
        for (0..n) |i| {
            if (out[i] != got) mismatches += 1;
            got += 1;
        }
    }
    producer.join();
    try std.testing.expectEqual(@as(usize, 0), mismatches);
}

// optimizations

test "aos single-item transfers round trip" {
    const Q = U64AosSpscFifo;
    const capacity: u64 = 16;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var in: [16]u64 = undefined;
    var out: [1]u64 = undefined;
    for (&in, 0..) |*v, i| v.* = i + 1;
    for (in) |value| {
        var one: [1]u64 = .{value};
        try std.testing.expect(ring.push(one[0..]));
    }
    for (in) |value| {
        try std.testing.expect(ring.pop(out[0..]));
        try std.testing.expectEqual(value, out[0]);
    }
    try std.testing.expect(ring.isStable());
    try std.testing.expectEqual(@as(u64, 0), ring.estimateCountLower());
}

test "spsc fifo single-item concurrent preserves order (regression)" {
    const Q = U64AosSpscFifo;
    const capacity: u64 = 64;
    const total: u64 = 50_000;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const Producer = struct {
        fn run(r: *Q, n: u64) void {
            var next: u64 = 0;
            var buf: [1]u64 = undefined;
            while (next < n) {
                buf[0] = next;
                if (r.push(buf[0..])) {
                    next += 1;
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };
    const producer = try std.Thread.spawn(.{}, Producer.run, .{ ring, total });

    var out: [1]u64 = undefined;
    var got: u64 = 0;
    var mismatches: usize = 0;
    while (got < total) {
        if (ring.pop(out[0..])) {
            if (out[0] != got) mismatches += 1;
            got += 1;
        } else {
            std.atomic.spinLoopHint();
        }
    }
    producer.join();
    try std.testing.expectEqual(@as(usize, 0), mismatches);
}

const U32AosMpscUnordered = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .mpsc,
    .ordering = .unordered,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const U32AosSpmcUnordered = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .spmc,
    .ordering = .unordered,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

const UNORDERED_TOTAL: usize = 10_000;

test "unordered mpsc single-item concurrent delivers every value once" {
    const Q = U32AosMpscUnordered;
    const capacity: u64 = 1024;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), UNORDERED_TOTAL);
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    const Producer = struct {
        fn run(r: *Q, id: u32) void {
            var next: u32 = 0;
            var buf: [1]u32 = undefined;
            while (next < UNORDERED_TOTAL / 2) : (next += 1) {
                buf[0] = (id << 24) | next;
                while (!r.push(buf[0..])) std.atomic.spinLoopHint();
            }
        }
    };

    var threads: [2]std.Thread = undefined;
    for (&threads, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, Producer.run, .{ ring, @as(u32, @intCast(i)) });
    }

    var failures = std.atomic.Value(usize).init(0);
    var out: [1]u32 = undefined;
    var got: usize = 0;
    while (got < UNORDERED_TOTAL) {
        if (ring.pop(out[0..])) {
            const id = out[0] >> 24;
            const sequence = out[0] & 0x00FF_FFFF;
            mark(seen, &failures, @as(usize, id) * (UNORDERED_TOTAL / 2) + @as(usize, sequence));
            got += 1;
        } else {
            std.atomic.spinLoopHint();
        }
    }
    for (&threads) |*t| t.join();
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
    try std.testing.expect(ring.isStable());
}

test "unordered spmc single-item concurrent delivers every value once" {
    const Q = U32AosSpmcUnordered;
    const capacity: u64 = 1024;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    const seen = try std.heap.page_allocator.alloc(std.atomic.Value(u8), UNORDERED_TOTAL);
    defer std.heap.page_allocator.free(seen);
    for (seen) |*slot| slot.* = std.atomic.Value(u8).init(0);

    var consumed = std.atomic.Value(usize).init(0);
    var failures = std.atomic.Value(usize).init(0);

    const Producer = struct {
        fn run(r: *Q, total: usize) void {
            var next: u32 = 0;
            var buf: [1]u32 = undefined;
            while (next < total) : (next += 1) {
                buf[0] = next;
                while (!r.push(buf[0..])) std.atomic.spinLoopHint();
            }
        }
    };
    const Consumer = struct {
        fn run(r: *Q, seen_: []std.atomic.Value(u8), consumed_: *std.atomic.Value(usize), failures_: *std.atomic.Value(usize)) void {
            var out: [1]u32 = undefined;
            while (consumed_.load(.monotonic) < UNORDERED_TOTAL) {
                if (r.pop(out[0..])) {
                    mark(seen_, failures_, @as(usize, out[0]));
                    _ = consumed_.fetchAdd(1, .monotonic);
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };

    const producer = try std.Thread.spawn(.{}, Producer.run, .{ ring, UNORDERED_TOTAL });
    var consumers: [2]std.Thread = undefined;
    for (&consumers) |*t| {
        t.* = try std.Thread.spawn(.{}, Consumer.run, .{ ring, seen, &consumed, &failures });
    }
    producer.join();
    for (&consumers) |*t| t.join();
    try std.testing.expectEqual(@as(usize, UNORDERED_TOTAL), consumed.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
}

const U32AosMpmcUnordered = Conduit(.{
    .Item = u32,
    .structure = .aos,
    .concurrency = .mpmc,
    .ordering = .unordered,
    .cross_cluster = false,
    .ExternalMutable = []u32,
    .ExternalImmutable = []const u32,
    .Internal = View(u32),
});

/// Two producers, but the second only starts after the first push has returned. Any
/// correct ticket order must therefore deliver the first value before the second in
/// both ordering modes.
fn happensBeforeOrder(comptime Q: type) !void {
    const capacity: u64 = 16;
    const mem = try allocQueue(Q, capacity);
    defer std.heap.page_allocator.free(mem);
    const ring = Q.initInSlice(mem, capacity);

    var turn = std.atomic.Value(u32).init(0);
    const First = struct {
        fn run(r: *Q, t: *std.atomic.Value(u32)) void {
            var buf: [1]u32 = .{1};
            while (!r.push(buf[0..])) std.atomic.spinLoopHint();
            t.store(1, .release);
        }
    };
    const Second = struct {
        fn run(r: *Q, t: *std.atomic.Value(u32)) void {
            while (t.load(.acquire) != 1) std.atomic.spinLoopHint();
            var buf: [1]u32 = .{2};
            while (!r.push(buf[0..])) std.atomic.spinLoopHint();
        }
    };

    const first = try std.Thread.spawn(.{}, First.run, .{ ring, &turn });
    const second = try std.Thread.spawn(.{}, Second.run, .{ ring, &turn });
    first.join();
    second.join();

    var out: [2]u32 = undefined;
    try std.testing.expect(ring.pop(out[0..]));
    try std.testing.expectEqual(@as(u32, 1), out[0]);
    try std.testing.expectEqual(@as(u32, 2), out[1]);
}

test "fifo preserves order between synchronised producers" {
    try happensBeforeOrder(U32AosMpmcFifo);
}

test "unordered preserves order between synchronised producers" {
    try happensBeforeOrder(U32AosMpmcUnordered);
}
