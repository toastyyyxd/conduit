# Conduit reference benchmarks

Third-party lock-free queues measured with the same harness shape as
`bench/bench.zig`, so Conduit's numbers can be read against them.

Comparison is only meaningful within a guarantee class. The classes below follow
from each queue's own documentation and implementation, not from its name.

| queue | topology | guarantee | API used |
|---|---|---|---|
| boost::lockfree::spsc_queue | SPSC | FIFO, single producer/consumer | `push` / `pop` |
| rigtorp::SPSCQueue | SPSC | FIFO, single producer/consumer | `try_push` / `front` + `pop` |
| boost::lockfree::queue | MPMC | linearizable FIFO (Michael-Scott queue; header states the algorithm) | `push` / `pop` |
| rigtorp::MPMCQueue | MPMC | ticket order (Vyukov bounded queue; README cites the algorithm), not linearizable under overlapping pushes | `try_push` / `try_pop` |
| moodycamel::ConcurrentQueue | MPMC | per-producer order only; README states it is not linearizable and gives no cross-producer order | `enqueue` / `try_dequeue` with per-thread tokens; bulk API for bulk rows |
| Conduit `fifo` and `unordered` | any | ticket order, preserves happens-before order; not linearizable under overlapping pushes, same class as rigtorp::MPMCQueue | `pushSome` / `popSome` |

Conduit's two ordering modes share the same observable delivery order: both assign
one absolute ticket per item and deliver in that ticket order. They differ in
publication mechanism, not in ordering strength. The test
`unordered preserves order between synchronised producers` pins this.

## Reproduce

From the repo root:

```sh
BOOST=$(nix build --no-link --print-out-paths --inputs-from . 'nixpkgs#boost.dev')/include
git clone https://github.com/cameron314/concurrentqueue /tmp/concurrentqueue
git -C /tmp/concurrentqueue checkout f8ea55c7e889fe9ba009eee166283ea24a531001
git clone https://github.com/rigtorp/SPSCQueue /tmp/SPSCQueue
git -C /tmp/SPSCQueue checkout cd49c7cb430fbb298d981c1793c0d46348c4c9d5
git clone https://github.com/rigtorp/MPMCQueue /tmp/MPMCQueue
git -C /tmp/MPMCQueue checkout 62f249d170330c7f66557c4b4539fb98c78ad1ab

nix develop -c zig c++ -O3 -std=c++20 -DNDEBUG -mcpu=x86_64 \
  -I "$BOOST" -I /tmp/concurrentqueue -I /tmp/SPSCQueue/include \
  -I /tmp/MPMCQueue/include \
  bench/reference/queues.cpp -o /tmp/conduit_reference -lpthread
/tmp/conduit_reference
```

For the Conduit side run `nix develop -c zig build bench`. Both are built for
baseline x86-64, not `-march=native`; comparing a native build of one against a
baseline build of the other skews the copy-bound rows. Keep reference runs under
the 40 s cap as well.

## Method

- Machine: AMD Ryzen 7 9700X, single NUMA node. CPUs 0-7 are the physical cores
  and 8-15 their SMT siblings, so threads are pinned to 0-3 only.
- Item `u64`, AoS, 8 bytes. Ring capacity 4096 slots for the bounded queues.
- Single-item runs use 2,000,000 items. Bulk runs use 8,000,000 items.
- Producers pin to CPU 0..P-1, consumers to CPU P..P+C-1, the coordinating
  thread stays on CPU 4. No SMT sharing.
- Three measured repetitions, median reported. One warmup run at 1/8 the item
  count precedes them.
- Consumers fold every popped value into a checksum sink. Without a sink the
  compiler deletes the copies and the numbers become meaningless.
- Wall time runs from releasing a start flag to joining all workers.
- Consumer/producer threads busy-wait with `pause`; all queues use their
  non-blocking API and the caller retries on failure.
- Ping-pong latency uses two SPSC rings, one item in flight, 10k warmup and
  200k measured round trips. Reported as full round trip in microseconds.

## Results (2026-12-11, median of 3, optimized Conduit)

Single-item API, million items/s. Baseline x86-64 on both sides.

| workload | queue | guarantee class | M items/s | ns/item |
|---|---|---|---|---|
| 1P1C | rigtorp SPSCQueue | FIFO | 72.4 | 13.8 |
| 1P1C | Conduit spsc unordered | FIFO (single producer) | 73.7 | 13.6 |
| 1P1C | Conduit spsc fifo | FIFO | 67.6 | 14.8 |
| 1P1C | boost::lockfree::spsc_queue | FIFO | 33.3 | 30.1 |
| 2P1C | Conduit mpsc unordered | ticket order | 96.6 | 10.4 |
| 2P1C | moodycamel ConcurrentQueue | per-producer | 79.8 | 12.5 |
| 2P1C | Conduit mpsc fifo | ticket order | 64.6 | 15.5 |
| 2P1C | rigtorp MPMCQueue | ticket order | 37.0 | 27.0 |
| 2P1C | boost::lockfree::queue | linearizable FIFO | 8.3 | 121 |
| 1P2C | Conduit spmc unordered | ticket order | 39.2 | 25.5 |
| 1P2C | Conduit spmc fifo | ticket order | 25.5 | 39.2 |
| 1P2C | moodycamel ConcurrentQueue | per-producer | 25.6 | 39.0 |
| 1P2C | rigtorp MPMCQueue | ticket order | 21.2 | 47.1 |
| 1P2C | boost::lockfree::queue | linearizable FIFO | 7.6 | 131 |
| 2P2C | moodycamel ConcurrentQueue | per-producer | 59.6 | 16.8 |
| 2P2C | Conduit mpmc unordered | ticket order | 40.4 | 24.8 |
| 2P2C | Conduit mpmc fifo | ticket order | 23.9 | 41.9 |
| 2P2C | rigtorp MPMCQueue | ticket order | 19.2 | 52.2 |
| 2P2C | boost::lockfree::queue | linearizable FIFO | 7.1 | 141 |

Bulk API, 8,000,000 items.

| workload | queue | guarantee class | batch | M items/s | ns/item |
|---|---|---|---|---|---|
| 2P2C | Conduit mpmc fifo | ticket order | 64 | 1477 | 0.68 |
| 2P2C | moodycamel ConcurrentQueue | per-producer | 64 | 1162 | 0.86 |
| 2P2C | Conduit mpmc fifo | ticket order | 256 | 3553 | 0.28 |
| 2P2C | moodycamel ConcurrentQueue | per-producer | 256 | 2267 | 0.44 |

Ping-pong round-trip latency, microseconds.

| queue | p50 | p90 | p99 |
|---|---|---|---|
| rigtorp SPSCQueue | 0.070 | 0.080 | 0.100 |
| Conduit spsc unordered | 0.100 | 0.120 | 0.140 |
| Conduit spsc fifo | 0.130 | 0.150 | 0.170 |
| boost::lockfree::spsc_queue | 0.140 | 0.160 | 0.160 |

## Reading

Compare within a class, and say which class when quoting a number.

- **Same class as Conduit (ticket order): rigtorp MPMCQueue.** Conduit is ahead
  in every topology: 2.1x at 2P2C, 2.6x at 2P1C, 1.9x at 1P2C, using `unordered`,
  and still ahead using `fifo` (1.2x, 1.7x, 1.2x). This is the fair single-item
  reference for Conduit's multi-role modes.
- **Stronger class (linearizable FIFO): boost::lockfree::queue.** Conduit `fifo`
  is 3.4x ahead at 2P2C despite offering a weaker guarantee. Do not present this
  as a like-for-like win.
- **Weaker class (per-producer order only): moodycamel.** Conduit `unordered` is
  1.2x ahead at 2P1C and 1.5x ahead at 1P2C, and 32 percent behind at 2P2C. The
  MPMC deficit is real: moodycamel trades ordering strength for throughput, and
  its numbers depend on caller-held tokens that amortize block-level atomics.
  Conduit stays stateless.
- **SPSC, strict FIFO.** With one producer and one consumer either Conduit mode
  is linearizable, so `unordered` is the honest comparison here: 73.7 vs 72.4
  M items/s is parity with rigtorp and 2.2x ahead of boost spsc_queue. `fifo`
  alone reaches 93 percent of rigtorp.
- **Bulk.** Conduit `fifo` is 1.3x and 1.6x ahead of moodycamel's bulk API. This
  is Conduit's strongest result and uses its stronger ordering mode.
- **Latency.** Conduit `unordered` beats boost at p50 and p99. rigtorp SPSCQueue
  keeps a 1.4-1.7x edge, which its cached-index SPSC design buys.

The earlier version of this file compared Conduit `unordered` against references
without stating their ordering guarantees. That was the wrong presentation:
moodycamel is not FIFO, and the only strict-FIFO MPMC reference in the set is
boost::lockfree::queue, which is far slower than either side. The table above
lists the guarantee class for every row and adds rigtorp MPMCQueue so the
same-class comparison exists.

## Caveats

- One machine and one session. Bulk numbers move run to run; the moodycamel
  batch-256 row ranged 1.7 to 2.5 G items/s across runs. Treat differences under
  about 30 percent as noise.
- boost::lockfree::queue is one linearizable MPMC design, and a slow one here.
  It is not representative of all strict-FIFO MPMC queues.
- moodycamel is growable, Conduit, boost and both rigtorp queues are
  fixed-capacity. In these runs the consumer keeps up, so queue depth stays small
  and the distinction rarely matters, but a backpressure benchmark would treat
  them differently.
- No MPSC- or SPMC-specific library is in this set. MPMC implementations are
  used for those topologies, which understates queues designed for one side.
- Conduit rows come from `bench/bench.zig`. Keep the totals, capacity, pin
  map and item size identical when editing either harness. Each benchmark run
  enforces a 30 s internal budget and the documented wrapper applies a 40 s
  timeout.
