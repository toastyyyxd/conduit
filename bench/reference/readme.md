# Conduit reference benchmarks

This document compares Conduit with third-party lock-free queues under a common
harness. The graphs summarize the recorded run. The tables retain the exact
reported values and the ordering guarantee for each queue.

## Compare the same guarantees

A throughput ratio is useful only when the queues provide comparable behavior.
The classifications below come from each implementation and its documentation,
not from the queue's name.

| Queue | Topology | Guarantee | API used |
|---|---|---|---|
| `boost::lockfree::spsc_queue` | SPSC | FIFO, one producer and one consumer | `push` / `pop` |
| `rigtorp::SPSCQueue` | SPSC | FIFO, one producer and one consumer | `try_push` / `front` + `pop` |
| `boost::lockfree::queue` | MPMC | Linearizable FIFO, using the Michael-Scott algorithm | `push` / `pop` |
| `rigtorp::MPMCQueue` | MPMC | Vyukov ticket order, not linearizable under overlapping pushes | `try_push` / `try_pop` |
| `moodycamel::ConcurrentQueue` | MPMC | Per-producer order only, with no cross-producer order | `enqueue` / `try_dequeue` with per-thread tokens, and the bulk API for bulk rows |
| Conduit `fifo` and `unordered` | Any | Ticket order and happens-before preservation, not linearizability under overlapping pushes | `pushSome` / `popSome` |

Conduit's ordering modes deliver in the same ticket order. They differ in how
items are published, not in delivery-order strength. The test named
`unordered preserves order between synchronised producers` checks that property.

## Results

All values below come from one sequential benchmark session on 2026-12-13. Each
throughput value is the median of three measured repetitions. Higher throughput
is better. Lower latency and retry counts are better.

### Single-item throughput

![Single-item throughput](../graphs/single-item-throughput.png)

The item type is `u64`, and both sides target baseline x86-64. Values are millions
of items per second, followed by nanoseconds per item.

| Workload | Queue | Guarantee | M items/s | ns/item |
|---|---|---|---:|---:|
| 1P1C | rigtorp SPSCQueue | FIFO | 68.0 | 14.72 |
| 1P1C | Conduit `unordered` | FIFO with one producer | 72.4 | 13.81 |
| 1P1C | Conduit `fifo` | FIFO | 68.5 | 14.61 |
| 1P1C | `boost::lockfree::spsc_queue` | FIFO | 33.8 | 29.59 |
| 2P1C | Conduit `unordered` | Ticket order | 101.3 | 9.87 |
| 2P1C | moodycamel ConcurrentQueue | Per-producer order | 81.1 | 12.34 |
| 2P1C | Conduit `fifo` | Ticket order | 65.3 | 15.32 |
| 2P1C | rigtorp MPMCQueue | Ticket order | 30.4 | 32.85 |
| 2P1C | `boost::lockfree::queue` | Linearizable FIFO | 8.3 | 121.00 |
| 1P2C | Conduit `unordered` | Ticket order | 39.4 | 25.38 |
| 1P2C | Conduit `fifo` | Ticket order | 26.0 | 38.41 |
| 1P2C | moodycamel ConcurrentQueue | Per-producer order | 21.0 | 47.65 |
| 1P2C | rigtorp MPMCQueue | Ticket order | 18.3 | 54.63 |
| 1P2C | `boost::lockfree::queue` | Linearizable FIFO | 7.5 | 133.18 |
| 2P2C | moodycamel ConcurrentQueue | Per-producer order | 59.6 | 16.77 |
| 2P2C | Conduit `unordered` | Ticket order | 42.8 | 23.34 |
| 2P2C | Conduit `fifo` | Ticket order | 27.1 | 36.86 |
| 2P2C | rigtorp MPMCQueue | Ticket order | 18.9 | 52.82 |
| 2P2C | `boost::lockfree::queue` | Linearizable FIFO | 7.1 | 139.94 |

### Bulk throughput

![Bulk throughput](../graphs/bulk-throughput.png)

These rows transfer 8,000,000 items on 2P2C. Conduit uses `fifo`. The
`moodycamel` rows use its bulk API and per-thread tokens.

| Queue | Guarantee | Batch | M items/s | ns/item |
|---|---|---:|---:|---:|
| Conduit `fifo` | Ticket order | 64 | 1,419 | 0.70 |
| moodycamel ConcurrentQueue | Per-producer order | 64 | 1,110 | 0.90 |
| Conduit `fifo` | Ticket order | 256 | 3,248 | 0.31 |
| moodycamel ConcurrentQueue | Per-producer order | 256 | 2,503 | 0.40 |

Conduit's stronger ordering is also faster in these two bulk cases. The ratios
are 1.28x and 1.30x at batches 64 and 256. They should not be extrapolated to
other batch sizes without another measurement.

### Priority versus ordinary exact admission

![Priority admission under a full ring](../graphs/priority-admission.png)

This test isolates a designated producer under backpressure. Four producers and
one consumer share a full 16-slot MPMC FIFO ring. In the ordinary row, producer
0 retries a failed `push` in its own loop. In the priority row, producer 0 calls
`pushPriority`. The remaining three producers use `push` in both rows.

`pushPriority` reserves its position, then waits inside the queue until capacity
is available. Normal producers cannot claim that reserved position. Internal
priority spins do not increment the external retry counters.

| Producer 0 mode | M items/s | ns/item | Producer 0 share | Producer 0 external retries/item | All external retries/item |
|---|---:|---:|---:|---:|---:|
| Exact `push` | 20.7 | 48.22 | 24.8% | 0.04 | 0.19 |
| `pushPriority` | 16.1 | 62.01 | 84.5% | 0.00 | 0.17 |

Priority admission gives producer 0 most of the available positions and removes
its caller-side retry loop. Aggregate throughput is 22 percent lower in this
run. This is the relevant tradeoff for a control thread that must obtain the next
available slot. It is not a general throughput optimization. Workloads that do
not need admission preference should use the ordinary nonblocking operation.

### Maximum contention

![Maximum-contention throughput and retries](../graphs/maximum-contention.png)

These Conduit-only cases use a 16-slot ring and batch 1 for 400 ms per
repetition. The 8P8C rows run for 800 ms. Producers contend on full rings,
consumers contend on empty rings, and the 8P8C case places each pair on SMT
siblings.

| Topology | Publication | M items/s | ns/item | External retries/item | Spread |
|---|---|---:|---:|---:|---:|
| 4P4C | `fifo` | 15.3 | 65.29 | 0.69 | 0.4% |
| 4P4C | `unordered` | 20.7 | 48.35 | 0.71 | 0.1% |
| 4P1C, full | `fifo` | 18.0 | 55.70 | 0.52 | 4.3% |
| 4P1C, full | `unordered` | 24.0 | 41.66 | 0.58 | 0.2% |
| 1P4C, empty | `fifo` | 14.7 | 68.12 | 0.42 | 0.5% |
| 1P4C, empty | `unordered` | 21.0 | 47.70 | 0.34 | 0.3% |
| 8P8C, SMT | `fifo` | 15.1 | 66.24 | 1.26 | 1.8% |
| 8P8C, SMT | `unordered` | 18.5 | 54.05 | 1.08 | 0.9% |

`unordered` has the higher throughput in all four topologies in this run. Retry
counts count failed public calls, not spins inside `pushPriority` or
`popPriority`.

### SPSC handoff latency

![SPSC ping-pong handoff latency](../graphs/handoff-latency.png)

Two rings carry one item in flight. After 10,000 warmup round trips, the harness
records 200,000 measured round trips. Values are microseconds for the complete
request and response.

| Queue | p50 | p90 | p99 |
|---|---:|---:|---:|
| rigtorp SPSCQueue | 0.070 | 0.080 | 0.100 |
| Conduit `unordered` | 0.100 | 0.120 | 0.150 |
| Conduit `fifo` | 0.130 | 0.150 | 0.170 |
| `boost::lockfree::spsc_queue` | 0.140 | 0.160 | 0.170 |

Conduit `unordered` is competitive on throughput and below Boost on measured
latency. rigtorp's cached-index SPSC design retains the lowest latency at every
reported percentile.

## Method

- **Machine.** AMD Ryzen 7 9700X with one NUMA node. CPUs 0 through 7 are
  physical cores, and CPUs 8 through 15 are their SMT siblings.
- **Pinning.** Producers use CPU 0 through P-1. Consumers use CPU P through
  P+C-1. The coordinating thread uses CPU 4. Apart from the explicit 8P8C case,
  workers do not share SMT siblings.
- **Throughput.** Single-item cases transfer 2,000,000 items. Bulk cases transfer
  8,000,000 items. The ring has 4096 slots. Items are AoS `u64` values.
- **Repetitions.** A warmup run uses one eighth of the item count. The reported
  value is the median of three full measured repetitions. Spread is the distance
  between the minimum and maximum divided by the median.
- **Clock and sink.** Timing starts when workers are released and ends after all
  workers join. Consumers fold every item into a checksum sink so the compiler
  retains the data path.
- **Polling.** Workers use `pause` while waiting. Abstractions use their
  nonblocking API unless the row explicitly says `pushPriority`. Callers retry
  failed nonblocking calls.
- **Contention.** Fixed windows use a 16-slot ring and batch 1. A half-length
  warmup precedes three measured windows. Each retry metric is calculated from
  its own median count, so ratios need not come from the same individual run.
  Producer 0's share compares its successful admissions with total consumed
  items.
- **Architecture.** Conduit and the reference binary both target baseline
  x86-64. A native build on only one side would change the copy-path comparison.
- **Run isolation.** The two benchmark executables run sequentially. Do not combine
  measurements from runs that competed for the same CPUs.

## Reproduce

Run these commands from the repository root. The dependency revisions are pinned
so a later checkout can rebuild the same reference harness.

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
timeout 40s /tmp/conduit_reference
```

Run the Conduit side with the benchmark development shell.

```sh
nix develop .#benchmarks -c zig build bench
```

Conduit's benchmark stops timed sections when its internal 30-second budget is
exhausted. Keep the item counts, capacities, affinity map and item size aligned
when changing either harness.

## Update the graphs

The `benchmarks` shell adds Python, Matplotlib and Pillow without adding them to
the default development shell. Transcribe the sequential run into
`bench/results.json`, then regenerate every figure.

```sh
nix develop .#benchmarks -c python3 bench/plot.py
```

The script is `bench/plot.py`. Its output files are in `bench/graphs`. The data
file is the source of the plotted values, so figures and tables should be updated
together.

## Measurement limits

- These values describe one host and one session. Run-to-run movement is larger
  for bulk and high-contention cases. Repeat a measurement before treating a
  small difference as a performance change.
- `moodycamel::ConcurrentQueue` is growable. Conduit, Boost and both rigtorp
  queues are fixed-capacity. The reference throughput runs do not compare growth
  or allocation under sustained backpressure. Conduit's contention cases
  explicitly exercise full and empty fixed rings.
- The reference set contains no MPSC- or SPMC-specific queue. MPMC queues fill
  those roles, which does not measure a specialized single-role design.
- Boost is one linearizable MPMC implementation, not a proxy for every
  linearizable queue. Its ratios should not be presented as comparisons against
  a weaker or identical guarantee.
- The contention cases perform no application work between operations. They
  measure claim-path behavior, not end-to-end service latency. The priority case
  also does not establish fairness across several priority callers.
- Maximum-observed latency is available in the raw benchmark output but omitted
  from the tables because scheduler interruptions dominate that value.
