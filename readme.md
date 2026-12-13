# conduit

[![CI](https://img.shields.io/github/actions/workflow/status/toastyyyxd/conduit/ci.yml?label=ci)](https://github.com/toastyyyxd/conduit/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)
[![Zig](https://img.shields.io/badge/Zig-0.18.0--dev-f7a41d?logo=zig&logoColor=white)](https://github.com/toastyyyxd/conduit)
[![AI: WRITE](https://img.shields.io/badge/AI-WRITE-grey?labelColor=13171f)](https://0rwx.com)

A lock-free ring buffer for Zig, configured at compile time.

- **Concurrency:** SPSC, MPSC, SPMC or MPMC, chosen in the type
- **Ordering:** `fifo` for batches, `unordered` for tiny transfers
- **Layout:** AoS items, or SoA fields generated from a struct

---

Handing work between threads must avoid allocation and locking, but no single
queue shape fits every producer/consumer mix. So the queue is one generic type.
You choose concurrency, layout and ordering at instantiation, and unused paths
are not compiled.

It lives in caller-provided memory and keeps no thread-local state. The fast path
takes no lock or allocator call. Beyond `push` and `pop`:

- exact, best-effort and tiered batch claims
- exact priority reservations with one fetch-add, followed by an availability wait
- `produce` and `compute`, which hand a view of the claimed slots to a callback
  so items are built or read in place instead of copied
- ring-to-ring `import` for moving a stable, idle queue
- occupancy estimates and a stability check

Instantiating a ring:

```zig
const conduit = @import("conduit");

pub const Ring = conduit.Conduit(.{
    .Item = Job,
    .structure = .aos,
    .concurrency = .mpmc,
    .ordering = .fifo,
    .ExternalMutable = []Job,
    .ExternalImmutable = []const Job,
    .Internal = conduit.View(Job),
});
```

**Contents:** [Install](#install) | [Usage](#usage) | [Guarantees](#guarantees) |
[Development](#development) | [Testing](#testing) | [CI](#ci) | [License](#license)

## Install

Requires Zig 0.18.0-dev (tested with 0.18.0-dev.1153+c62948217). The repo
includes a Nix dev shell and direnv.

To depend on a local checkout, use a path dependency:

```zig
.dependencies = .{
    .conduit = .{ .path = "../conduit" },
},
```

Then import the module in `build.zig`:

```zig
const dep = b.dependency("conduit", .{ .target = target, .optimize = optimize });

your_module.addImport("conduit", dep.module("conduit"));
```

The ring does not allocate. `Ring.sizeOf(capacity)` and `Ring.alignOf()` describe
the buffer, and `Ring.initInSlice` places the queue in it. Capacity must be a
power of two.

## Usage

On a first build, omit `ExternalMutable`, `ExternalImmutable` and `Internal`. The
compile error prints declarations for the generated types; paste them into the
config and build again.

```zig
var memory = try allocator.alignedAlloc(u8, align, Ring.sizeOf(4096));
defer allocator.free(memory);
const ring = Ring.initInSlice(memory, 4096);

var jobs: [16]Job = ...;
if (!ring.push(jobs[0..])) { /* full */ }

var out: [16]Job = undefined;
if (ring.pop(out[0..])) {
    // out is filled
}
```

`push` and `pop` are exact. `pushSome` and `popSome` return how many items fit.
`pushTiered` and `popTiered` take a tier list and claim the largest tier that
fits. `produce` and `compute` claim once, run a callback against the view, and
accept an optional error set.

Set `.priority = .exact_wait` to enable `pushPriority`, `popPriority`,
`producePriority` and `computePriority`. These exact variants reserve their full
range with one fetch-add, then wait for the range to become available instead of
rolling the claim back. They require a designated thread on a shared FIFO
producer or consumer role. Later normal claims receive later positions, so they
cannot overtake a reservation. Priority bounds admission, but earlier
publications still finish first. Ordinary operations remain nonblocking.

## Guarantees

Both ordering modes assign one ticket per item and deliver in ticket order. They
differ in how the other side learns a slot is ready, not in delivery order.

- An item enqueued after an earlier enqueue completes is dequeued after it, so
  happens-before order is preserved.
- Overlapping concurrent pushes are not linearized, so ticket order need not
  match wall-clock call order. This is the same class as Vyukov's bounded MPMC
  queue.
- SPSC is linearizable, because with one producer and one consumer ticket order
  is program order.
- Every configuration delivers each item exactly once.

The tests pin these ordering claims with synchronised producers.
`bench/reference/readme.md` records the guarantee class of each reference
library, and numbers are only comparable within a class.

## Development

```sh
zig build test
zig build bench
```

`test` runs the unit, concurrency and ordering suite. `bench` prints throughput
for every concurrency/ordering pair, exact normal-versus-priority comparisons at
batch sizes 1, 8, 64 and 256, ping-pong handoff latency for the SPSC modes, and
a maximum-contention section. The latter uses a 16-slot MPMC ring with
single-item transfers, 4P4C, 4P1C (full), 1P4C (empty), and 8P8C on SMT
siblings. A separate full-ring priority case shows the designated producer's
share and caller-visible retries. Contention rows run fixed windows.

`bench/reference/readme.md` contains the recorded results and graphs. Regenerate
the figures from `bench/results.json` with the plotting shell.

```sh
nix develop .#benchmarks -c python3 bench/plot.py
```

Source layout: `src/conduit.zig` is the queue, `src/copy.zig` the wrap-aware copy
helper, and `src/serializer.zig` the declaration printer used in the
generated-type error.

## Testing

`stress` validates exactly-once delivery, per-producer order, drain, `isStable`,
`import`, and mixed exact-priority and normal claiming, for as long as you ask:

```sh
zig build stress -Dconfig=mpmc_fifo -Dduration_s=60
zig build stress -Dconfig=all -Dduration_s=10
```

Configurations are `spsc_fifo`, `mpsc_fifo`, `spmc_fifo`, `mpmc_fifo`,
`spsc_unordered`, `mpsc_unordered`, `spmc_unordered` and `mpmc_unordered`.

## CI

`ci.yml` runs on pushes to `main`, pull requests and manual dispatch: format
check, the test suite, a benchmark smoke test, and a 20-second stress pass per
configuration. `stress.yml` runs one hour per configuration Monday to Saturday,
five hours on Sunday, and on demand with a chosen duration.

## License

MIT OR Apache-2.0, at your option.
