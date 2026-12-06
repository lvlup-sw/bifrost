# Allocations in relaxed dispatch

The concurrent relaxed allocator formerly built every physical stripe when it saw a new fairness key. At 128 keys and 256 stripes, the first four submissions per key paid for 32,768 stripe objects, including their inline buffers, locks and padded heads. The pool now creates the logical topology up front, then creates each independent heap on its first write. Readers can observe the same version-zero empty head until a writer publishes the real stripe. Public queue constructors still preallocate their stripes. Cancellation compaction uses the same deferred layout.

Ordinary admission also used to allocate the closure for a retained rerun command. The dispatcher now creates that closure only when the caller supplies a command to retain. This also saves memory in exact dispatch. Neither change alters the submitted ticket or the ranking rule.

## Submission

| Workload | Workers | Producer MB, before → after | Submit ms, before → after | Drain ms, before → after |
|---|---:|---:|---:|---:|
| 128 keys, 512 tickets | 4 | 58.47 → 1.86 | 23.16 → 1.26 | 1.76 → 1.25 |
| 128 keys, 512 tickets | 16 | 58.47 → 1.86 | 23.07 → 1.17 | 2.32 → 2.14 |
| 8 keys, 65,536 tickets | 4 | 38.47 → 32.73 | 64.24 → 57.14 | 84.90 → 86.78 |
| 8 keys, 65,536 tickets | 16 | 38.46 → 32.71 | 67.89 → 55.82 | 87.99 → 94.34 |

Each process preloaded a paused pool using one caller token and 256 stripes. Submission counts bytes allocated on the producer thread. MB means 1,000,000 bytes. The percentages saved were 96.8% with the shallow keys and about 15% with the deep keys. Deep exact admission also fell from 37.23 MB to 31.46 MB, or 88 B saved per ticket. A fully populated relaxed lane eventually needs all its heaps. The candidate's remaining deep allocation includes the request's queued attempt, public ticket and completion task, pending cancellation bookkeeping and queue storage. This experiment did not assign every submitted byte to a type. There were three independent process pairs, two warmups and five scored rounds per process. Tables use the median of process medians. [Shallow rounds](dispatch-allocations/shallow.csv) · [Deep rounds](dispatch-allocations/deep.csv)

## Non-keyed relaxed drain against bare CPQ

All rows drained 65,536 preloaded entries using 256 stripes. The dispatcher ran an immediate handler and delivered all public ticket results. Bare CPQ completed when the last worker finished removing its entries. The time between releasing workers and observing completion excludes submission. The table uses five fresh paired processes, two discarded warmups, and five scored rounds in each process. Share of bare is the median of the within-process rate ratios. Throughput columns are separately aggregated. [All rounds and GC counters](dispatch-allocations/drain.csv)

| Workers | Caller | Before M/s | After M/s | After drain ms | After share of bare | Process allocation per ticket, before → after |
|---:|---|---:|---:|---:|---:|---:|
| 4 | bare | 21.13 | 21.20 | 3.09 | 100.00% | 0.0 → 0.0 B |
| 4 | shared | 1.72 | 1.66 | 39.58 | 8.33% | 324.3 → 276.3 B |
| 4 | private | 1.70 | 1.82 | 35.96 | 7.95% | 324.2 → 276.2 B |
| 4 | none | 2.26 | 1.93 | 33.88 | 9.32% | 244.2 → 196.2 B |
| 16 | bare | 45.55 | 42.92 | 1.53 | 100.00% | 0.1 → 0.1 B |
| 16 | shared | 2.25 | 2.10 | 31.19 | 5.33% | 325.6 → 277.3 B |
| 16 | private | 2.12 | 1.95 | 33.62 | 4.45% | 324.6 → 277.2 B |
| 16 | none | 2.55 | 4.07 | 16.09 | 9.04% | 245.3 → 197.2 B |

The initial four-worker run without a caller token was slower in all five pairs. A separate six-block check rotated all six orders of the control, the candidate, and a candidate built with eager stripe creation. The four-worker result reversed in five of six pairs. The median paired candidate/control throughput ratio was 1.14×. Against the otherwise identical eager build it was 0.98× and changed direction across runs. The shared-token candidate beat the control in six of six pairs at four workers and three of six at sixteen. These runs support a repeatable allocation saving. Wall-clock speedups varied. [Three-build drain controls](dispatch-allocations/storage-control.csv)

The third build used the candidate with only `deferStripes: false` in `DequeueLane.Create`. Run the same uninstrumented CancellationDrain command for blocks 51–56 with all three builds. The storage-control CSV records each block, build, warmup and scored round.

We repeated the eight-key case in three fresh blocks (61–63), rotating those same three builds. At 16 workers the initial candidate drain median rose from 87.99 to 94.34 ms. In the repeat the medians were 100.31 ms for the control, 97.06 ms for the candidate and 96.67 ms with eager stripes. At four workers the repeat was 76.56, 82.62 and 79.72 ms, respectively. The candidate lost to the original in all three four-worker repeat drains. The relative order of eager and deferred heaps varied. The deep backlog shows no consistent drain-speed advantage from deferred storage. [Eight-key storage controls](dispatch-allocations/keyed-storage-control.csv)

## Where each ticket allocates

The median sampled allocations below were the same at 4 and 16 workers. The handler returned an already-completed value and all public ticket tasks were observed with one `Task.WhenAll`. Each histogram still emits its original string tag to active listeners. A service test checked both `work.class` values (`Batch`, `Interactive`) and both `outcome` values (`Succeeded`, `Failed`), including tag count and timing.

| Phase on the candidate | Shared caller token | Private token per ticket | No caller token |
|---|---:|---:|---:|
| Register pending cancellation during submission | 0 B | 144 B | 0 B |
| Detach pending registration at claim | 0 B | 0 B | 0 B |
| Create the handler's attempt context | 160 B | 160 B | 160 B |
| Link caller and worker shutdown for the handler | 80 B | 80 B | 0 B |
| Invoke the immediate handler | 0 B | 0 B | 0 B |
| Publish the public ticket result with the aggregate waiter attached | 32 B | 32 B | 32 B |
| Dispose the link and release the caller relay | 0 B | 0 B | 0 B |

The context is a public reference object carrying the distinct attempt ID, work ID, operation and request metadata. A handler can retain it after it returns. Reusing it for the next ticket would be observable. The shared-token path amortizes the pending registration across tickets. It still allocates a link for a running attempt. A distinct caller token also needs its own pending registration. Calling code created those private token sources before timing. Timeouts, retries and handlers that suspend have different costs and are in [the allocation audit](https://github.com/lvlup-sw/bifrost/issues/357).

With both histograms disabled, queue wait and handler duration each went from 24 B to 0 B per ticket. With both enabled and a subscriber that only consumed the measurement, both continued to cost 24 B apiece. The disabled case saves 3,145,728 B per 65,536 tickets. The per-phase numbers are medians of synchronous, thread-local allocation deltas. They omit shared setup, rare larger allocations and other threads' work. The process-wide drain data includes those costs. [Allocation sample frequencies](dispatch-allocations/sampled-bytes.csv)

## Reproduction

The control was `40c4aebb6f6fd9263a252b60fe245c85f8fd9acd`. The candidate was `eafd87aac4fc9c7f6a187fee4e979052b9f7dd00`. Both used the i9-13900K, .NET SDK 10.0.404, runtime 10.0.15, `DOTNET_PROCESSOR_COUNT=16`, and normal workstation GC. Use separate, clean checkouts. Build the two existing benchmark projects in Release on each revision. Run one process at a time and alternate which revision goes first in successive blocks.

```sh
export DOTNET_PROCESSOR_COUNT=16
dotnet build -c Release scripts/benchmarks/EightKeyDrain
dotnet build -c Release scripts/benchmarks/CancellationDrain
# Use blocks 41–43 for admission and 41–45 for unkeyed drain.
dotnet scripts/benchmarks/EightKeyDrain/bin/Release/net10.0/EightKeyDrain.dll 41 shallow-41.csv shallow
dotnet scripts/benchmarks/EightKeyDrain/bin/Release/net10.0/EightKeyDrain.dll 41 deep-41.csv
dotnet scripts/benchmarks/CancellationDrain/bin/Release/net10.0/CancellationDrain.dll 41 7 candidate --profile-gc
```

For attribution only, apply the [allocation probe](../../../scripts/benchmarks/profile-cancellation-drain/dispatch-allocations.patch) in separate clean copies of either revision. Build the CancellationDrain project again. The probe samples one ticket in 64 and rotates the offset each round. It measures allocations on the executing thread around each named operation and waits for pool shutdown before reading the samples. Each token/worker/listener combination had 2,048 scored tickets after two warmup rounds. The throughput tables use uninstrumented builds.

```sh
dotnet build -c Release scripts/benchmarks/CancellationDrain
dotnet scripts/benchmarks/CancellationDrain/bin/Release/net10.0/Strategos.Testing.dll 47 4 candidate-off phases-off.csv
dotnet scripts/benchmarks/CancellationDrain/bin/Release/net10.0/Strategos.Testing.dll 47 4 candidate-on phases-on.csv --listen
```
