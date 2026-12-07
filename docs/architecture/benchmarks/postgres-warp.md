# PostgreSQL grant-next and Warp

Grant-next is the production default for background PostgreSQL workflow admission. A wake can admit the next eligible visit in the pool and commit the receipt and workflow link together. A direct admission still addresses its original invocation. The standard host also sends a wake when a completion frees capacity. Explicit pauses and scheduled occurrence claims keep their own admission rules. [Dispatch guide](../../src/content/docs/guide/dispatch-policy.md#how-postgresql-admits-the-next-job)

## Persisted completions per second

> **Superseded by allocator migrations 20–21 (`286be5bf`):** Production `PostgresWorkDispatcher` defaults now use set-based CTE handoff and stripe-sharded relaxed pools, reaching **14,057/s** (`Relaxed`) and **11,399/s** (`KeyedRelaxed`) at 20,000 jobs against Warp, TickerQ, and Hangfire. See [PostgreSQL dispatch comparison](postgres-dispatch-comparison.md).

The follow-up measured continuous refill, combined grants and leases, SQL batches and the full workflow host. It traced the three hosted stalls to their release wakes. [Durable slot refill and SQL batches](postgres-refill.md)

Each column is a completed no-op backlog on the same host with four execution slots. The clock spans the first and last terminal row timestamps in PostgreSQL. Each Bifrost allocator row used one tenant, one generation, eight equally backlogged keys, a pool and tenant cap of four, a per-key cap of one and four priority stripes. Each Bifrost arm checked every job identity. Warp counted the terminal jobs in its upstream harness. A higher rate is better.

| Path | 64 jobs | 2,048 jobs | 20,000 jobs |
|---|---:|---:|---:|
| Unindexed allocator, single grants and completions | 59.16 | 49.38 | 18.65 |
| Indexed turns, single grants and completions | 46.36 | 50.06 | 62.40 |
| Indexed turns, four grants per transaction | 64.74 | 71.47 | 75.63 |
| Indexed turns, four completions per transaction | 66.36 | 60.86 | 73.44 |
| Indexed turns, four grants and four completions per transaction | 157.83 | 143.51 | 94.12 |
| Warp default dispatcher | 748.22 | 740.76 | 1,037.54 |
| Warp dispatcher with prefetch | 704.32 | 1,907.85 | 1,368.45 |
| Warp independent workers | 499.19 | 440.62 | 1,024.93 |

At 20,000 jobs, indexing and batching both sides delivered **94.12/s**, **5.05×** the unindexed allocator and **9.1%** of the Warp default. Within the indexed implementation, batching both sides increased throughput by **50.8%** at that depth. The 64-job case has a short measurement window. [Bifrost clocks and transactions](postgres-warp-bifrost.csv) · [Upstream Warp measurements](postgres-warp-upstream.csv)

## What the experiments measured

- **Allocator.** Bifrost filled four slots, committed each worker lease before the empty handler and waited for each group's durable outcomes. A batch of four ran four allocator operations in one transaction. Between grants the allocator selected the next eligible key again and rechecked capacity. Completion transactions checked each lease. The indexed experiment keeps one turn marker per live key and indexes the next reservation and the best job in each stripe. If a front row is expired or superseded, it searches again with the eligibility checks inside the query. Production uses migration 18. The comparison installs the experimental schema and batch settings in its disposable databases.
- **Hosted workflow.** On the production integration at `1a2f2061`, a separate 64-job drain exercised Wolverine's durable admission inbox and outbox, Marten visit links, worker leases and typed outcomes. Each invocation had its own workflow scope. Its test worker looked for admitted work every 5 ms. It persisted **4.55 completions/s**. Host start to final completion was 14.47 s. Three gaps of at least 250 ms accounted for 13.26 s of the 14.06 s between first and last persisted outcomes. Admission to recorded outcome took 12.31 ms at the median and 30.14 ms at p95. These gaps locate the next profiling target at dispatch and refill. Attribution to a particular component requires transport and claim timestamps. The deeper runs below the workflow layer measure the allocator in isolation.
- **Warp.** The upstream no-op comparison used one server, four execution slots and its own worker loops. The default dispatcher groups claims. Its prefetch mode can reserve future work, and its single-worker mode uses independent claimers at the same configured concurrency. Warp exercises its queue ownership rules. Bifrost additionally enforces tenant/key rotation and per-key capacity, and its hosted path journals workflow recovery. Warp’s workers refill as slots free up. The shared metric counts persisted completions. [Benchmark source](https://github.com/moberghr/warp/tree/128ac1bbc9cf67f121446175766ab0557001d1e7/src/benchmarks/Warp.Comparison)
- **Host and provenance.** Intel Core i9-13900K, Linux x64, .NET SDK 10.0.404 / runtime 10.0.15. PostgreSQL 16.16 ran on loopback with two CPUs and 4 GiB, with fsync, synchronous commit and full page writes enabled. The measured .NET processes used `DOTNET_PROCESSOR_COUNT=4`. Each arm had a fresh database and 200 warmup jobs. Setup and backlog submission preceded timing. The allocator experiment was built from `509d03e5` with the archived query overlay. The production host and durable suite ran against `1a2f2061`. Warp ran at `128ac1bb` with project targets restricted to the installed .NET 10 SDK. Measured arms ran serially. Each cell is one observed drain. A separate smoke run built the archived overlay on the production integration with zero warnings and passed a 64-job four-by-four drain at 94.94/s. The scored short run measured 157.83/s.

## Where the time went

Across the full 20,000-job drain the unindexed policy updated **24,990,000 pending rows** to rotate keys. The indexed policy performed **19,992 turn-marker updates and zero pending-row updates**. Each of the eight keys retires when its last pending job leaves. Inserts and deletes are separate from these update counts.

On the same partially drained 20,000-job database, two read-only plans returned the same four stripe heads. Joining validity checks before taking the indexed front recorded 11,903 shared-buffer hits and took 29.249 ms. Reading each front first and validating it reduced this to 138 buffer hits and 0.397 ms. The isolated plan probe allowed one additional tenant slot so it could read eligible work with four active jobs. The scored drains all kept their four-slot cap. Plan timing covers only candidate selection.

The four-by-four drain recorded 40,001 generation-lock statements at 3.194 ms mean execution time, including waits. Fair selection took 0.178 ms mean execution plus 0.531 ms mean planning across its 20,000 calls. Concurrent leases can wait on the same generation, so adding these durations would overstate elapsed drain time.

At a depth of 20,000 jobs, batching grants and completions cut Bifrost's measured application transactions from 60,000 to 30,000, including the individual lease claims. Warp's default dispatcher reported 0.405 database commits per job. Its prefetch dispatcher reported 0.182. Warp sends several claims in one SQL statement and unnests a batch of fenced completion records in one write. Bifrost's transaction batches still make individual database calls per ticket. The next comparison worth running is one server-side statement per batch with the existing per-ticket fences and strict rotation, followed by independent refill as each slot frees. The hosted result also warrants a trace from a committed capacity release through wake delivery and the next claim. [Warp PostgreSQL provider](https://github.com/moberghr/warp/blob/128ac1bbc9cf67f121446175766ab0557001d1e7/src/core/providers/Warp.Provider.PostgreSql/PostgresWarpSqlQueries.cs) · [Warp completion flusher](https://github.com/moberghr/warp/blob/128ac1bbc9cf67f121446175766ab0557001d1e7/src/core/Warp.Worker/CompletionFlusher.cs)

## Fairness, capacity and recovery

- The production durable suite passed 225 tests. Its 43 skipped cases require extra fixtures or an explicit opt-in. A separate workload and control database run passed 36 recovery cases. A separate PostgreSQL kill-and-restart test retained the committed receipt, discarded the open transaction and elected the same winner on replay.
- Eight indexed integration cases passed. They exercised tenant and key rotation, pool/tenant/key caps under concurrent grants, a busy generation, external admission cutoff, stale key and stripe heads, and a cold key submitted during a four-grant transaction. After the cold reservation committed, it received service within two released slots. The drain also checked the exact eight-key rotation on every grant.
- A separate hard kill interrupted four staged completions and four replacement grants. After restart, the previous four completions remained durable and the four existing leases still held all capacity. Replaying those leases and granting again produced the same four invocation winners in order, with fresh work IDs. The final census contained 12 outcomes, zero pending jobs and zero turn markers.

## Reproduce

From a clean checkout, run the following with .NET 10, Python 3, Git and Podman. Provide a new output directory. The driver builds the production integration with an isolated benchmark overlay, runs the indexed assertions and crash driver, checks out the pinned upstream Warp commit and creates a disposable local PostgreSQL server. The Bifrost CSV includes time from the first grant request and a separate clock between observed completion commits. Warp's JSON also includes statements, WAL and observed database commits per job. [Benchmark source and SQL](../../../verification/benchmarks/postgres-grant-next/)

```bash
python3 verification/benchmarks/postgres-grant-next/compare.py /tmp/bifrost-warp-results
```
