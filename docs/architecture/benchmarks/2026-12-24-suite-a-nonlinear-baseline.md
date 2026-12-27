# Suite A of 2026-12-24: forks, branches, retries and compensation (withdrawn)

> **Withdrawn on 2026-12-27.** The figures of this session are withdrawn as a comparison. Do not quote them, rank engines
> by them or compute ratios from them. The harness did not give each engine equal work and equal settings, each cell ran
> once, and the session cannot be reproduced. No qualified session replaces them yet.

Date of the session: 2026-12-24. Tracking: [#657](https://github.com/lvlup-sw/bifrost/issues/657).
Scope: `fork4`, `branch-loop` and the three saga workloads on PostgreSQL 16 and 19.
Recorded rows: [`2026-12-24-suite-a-nonlinear-baseline.csv`](./2026-12-24-suite-a-nonlinear-baseline.csv), 40 cells. The file is kept as history and nothing reads it.

## Why the figures are withdrawn

These points apply to all four sessions of that date:

- The command of this session was `compare.py --suites suite-a --suite-depths 64 --repeats 1`. One round for each cell supports no ranking, because the change between rounds is not known.
- The measured windows were short. Over the four sessions they were about 5 ms to 13 s, and the longest was one whole crash trial with the setup of its database.
- `census_verified=true` in the CSV is no evidence. The value was a default of the schema, and no driver wrote it.
- `barrier_verified=true` came from one preflight probe, and some arms inherited the verdict of another arm.
- The commit and WAL sync counters are not reliable. Some drivers read them while the worker pools were open, so commits were missing. They also counted the polls of the harness. The error can go in both directions.
- The report names no revision and no host, and no `host.json` was kept. The harness did not record image digests.
- The check that accepted the CSV did not look at the number of rounds or at missing arms and engines.

These points apply to this suite:

- Bifrost observed results each 10 ms. DBOS used its default queue poll of 1 s and result poll of 1 s.
- The Bifrost.Server arms emulated the fork, the child workflow and the compensation inside benchmark handlers.
- Restate used 64 producers and the other engines 16.
- `fork8` had only an embedded arm. The Inngest arms had no rows, and the report did not say so.
- The session had no latency figures for this suite.

## Claims that are withdrawn

| Claim of the first version | Why it does not hold |
| --- | --- |
| ~~Bifrost commits 4x fewer transactions than DBOS Go on `fork4`~~ | The counters of Bifrost were read with an open pool and those of DBOS after its shutdown. The polls of the harness were in the counts of Bifrost. |
| ~~Embedded Bifrost reaches 2.6x to 3.0x higher throughput than DBOS Go on `fork4`~~ | Bifrost observed results each 10 ms. DBOS used its default queue poll of 1 s and result poll of 1 s. At 64 runs the ratio shows mostly these polls. |
| ~~Bifrost.Server leads `branch-loop`, `saga-0` and `saga-retry` by 1.4x to 2.0x over Restate Go~~ | The server arms did not run the native graph, and the two drivers used a different number of producers (16 and 64). |
| ~~The HTTP/2 bucket shows sharp workload specialization~~ | The leads and the losses come from the same unequal arms, once each. |
| ~~Restate leads `saga-compensate` because the server uses an extra binding evaluation pass~~ | The server arm did up to four attempts with a delay of 25 ms before it compensated. The explanation was not measured. |
| ~~Zero held slots and zero fallback documents across all workloads~~ | The rows contain no slot count, so the session has no evidence for it. |
| ~~The barrier and the `EffectId` reuse are verified on all 40 cells~~ | One probe ran for a group of arms, before the load. Only the two Bifrost arms checked the `EffectId`. |
| ~~The compensation ledger and the census are verified on all 40 cells~~ | The census did not check the compensations of the DBOS and Restate arms. |
| ~~The bold winner of each table row~~ | No cell has more than one round. |

## What replaces them

The suite was rewritten. Each engine now runs its native fork, child workflow and compensation, and each driver polls for results at the same interval. The engines that can apply the retry policy of the profile use it, and Inngest is excluded from `saga-retry`. `fork8` has an arm on each engine.

- [CONTRACT.md](../../../verification/benchmarks/postgres-dispatch/CONTRACT.md) states the work, the load, the census and the row of each workload.
- [matrix.json](../../../verification/benchmarks/postgres-dispatch/matrix.json) lists the arms, the roles, the exclusions with their reasons and the notes.
- [profile.json](../../../verification/benchmarks/postgres-dispatch/profile.json) holds the depths, windows, limits and the minimum number of rounds.
- `qualify.py --suites` refuses a session that misses a cell, a round or a verified census. See the [harness README](../../../verification/benchmarks/postgres-dispatch/README.md#qualify-a-session).
- The [design of 2026-12-27](../../designs/2026-12-27-cross-engine-benchmark-suites.md) gives the state of each item of #657.

New figures need a full session on a dedicated host. They get their own dated report, and this one stays withdrawn.
