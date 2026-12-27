# Suite C of 2026-12-24: tenants, payloads, run search, schedules and lost workers (withdrawn)

> **Withdrawn on 2026-12-27.** The figures of this session are withdrawn as a comparison. Do not quote them, rank engines
> by them or compute ratios from them. The harness did not give each engine equal work and equal settings, each cell ran
> once, and the session cannot be reproduced. No qualified session replaces them yet.

Date of the session: 2026-12-24. Tracking: [#657](https://github.com/lvlup-sw/bifrost/issues/657).
Scope: `noisy-neighbor`, `payload-io-matrix` and three embedded recovery and history arms on PostgreSQL 16 and 19.
Recorded rows: [`2026-12-24-suite-c-stress-baseline.csv`](./2026-12-24-suite-c-stress-baseline.csv), 110 cells. The file is kept as history and nothing reads it.

## Why the figures are withdrawn

These points apply to all four sessions of that date:

- The command of this session was `compare.py --suites suite-c --suite-depths 32 --repeats 1`. One round for each cell supports no ranking, because the change between rounds is not known.
- The measured windows were short. Over the four sessions they were about 5 ms to 13 s, and the longest was one whole crash trial with the setup of its database.
- `census_verified=true` in the CSV is no evidence. The value was a default of the schema, and no driver wrote it.
- `barrier_verified=true` came from one preflight probe, and some arms inherited the verdict of another arm.
- The commit and WAL sync counters are not reliable. Some drivers read them while the worker pools were open, so commits were missing. They also counted the polls of the harness. The error can go in both directions.
- The report names no revision and no host, and no `host.json` was kept. The harness did not record image digests.
- The check that accepted the CSV did not look at the number of rounds or at missing arms and engines.

These points apply to this suite:

- In `noisy-neighbor`, DBOS used its default result poll of 1 s. Bifrost observed results each 10 ms.
- The windows of the payload cells were about 80 to 450 ms, and about 2 s for Inngest.
- The recovery arm existed only for embedded Bifrost, so it showed no comparison.

## Claims that are withdrawn

| Claim of the first version | Why it does not hold |
| --- | --- |
| ~~Bifrost.Server has nearly 1.7x to 1.8x the aggregate throughput of Restate Go under a noisy neighbor~~ | The Restate arm counted only its 600 paced quiet calls. The server arm counted all runs. |
| ~~Embedded Bifrost keeps the quiet p99 at 611 to 960 ms, and DBOS at 1,066 to 1,255 ms~~ | The DBOS latency is the result poll of its SDK, which is 1 s. The embedded arms ran raw allocator jobs that queue on the lock of one pool row, and the other engines ran workflows. |
| ~~Embedded Bifrost leads DBOS Go across the full payload matrix~~ | Each cell had 32 runs, a window of 90 to 450 ms and one round. Some leads were only 6%. |
| ~~Bifrost.Server keeps WAL at 8.7 to 9.6 KiB for each run at 32 KiB, and Restate writes 36.8 KiB~~ | The payload was one repeated byte, so PostgreSQL compressed 32 KiB to almost nothing. Real payloads do not do that. The report also left out that Restate led the server in each 32 KiB cell on PostgreSQL 16. |
| ~~Run search stays index-only at 3.55 to 5.58 ms p95 with 250,000 rows~~ | The search asked for a tenant that had no history, during about 50 ms. |
| ~~A standby takes over in about 5.5 s~~ | No standby was running. The value is the time from the kill until all runs were finished. It contains the lease of 2 s, the cold start of a new process and the rest of the runs. |
| ~~Zero lost runs and zero duplicate effects after SIGKILL~~ | The effect table had a primary key and the insert ignored conflicts, so the check could not find a duplicate. The check for lost runs was real, but it ran in one trial. |

## What replaces them

The suite was rewritten. Each engine now runs the same tenants, the same seeded payloads (one that compresses and one that does not) and the same kill of a worker. Takeover is reported and not ranked, because engines detect a lost worker in different ways.

- [CONTRACT.md](../../../verification/benchmarks/postgres-dispatch/CONTRACT.md) states the work, the load, the census and the row of each workload.
- [matrix.json](../../../verification/benchmarks/postgres-dispatch/matrix.json) lists the arms, the roles, the exclusions with their reasons and the notes.
- [profile.json](../../../verification/benchmarks/postgres-dispatch/profile.json) holds the depths, windows, limits and the minimum number of rounds.
- `qualify.py --suites` refuses a session that misses a cell, a round or a verified census. See the [harness README](../../../verification/benchmarks/postgres-dispatch/README.md#qualify-a-session).
- The [design of 2026-12-27](../../designs/2026-12-27-cross-engine-benchmark-suites.md) gives the state of each item of #657.

New figures need a full session on a dedicated host. They get their own dated report, and this one stays withdrawn.
