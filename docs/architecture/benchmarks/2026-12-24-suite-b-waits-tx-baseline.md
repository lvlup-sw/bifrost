# Suite B of 2026-12-24: timers, signals, approvals and transactional messages (withdrawn)

> **Withdrawn on 2026-12-27.** The figures of this session are withdrawn as a comparison. Do not quote them, rank engines
> by them or compute ratios from them. The harness did not give each engine equal work and equal settings, each cell ran
> once, and the session cannot be reproduced. No qualified session replaces them yet.

Date of the session: 2026-12-24. Tracking: [#657](https://github.com/lvlup-sw/bifrost/issues/657).
Scope: `sleep-timers`, the signal and approval workloads and `tx-admit-emit` on PostgreSQL 16 and 19.
Recorded rows: [`2026-12-24-suite-b-waits-tx-baseline.csv`](./2026-12-24-suite-b-waits-tx-baseline.csv), 36 cells. The file is kept as history and nothing reads it.

## Why the figures are withdrawn

These points apply to all four sessions of that date:

- The command of this session was `compare.py --suites suite-b --suite-depths 64 --repeats 1`. One round for each cell supports no ranking, because the change between rounds is not known.
- The measured windows were short. Over the four sessions they were about 5 ms to 13 s, and the longest was one whole crash trial with the setup of its database.
- `census_verified=true` in the CSV is no evidence. The value was a default of the schema, and no driver wrote it.
- `barrier_verified=true` came from one preflight probe, and some arms inherited the verdict of another arm.
- The commit and WAL sync counters are not reliable. Some drivers read them while the worker pools were open, so commits were missing. They also counted the polls of the harness. The error can go in both directions.
- The report names no revision and no host, and no `host.json` was kept. The harness did not record image digests.
- The check that accepted the CSV did not look at the number of rounds or at missing arms and engines.

These points apply to this suite:

- Bifrost observed results each 10 ms. DBOS used its default queue poll of 1 s and result poll of 1 s.
- The late signals of DBOS went out after a fixed 25 ms and not after proof that the run waits.
- The Restate latency was measured and then discarded, and its cells were blank without a reason.
- In `tx-admit-emit` the DBOS arm inserted the order and started the workflow in two steps, although its client can do both in one transaction. Its order inserts were not in its costs.
- The design named a RabbitMQ arm. The session had none, and the report did not say so.

## Claims that are withdrawn

| Claim of the first version | Why it does not hold |
| --- | --- |
| ~~2,048 parked runs held at most 128 slots, with zero slot leaks~~ | The runs never slept all at the same time, and the check could not see a sleeping run that holds a slot. |
| ~~`wake_lag_p99` is 16,678.9 ms at 2,048 timers~~ | The clock started before the admission of the run, so the value contains the time to start the runs. |
| ~~Bifrost and Bifrost.Server outpace DBOS Go on durable timers~~ | DBOS used polls of 1 s, and the wake clock started at a different point in each engine. The same rows gave DBOS the lower p99 and Restate the higher throughput, and the report did not say so. |
| ~~Embedded Bifrost handles early signals faster than DBOS Go, 68.0 against 40.6 runs/s~~ | DBOS polled its queue each 1 s, and one such wait is most of the 1.6 s that its cell took. |
| ~~Zero orphaned mailbox rows, compared with DBOS Go~~ | The rows contain no mailbox count. |
| ~~Atomic admission and `End.Emit` run at 42.1 runs/s against 10.3 runs/s through Wolverine~~ | The Wolverine arm also waited for the delivery to its inbox. The two arms did unequal work. |

## What replaces them

The suite was rewritten. The parked loads now start 2,048 to 10,000 runs, prove from the store that all of them wait and hold no slot, and only then release them on a fixed schedule. RabbitMQ and Wolverine are two separate diagnostic arms.

- [CONTRACT.md](../../../verification/benchmarks/postgres-dispatch/CONTRACT.md) states the work, the load, the census and the row of each workload.
- [matrix.json](../../../verification/benchmarks/postgres-dispatch/matrix.json) lists the arms, the roles, the exclusions with their reasons and the notes.
- [profile.json](../../../verification/benchmarks/postgres-dispatch/profile.json) holds the depths, windows, limits and the minimum number of rounds.
- `qualify.py --suites` refuses a session that misses a cell, a round or a verified census. See the [harness README](../../../verification/benchmarks/postgres-dispatch/README.md#qualify-a-session).
- The [design of 2026-12-27](../../designs/2026-12-27-cross-engine-benchmark-suites.md) gives the state of each item of #657.

New figures need a full session on a dedicated host. They get their own dated report, and this one stays withdrawn.
