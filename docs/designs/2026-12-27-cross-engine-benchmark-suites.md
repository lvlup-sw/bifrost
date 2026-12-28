# Cross-engine benchmark suites A to D

Date: 2026-12-27. Status: implemented, not yet measured. Tracking: [#657](https://github.com/lvlup-sw/bifrost/issues/657).
Supersedes: [Sophisticated Benchmark Suite, 2026-12-24](archive/2026-12-24-sophisticated-benchmark-suite.md).

This page states the goals, the decisions and the state of each item of #657. The values are in the harness, and this page links to them:

- [CONTRACT.md](../../verification/benchmarks/postgres-dispatch/CONTRACT.md): the driver interface, the load shapes, the census, the row and the work of each workload.
- [profile.json](../../verification/benchmarks/postgres-dispatch/profile.json): depths, windows, limits, retry policy and seed.
- [matrix.json](../../verification/benchmarks/postgres-dispatch/matrix.json): the arms and roles of each engine, the notes, and the exclusions with their reasons.
- [README.md](../../verification/benchmarks/postgres-dispatch/README.md#suite-session-on-a-dedicated-host): how to run, qualify and publish a session.

## Why the first version was replaced

The first suites merged with four smoke-size reports of 2026-12-24. A later audit found that the engines did not do equal work.
Some engines used result polls of 1 s and others of 10 ms. Some server arms did a workflow feature inside the benchmark handler.
Several checks could not fail. The four reports are withdrawn, and each one lists its withdrawn claims:
[Suite A](../architecture/benchmarks/2026-12-24-suite-a-nonlinear-baseline.md),
[Suite B](../architecture/benchmarks/2026-12-24-suite-b-waits-tx-baseline.md),
[Suite C](../architecture/benchmarks/2026-12-24-suite-c-stress-baseline.md) and
[Suite D](../architecture/benchmarks/2026-12-24-suite-d-subsystems-baseline.md).

## Goal

Measure the same work on Bifrost, Bifrost.Server, DBOS, Restate and Inngest, with the same limits and the same proof of the result.
Say where Bifrost is faster, where it is slower and where the data shows no difference. If two engines cannot do the same work,
record that and do not rank them.

## Decisions

1. **One contract.** Each driver has the commands `suite-probe` and `suite-run`, reads the resolved profile and has no default of its own. Each row holds the hash of the profile.
2. **Native features.** An arm uses the feature of its engine: a fork is a fork of the engine, and a compensation is a compensation of the engine. The harness does not imitate a missing feature. The matrix records an exclusion, or a note if a supported setting of the engine comes close.
3. **Explicit exclusions.** Each engine has an arm or a reason in each workload. The harness refuses a matrix with a gap.
4. **Roles.** Only `ranked` arms get a verdict. `control` arms show a baseline inside one engine. `diagnostic` arms show a cost and are not compared.
5. **Topology buckets.** A verdict exists only inside one bucket (candidate invariant `U-20`, open in [#655](https://github.com/lvlup-sw/bifrost/issues/655)).
6. **Load shapes.** `closed` keeps a number of runs in flight, `open` offers a fixed rate, `parked` starts all runs and proves that they wait, and `fixed` does a fixed number of operations. A row is valid only if the driver proves that the load was real.
7. **Census from the store.** After the drain the driver compares each run with the value that its index implies. A completion count is not evidence.
8. **Paired verdicts.** The rounds run in pairs: a random order and its reverse. A verdict needs the minimum number of rounds, an interval of the paired ratios that excludes 1, and the minimum effect of the profile. All other cells say `no difference shown`. A pair with a saturated arm has no ratio. Each report states the number of verdicts and how many would be wrong by chance.
9. **Fail closed.** `qualify.py --suites` refuses a session with a missing cell, a failed block, a dirty tree, another profile or changed reports. It also refuses a host whose CPU sets share a core or which has too little memory, a round with a slow disk at its start, and a load of other programs before a round or before a block. A round with such a sample can run again. The site shows only qualified sessions, with each resume and each replaced round.
10. **Placement.** The store CPUs run the store and the engine server, also the server of `bifrost-server`. The worker CPUs run the handlers, an embedded engine and the load generator. All servers use the network of the host, so no unpinned proxy handles the round trips.
11. **Equal start.** Each measured cell gets a new driver process and a new store with an empty data directory. The drivers run from a copy with recorded hashes and in an environment that holds only the listed variables.
12. **Cheapest supported form.** Each engine gets the cheapest supported form of a start, a child and a wake. DBOS starts runs and children directly in the process, without a queue. Forms that cost more are diagnostic arms.
13. **Production settings.** A ranked arm uses a configuration that its product accepts in production. `bifrost-server` therefore signs its dispatches and callbacks, and a diagnostic arm shows the cost.
14. **Gates in the workers.** If the limit of an engine also counts waiting runs, the arm keeps the vendor default, and a gate in the worker limits the step bodies.

## State of each item of #657

"Implemented" means that the code and its functional checks exist. No row of this table is a measured result.

| Item | State |
| --- | --- |
| Suite A, fork-4 and fork-8 | Implemented. Both widths have a ranked arm on all five engines, and no engine is excluded. |
| Suite A, branches, loops and child workflows | Implemented on all five engines. |
| Suite A, retry and compensation | Implemented. The control without faults and the compensation run on all five engines. Inngest is excluded from `saga-retry`, because its server waits at least 1 s before a retry. |
| Suite B, 2,048 to 10,000 timers with no held slot | Implemented on all five engines. The timers are parked at the same time. The driver proves from the store that all runs sleep and that they hold no slot, and only then the first timer is due. The row must have `parked_peak` equal to the depth and `parked_slots` equal to 0. DBOS runs start without a queue, and the limit of Restate also counts waiting runs, so a gate of the harness in the worker limits the step bodies of both. The matrix notes it. The size of 10,000 ran once with the `standard` profile, on a small shared machine. That was a functional check and no measurement. |
| Suite B, wake latency | Implemented. The clock of each run is its due time, in each engine. Each ranked arm of a parked workload must report the lag to its first handler after the wait. Inngest rounds a delay to a full second, and the matrix notes it. |
| Suite B, signals and approvals | Implemented. Late signals and approvals run on all five engines, and a signal goes out only after the run is parked. Inngest is excluded from `signal-early`, because it does not keep an event that arrives before the wait. DBOS has no approval feature, so its arm sends a message, and the matrix notes it. |
| Suite B, transactional start and outbox | Implemented for Bifrost, Bifrost.Server and DBOS. Restate and Inngest are excluded, because they cannot join the PostgreSQL transaction of the caller. |
| RabbitMQ, separate from Wolverine | Implemented. `bifrost-rabbitmq-tx-admit-emit` and `bifrost-wolverine-tx-admit-emit` are two diagnostic arms without a verdict. The RabbitMQ arm is in the `event-driven-broker` bucket and starts its own broker. Its emitter belongs to the benchmark, because the product has none for its producer outbox. |
| Suite C, noisy neighbor | Implemented on all five engines, with controls for the policies of Bifrost and DBOS. |
| Suite C, payload and handler time | Implemented on all five engines, with a payload that compresses and one that does not. |
| Suite C, run search and schedules | Implemented for embedded Bifrost only. The other engines are excluded, because the arms measure features of Bifrost. |
| Suite C, lost worker | Implemented on all five engines. The takeover times are reported and not ranked, because the engines detect a lost worker in different ways. |
| Suite D, memoized steps | Implemented on all five engines. The write is ranked and the replay is not. |
| Suite D, agent stream and vector search | Implemented for embedded Bifrost, with plain Npgsql arms as controls of the vector search. The other engines are excluded, because the arms measure features of Bifrost. |
| Suite D, two cells | Implemented for Bifrost.Server: forwarded starts, an escrow transfer, a move of a drained bucket and a lost cell. It is one host with one PostgreSQL server. A move under load is not implemented, because a move of the product carries no runs. |
| Suite D, guardrails, bandits, ledgers, hybrid ranking and graph traversal | Not in the suites, because there is no equal work on another engine. `src/Bifrost.Benchmarks` measures the intent check, the agent selection, the ledgers, the rank fusion and the graph traversal in one process and without a store. No benchmark runs hybrid search or traversal on PostgreSQL. |
| Site | Implemented. The explorer reads `benchmarks/src/data/suites.json`, and only `scripts/benchmarks/suite-site-data.py` writes it. It shows the planned matrix until a session qualifies. |
| Comparison on a dedicated host | Open. See below. |
| `migration-replay.json` | Open. It needs a new baseline session on a dedicated host, and `postgres-dispatch-site-data.py` writes it. |
| Catalog decision for `U-20` | Open in [#655](https://github.com/lvlup-sw/bifrost/issues/655). |

The text of each exclusion and each note is in `matrix.json`. The [limits of the suites](../../verification/benchmarks/postgres-dispatch/README.md#limits-of-the-suites) are in the README.

## What needs a dedicated host

1. One standard round of the cells that can fail at full size: 10,000 timers, the noisy neighbor, the forks and the transactional start at depth 1,024, payloads of 32 KB, the lost worker and run search on 1,000,000 rows.
   They ran once on 2026-12-27 on a small shared machine, which is no measurement. The noisy-neighbor block of embedded Bifrost failed there, because its FIFO, relaxed and keyed-relaxed arms do not sustain the load. The others passed after fixes.
   The [README](../../verification/benchmarks/postgres-dispatch/README.md#suite-session-on-a-dedicated-host) has the command and the times. Run it again on the dedicated host before a session.
2. A qualified session of each suite. No driver has run a full `standard` session yet.
3. A baseline session for `migration-replay.json`.
4. The two optional experiments that [#589](https://github.com/lvlup-sw/bifrost/issues/589) (closed) moved to #657: cold WAL against `--warm-wal`, and embedded `KeyedRelaxed` at 4,000 jobs/s. They use the baseline modes and are separate from Suites A to D. A session with `--warm-wal` does not qualify.

## Accuracy of the timestamps

No engine includes the commit that makes its own end timestamp durable, because each one takes the timestamp before that commit.
The end of a DBOS run is the begin of its last transaction in whole milliseconds, so its latency can be about 1 ms too low.
A report must not explain a difference of this size.

## Not goals

- A ranking over topology buckets, or one number for an engine.
- A replacement of the baseline modes (single-job drains, three-step workflows, paced latency). They keep their own rules and history.
- A new public API of the product for a benchmark. Where an arm needs an internal call, the README says so.
- Production recovery evidence. [#335](https://github.com/lvlup-sw/bifrost/issues/335) owns it.
