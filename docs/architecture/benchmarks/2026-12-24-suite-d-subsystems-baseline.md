# Suite D of 2026-12-24: memos, agent streams, vector search and two cells (withdrawn)

> **Withdrawn on 2026-12-27.** The figures of this session are withdrawn as a comparison. Do not quote them, rank engines
> by them or compute ratios from them. The harness did not give each engine equal work and equal settings, each cell ran
> once, and the session cannot be reproduced. No qualified session replaces them yet.

Date of the session: 2026-12-24. Tracking: [#657](https://github.com/lvlup-sw/bifrost/issues/657).
Scope: Step memos, agent streaming, ontology retrieval, guardrails and ledgers, and two-cell workloads on PostgreSQL 16 and 19.
Recorded rows: [`2026-12-24-suite-d-subsystems-baseline.csv`](./2026-12-24-suite-d-subsystems-baseline.csv), 28 cells. The file is kept as history and nothing reads it.

## Why the figures are withdrawn

These points apply to all four sessions of that date:

- The command of this session was `compare.py --suites suite-d --suite-depths 32 --repeats 1`. One round for each cell supports no ranking, because the change between rounds is not known.
- The measured windows were short. Over the four sessions they were about 5 ms to 13 s, and the longest was one whole crash trial with the setup of its database.
- `census_verified=true` in the CSV is no evidence. The value was a default of the schema, and no driver wrote it.
- `barrier_verified=true` came from one preflight probe, and some arms inherited the verdict of another arm.
- The commit and WAL sync counters are not reliable. Some drivers read them while the worker pools were open, so commits were missing. They also counted the polls of the harness. The error can go in both directions.
- The report names no revision and no host, and no `host.json` was kept. The harness did not record image digests.
- The check that accepted the CSV did not look at the number of rounds or at missing arms and engines.

These points apply to this suite:

- The harness simulated the forward, the escrow transfer and the move of a bucket.
- The two cells shared one process and one PostgreSQL server.
- No other engine had an arm.
- The windows were 5 ms to 1.9 s.

## Claims that are withdrawn

| Claim of the first version | Why it does not hold |
| --- | --- |
| ~~Memo replay is 5.8x to 9.3x faster than the first write~~ | The write ran on a cold connection pool and the replay on a warm one. No worker crashed, and the metered `RunAsync` was not in the path. |
| ~~Agent steps sustain 13,303 to 14,206 streams/s~~ | 128 streams ran once in memory, in a window of about 10 ms. The step was not part of a durable workflow. |
| ~~The filtered vector search has 1.000 recall@5~~ | The value was the share of results in the right category on almost equal vectors. It was not recall against an exact search. |
| ~~Filtered HNSW search takes 4.66 to 4.90 ms p95~~ | The provider did not send the category filter to PostgreSQL, and nothing proved that a search used the index. |
| ~~Two hops and a hybrid search need 4.00 statements and no `N+1` queries~~ | The statements did not contain the category filter that the row claims to measure. |
| ~~The ledger append is O(1)~~ | Each append computes the hash of the whole ledger again. The rate in the CSV falls with the number of entries. |
| ~~Escrow borrowing offloads 24 of 32 runs to cell B~~ | A counter in the harness made the split: 32 starts and a cap of 8. The capacity escrow of the product was not in the path. |
| ~~A live bucket cutover takes 91.0 to 95.1 ms and loses no run~~ | No load ran during the move, and the arm did not move a bucket. It changed the generation of a scope that no run used. |
| ~~The p99 values of the suite~~ | 32 to 128 runs or operations are too few for a p99. |

## What replaces them

The suite was rewritten. Memos now have an arm on each engine, vector search has an exact oracle and a proof of index use, and the two cells run as separate processes with the relay, the escrow and the ownership move of the product. The guardrail and ledger arms are gone, because they use no store and no other engine. [`src/Bifrost.Benchmarks`](../../../src/Bifrost.Benchmarks/README.md#in-process-subsystem-cases) measures that code in one process.

- [CONTRACT.md](../../../verification/benchmarks/postgres-dispatch/CONTRACT.md) states the work, the load, the census and the row of each workload.
- [matrix.json](../../../verification/benchmarks/postgres-dispatch/matrix.json) lists the arms, the roles, the exclusions with their reasons and the notes.
- [profile.json](../../../verification/benchmarks/postgres-dispatch/profile.json) holds the depths, windows, limits and the minimum number of rounds.
- `qualify.py --suites` refuses a session that misses a cell, a round or a verified census. See the [harness README](../../../verification/benchmarks/postgres-dispatch/README.md#qualify-a-session).
- The [design of 2026-12-27](../../designs/2026-12-27-cross-engine-benchmark-suites.md) gives the state of each item of #657.

New figures need a full session on a dedicated host. They get their own dated report, and this one stays withdrawn.
