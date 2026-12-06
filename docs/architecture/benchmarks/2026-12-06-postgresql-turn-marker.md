# PostgreSQL per-key turn markers

The marker cut pending and marker row modifications by 74.4%. Every eight-key condition ran slower in two of its three paired rounds. At 16 clients, eight-key relaxed ranking fell from 9.37 to 7.01 median committed grants per second. The ordinary build stays on allocator schema 18. The v19 prototype is available as an [opt-in patch](../../../scripts/benchmarks/postgresql-turn-marker/prototype.patch).

The prototype stores the last turn once per physical pool, tenant and fairness key. A grant updates that marker and the pool cursor in the receipt transaction. The pool still counts active allocations and serializes selection. Other clients polling a losing reservation still take the generation and pool locks.

## Committed grant throughput

| Clients | Keys | Ranking | Grants/s, v18 → v19 | Paired change (range) | v19 faster | Receipt p95, v18 → v19 | Polls/grant, v18 → v19 |
|---:|---:|---|---:|---:|---:|---:|---:|
| 4 | 1 | Exact | 7.69 → 9.01 | +17.1% (-53% to +30%) | 2/3 | 8.28 → 7.07 s | 12.58 → 11.62 |
| 4 | 1 | Relaxed | 5.13 → 5.08 | -3.8% (-12% to +96%) | 1/3 | 12.43 → 12.55 s | 16.03 → 19.48 |
| 4 | 8 | Exact | 6.52 → 4.30 | -45.1% (-67% to +208%) | 1/3 | 9.77 → 14.87 s | 14.31 → 15.67 |
| 4 | 8 | Relaxed | 6.00 → 4.92 | -29.5% (-70% to +153%) | 1/3 | 10.63 → 12.97 s | 15.36 → 15.22 |
| 16 | 1 | Exact | 7.78 → 12.78 | +19.8% (-21% to +112%) | 2/3 | 8.17 → 4.99 s | 17.06 → 15.08 |
| 16 | 1 | Relaxed | 7.72 → 10.18 | +17.4% (-13% to +143%) | 2/3 | 8.24 → 6.27 s | 20.12 → 18.44 |
| 16 | 8 | Exact | 8.07 → 7.86 | -2.7% (-65% to +73%) | 1/3 | 7.87 → 8.07 s | 16.97 → 16.42 |
| 16 | 8 | Relaxed | 9.37 → 7.01 | -25.3% (-72% to +47%) | 1/3 | 6.80 → 9.08 s | 17.80 → 17.70 |

The fixture preloaded 64 reservations for one tenant and generation. Each client owned a fixed subset, immediately retried a full response, then claimed and completed each accepted job. The pool, tenant and per-key active caps stayed at four as the client count rose from 4 to 16. Exact and relaxed used the same class mix, a one-minute interactive credit and 16 stripes for relaxed. The timer ran from simultaneous client release to observation of the last committed receipt. Each row reports the median of three measured bursts after a warmup on each revision. The paired change is the median of the three within-round ratios with their range. It can differ from the ratio of the two displayed throughput medians. All eight conditions changed sign across rounds. Per-round p50, p95 and p99 receipt latency and poll counts are in the [raw results](postgresql-turn-marker-rounds.csv).

The control used v18 on `545e24ff`. The final selector matches the #351 integration commit `c874871721bf1a79b19c43f6390357d6aee9f651`. Both arms ran on the same i9-13900K, .NET 10.0.15 and PostgreSQL 16.16 with fsync, synchronous commit and full-page writes enabled. They used separate databases in one loopback container and ran in exclusive benchmark windows, with revision, client count, key count and policy order rotated. Setup, final completion and process startup sit outside the throughput timer. The WAL counters cover the full burst including setup and completion. They include PostgreSQL checkpoint activity and full-page images. The production workflow's durable deferral is outside this polling fixture.

## The rejected selector

With 64 pending rows and eight keys, an ordinary inner join let PostgreSQL pair each pending reservation with all eight markers before looking up its intent. That produced 512 intent index probes and filtered 448 extra rows. Looking up the scalar turn by the already-eligible pool, tenant and key restored 64 intent probes. On the same isolated fixture, EXPLAIN ANALYZE reported 1.448 ms for the direct join, 0.293 ms for the corrected lookup and 0.327 ms for v18. Those individual planner traces explain why the first query lost time. The throughput table uses the full allocator with the corrected query. [Selector plans](postgresql-turn-marker-plans.txt) · [Scored bursts before the direct-join trial was stopped](postgresql-turn-marker-rejected.csv)

## What changes with retained history

Both revisions added the same 64 completed receipts per burst and used a fresh physical pool per burst. PostgreSQL refreshed table statistics independently during the run. By the sixth four-cell block, v18 had recorded six automatic analyses of `intent` and `workflow_pending`. V19 had recorded seven on those tables and its marker table. The capture was taken after 20 completed bursts on v18 and 24 on v19. Maintenance counts were sampled once, so they cannot attribute an individual burst's elapsed time.

To control for history, two separate databases received the same 64 pending jobs across eight keys. The second state added the same 1,024 completed receipt rows from the benchmark to both databases. The final state kept those receipts and removed the same 48 pending rows. We explicitly analyzed each schema, warmed the query and took 25 EXPLAIN ANALYZE observations of the unchanged state. Each probe returned the same number of winning candidates for all three selectors. These probes had no competing clients and issued no grants. [Paired selector samples](postgresql-turn-marker-selector.csv)

| Retained receipts | Pending | v18 median execution | v19 median execution | Shared page hits, v18 → v19 |
|---:|---:|---:|---:|---:|
| 0 | 64 | 0.208 ms | 0.273 ms | 323 → 387 |
| 1,024 | 64 | 0.530 ms | 0.588 ms | 101 → 165 |
| 1,024 | 16 | 0.243 ms | 0.266 ms | 53 → 69 |

The scalar query paid one extra cached page hit per eligible reservation at all three depths/history combinations. This isolated an additional 23–65 microseconds of selector execution per poll. Statistics, polling order, waiting on the shared generation/pool locks, and commit latency can all affect the full burst. The measurements do not assign the end-to-end spread to one of them.

## Durable row writes

Both arms completed 2,048 unique receipts and 2,048 outcomes across all 32 bursts, including warmups. Both pending tables ended empty. V19 retained zero markers. `pg_stat_user_tables` counted 35,840 v18 sibling updates and zero v19 pending-row updates. V19 also performed 144 marker inserts, 5,856 updates and 144 deletes. All 5,856 marker updates used PostgreSQL heap-only tuples. Both pending tables received 2,048 inserts and 2,048 deletes. Across these two relations, row modifications fell from 39,936 to 10,240, a 74.4% reduction. These counts include the cost of maintaining marker reference counts on reservation and cleanup. [Database row counters](postgresql-turn-marker-row-writes.csv)

The full-burst WAL counter across the scored hot-key cases fell from 9.59 MiB to 7.78 MiB. Across eight-key cases it changed from 8.81 MiB to 8.58 MiB. WAL also includes generation and pool updates, receipts, work history, outcomes, and PostgreSQL maintenance.

## Correctness and deployment

Migration 19 seeds each marker with the largest v18 turn stamp for that key. Each grant compares that stamp with the oldest currently eligible reservation position. Expiring or superseding a reservation reveals the next eligible position. Inserts and deletes track the number of reservations on each marker, so committed pending, generation cleanup and scheduled expiry all retire empty keys. Two tenants using the same key name keep independent markers. Quiesce old writers before applying the migration. A v18 writer's insert omits the required v19 rotation flag and fails closed. Existing reservations keep their effective turn through the upgrade.

- The allocator, schema-model and schedule-journal tests passed 72/72 with an independent recovery database. Two independent clients enforced the one-slot limit when a cold key arrived during a hot grant. With matching key names, both ranking modes returned `left/hot, right/hot, left/cold, right/cold, left/hot, right/hot`. The fixture also checked sampled stripe winners, cross-tenant rotation, expiry, supersession, stale leases and immutable receipt replay. [Turn marker tests](https://github.com/lvlup-sw/bifrost/blob/c874871721bf1a79b19c43f6390357d6aee9f651/tests/Bifrost.Durable.Tests/PostgresAllocatorTests.TurnMarker.cs)
- Killing the client connection after staging a grant rolled back its marker, receipt and reservation deletion together. Killing it after commit preserved the same work ID and replay returned Duplicate. The independent whole-server test sent SIGKILL to PostgreSQL with durability enabled, restarted it with the same data directory, recovered the committed hot receipt, retried the uncommitted cold grant with a fresh work ID and enforced the cap of two. [Server crash check](https://github.com/lvlup-sw/bifrost/blob/c874871721bf1a79b19c43f6390357d6aee9f651/scripts/benchmarks/verify-postgresql-turn-crash.sh)
- Initial generation and scheduled cleanup could take a marker before another writer's pool lock. Both two-session controls deadlocked with PostgreSQL error 40P01. The corrected cleanup obtains affected pool locks in sorted order before deleting rotating reservations. Both controls completed and retained the two expected reservations. The v18 upgrade matrix verified effective turn scores across two pools and two tenants including later arrivals, and rejected the legacy insert. [Schema checks](https://github.com/lvlup-sw/bifrost/blob/c874871721bf1a79b19c43f6390357d6aee9f651/scripts/ci/schema-migrations.sh)

## Reproduce

From a full clone with #351 fetched, the runner checks out both exact revisions in a temporary directory and applies the same measurement code to the v18 control. Give each revision a separate, empty PostgreSQL database with schema creation privileges. Use .NET 10.0.404 and an idle machine. The runner writes one CSV per revision, client count and round. Round zero warms each case. [Paired runner](../../../scripts/benchmarks/run-postgresql-turn-markers.sh)

```sh
export BIFROST_PG_V18_CONNECTION='Host=localhost;Database=turns_control;Username=postgres;Password=...'
export BIFROST_PG_V19_CONNECTION='Host=localhost;Database=turns_marker;Username=postgres;Password=...'
scripts/benchmarks/run-postgresql-turn-markers.sh turn-results
```

For a local v19 qualification from the default PR head, create a separate checkout and apply the patch. It reproduces the candidate allocator, schema, affected fixtures and migration checks. Set the workload and recovery connection strings to different disposable PostgreSQL clusters. The server-crash driver starts its own disposable loopback container.

```sh
git worktree add --detach ../bifrost-marker-trial HEAD
cd ../bifrost-marker-trial
git apply scripts/benchmarks/postgresql-turn-marker/prototype.patch
export STRATEGOS_ALLOCATION_TEST_CONN='Host=localhost;Database=workload;Username=postgres;Password=...'
export STRATEGOS_RECOVERY_CONTROL_TEST_CONN='Host=other-postgres;Database=control;Username=postgres;Password=...'
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/(PostgresAllocatorTests)|(StoreMigrationModelTests)|(ScheduleJournalTests)/*'
scripts/benchmarks/verify-postgresql-turn-crash.sh
```

If trialing with a copy of an existing v18 workload, stop every allocator writer first and apply `20261204000019_KeyTurnMarker` with the patched `bifrost-schema` tool. Grant the runtime role SELECT, INSERT, UPDATE and DELETE on `strategos_allocation.workflow_key_turn` before starting v19 writers. The pre-upgrade backup preserves a return path to schema 18.
