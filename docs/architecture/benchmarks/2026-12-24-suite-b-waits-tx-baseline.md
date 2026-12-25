# Suite B: Durable Waits, Signals, Approvals, and Transactional Boundaries (PG 16 & PG 19 Baseline)

This report records the live verification baseline for Suite B (`B1` durable sleep timers, `B2` external signals/approvals/awakeables, and `B3` caller-owned atomic transaction admission + `End.Emit` outbox) from Epic #657.

- **Data source:** [`2026-12-24-suite-b-waits-tx-baseline.csv`](2026-12-24-suite-b-waits-tx-baseline.csv) (36 validated cells: 18 arms on PostgreSQL 16 and 18 arms on PostgreSQL 19).
- **Hardware pinning:** `--store-cpus 0,1 --worker-cpus 2,3`, `BENCH_HTTP2_MAX_STREAMS=1024`, `--suite-depths 64 --repeats 1`, stock durable PostgreSQL (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`).
- **Fail-closed verification:** All 36 cells passed `qualify.check_suite_summary` with `barrier_verified=true` and `census_verified=true`.
- **Scale invariant check (`B1` at 2,048 timers):** Embedded `bifrost-wf-sleep-timers` at depth `2,048` on PostgreSQL 16 completed all 2,048 staggered sleeps (`53.5 runs/s`, `5,202.6 B/run` WAL, `9.89 ms/run` DB time, `wake_lag_p99 = 16,678.9 ms`) while holding at most `128` active `workflow_slot` rows (zero slot leaks while sleeping).
- **Invariant `U-1`:** `BifrostWorkflowBench` stays strictly free of Wolverine and Marten dependencies; the opt-in Wolverine PostgreSQL outbox + durable inbox arm runs in its own isolated project (`BifrostWolverineBench`).

## Bucket 1: Embedded In-Process (`embedded-in-process`)

| Suite | Arm | PG 16 runs/s | PG 16 WAL B/run | PG 16 p99 ms | PG 19 runs/s | PG 19 WAL B/run | PG 19 p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| B1 | `bifrost-wf-sleep-timers` | 96.9 | 5,631.3 | 467.0 | 89.0 | 7,060.6 | 450.7 |
| B1 | `dbos-wf-sleep-timers` | 42.7 | 3,556.9 | 294.9 | 68.8 | 4,837.6 | 347.4 |
| B2 | `bifrost-wf-signal-late` | 63.9 | 7,959.8 | 443.8 | 68.0 | 10,651.6 | 463.2 |
| B2 | `dbos-wf-signal-late` | 43.3 | 4,897.3 | 1,101.2 | 39.1 | 6,835.9 | 337.5 |
| B2 | `bifrost-wf-signal-early` | 68.0 | 8,813.4 | 252.7 | 62.6 | 11,183.3 | 242.7 |
| B2 | `dbos-wf-signal-early` | 40.6 | 4,922.2 | 1,095.1 | 18.7 | 6,674.5 | 1,782.0 |
| B2 | `bifrost-wf-approval` | 70.0 | 7,807.9 | 343.2 | 68.2 | 9,408.8 | 440.9 |
| B3 | `bifrost-wf-tx-admit-emit` | 42.1 | 9,497.4 | — | 40.4 | 11,730.0 | — |
| B3 | `bifrost-wolverine-tx-admit-emit` | 10.3 | 13,840.1 | — | 9.8 | 16,802.4 | — |
| B3 | `dbos-wf-tx-admit-emit` | 42.2 | 3,217.3 | — | 30.7 | 4,635.8 | — |

## Bucket 2: HTTP/2 Server (`http2-server`)

| Suite | Arm | PG 16 runs/s | PG 16 WAL B/run | PG 16 p99 ms | PG 19 runs/s | PG 19 WAL B/run | PG 19 p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| B1 | `bifrost-server-wf-sleep-timers` | 99.1 | 5,992.5 | 409.5 | 90.2 | 7,792.6 | 434.6 |
| B1 | `restate-go-wf-sleep-timers` | 148.6 | 3,227.0 | — | 171.5 | 3,226.1 | — |
| B2 | `bifrost-server-wf-signal-late` | 55.6 | 8,772.6 | 581.9 | 52.6 | 11,143.1 | 678.1 |
| B2 | `bifrost-server-wf-signal-early` | 42.1 | 9,104.4 | 1,108.5 | 40.0 | 11,265.6 | 1,266.7 |
| B2 | `restate-go-wf-signal-late` | 207.5 | 3,452.8 | — | 215.9 | 3,454.8 | — |
| B3 | `bifrost-server-wf-tx-admit-emit` | 39.2 | 10,231.4 | — | 72.4 | 15,803.1 | — |

## Bucket 3: Event-Driven Broker (`event-driven-broker`)

| Suite | Arm | PG 16 runs/s | PG 19 runs/s | Notes |
| --- | --- | ---: | ---: | --- |
| B1 | `inngest-wf-sleep-timers` | 11.5 | 5.7 | Inngest rounds sub-second `step.sleep` up to 1 s resolution. |
| B2 | `inngest-wf-signal-late` | 11.3 | 11.0 | `step.waitForEvent` matched by `data.key`. |

## Key Takeaways

1. **Slot release under durable timers (`B1`):** Both embedded `WorkflowKernel` and `Bifrost.Server` release active `workflow_slot` rows while sleeping (`0` held slots in the probe, `<= 128` at 2,048 parked runs) and outpace DBOS Go (`96.9` vs. `42.7 runs/s` on PG 16; `89.0` vs. `68.8 runs/s` on PG 19).
2. **Early-buffered signals (`B2`):** Embedded Bifrost handles early-buffered signals at `68.0` / `62.6 runs/s` (p99 `253` / `243 ms`) with zero orphaned mailbox rows, compared to DBOS Go's `40.6` / `18.7 runs/s` (p99 `1,095` / `1,782 ms`).
3. **Pure-SQL vs. Wolverine outbox (`B3`):** Atomic caller-owned `NpgsqlTransaction` admission plus `End.Emit` runs at `42.1` / `40.4 runs/s` on pure SQL vs. `10.3` / `9.8 runs/s` through the opt-in Wolverine PostgreSQL outbox + durable inbox adapter (both verified with a rollback negative control leaving `0` domain rows and `0` workflow rows).
