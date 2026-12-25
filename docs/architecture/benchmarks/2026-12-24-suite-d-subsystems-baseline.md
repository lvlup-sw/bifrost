# Suite D: Agents, Memoization, `pgvector` Ontology, Guardrails, and Multi-Cell Revision 14 (PG 16 & PG 19 Baseline)

This report records the live verification baseline for Suite D (`D1` agent streaming & `PostgresAttemptStepMemoizer`, `D2` disposable `pgvector` HNSW filtered hybrid retrieval + 2-hop depth-tiered SQL traversal + guardrails/bandits/ledgers, and `D3` Revision 14 two-cell portable workflows) from Epic #657.

- **Data source:** [`2026-12-24-suite-d-subsystems-baseline.csv`](2026-12-24-suite-d-subsystems-baseline.csv) (28 validated cells: 14 arms on PostgreSQL 16 and 14 arms on PostgreSQL 19).
- **Hardware pinning:** `--store-cpus 0,1 --worker-cpus 2,3`, `BENCH_HTTP2_MAX_STREAMS=1024`, `--suite-depths 32 --repeats 1`, stock durable PostgreSQL with `pgvector` (`pgvector/pgvector:pg16` and `pgvector/pgvector:pg19`, `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`).
- **Fail-closed verification:** All 28 cells passed `qualify.check_suite_summary` with `barrier_verified=true` and `census_verified=true`.
- **Invariants `U-1` & `U-20`:** `BifrostSubsystemsBench` has zero Marten or Wolverine dependencies (`U-1`); `D1` and `D2` report in `embedded-in-process`, while two-cell `D3` arms report strictly in `multi-cell-distributed` (`U-20`).

## D1: Agent Streaming & Metered `RunAsync` Step Memoization (`embedded-in-process`, #360 P6)

| Arm | Config | PG 16 ops/s | PG 16 WAL B/unit | PG 16 p99 ms | PG 19 ops/s | PG 19 WAL B/unit | PG 19 p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bifrost-d1-agent-streaming-agents-memo` | 128 streams × 32 chunks (`~17 KiB/stream`) | 13,303.4 | — | 4.43 | 14,206.3 | — | 4.03 |
| `bifrost-d1-step-memo-write-agents-memo` | 1 tool turn (cold commit) | 303.7 | 593.5 | 88.84 | 371.1 | 850.5 | 71.20 |
| `bifrost-d1-step-memo-replay-agents-memo` | 1 tool turn (crash-replay hit) | 2,815.8 | 0.0 | 5.62 | 2,905.1 | 0.0 | 8.00 |
| `bifrost-d1-step-memo-write-agents-memo` | 5 tool turns (cold commit) | 232.5 | 3,088.2 | 112.38 | 244.3 | 3,344.8 | 98.94 |
| `bifrost-d1-step-memo-replay-agents-memo` | 5 tool turns (crash-replay hit) | 2,091.9 | 0.0 | 10.13 | 1,753.7 | 0.0 | 13.98 |
| `bifrost-d1-step-memo-write-agents-memo` | 20 tool turns (cold commit) | 85.9 | 12,501.8 | 250.17 | 98.1 | 12,912.0 | 228.42 |
| `bifrost-d1-step-memo-replay-agents-memo` | 20 tool turns (crash-replay hit) | 502.3 | 0.0 | 38.88 | 551.7 | 0.0 | 33.16 |

## D2: Disposable `pgvector` Ontology Retrieval & Guardrails/Ledgers (`embedded-in-process`, #360 P4–P5)

| Arm | Scale / Shape | PG 16 ops/s | PG 16 p95 ms | PG 19 ops/s | PG 19 p95 ms | Notes |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `bifrost-d2-ontology-hybrid-ontology-guardrails` | 512 docs, HNSW + RRF + 2-hop SQL | 326.8 | 4.66 | 282.1 | 4.90 | `recall@5 = 1.000`, `4.00 stmts/op` (zero `N+1`). |
| `bifrost-d2-guardrails-ledgers-ontology-guardrails` | 100 candidates & entries | 6,269.3 | 0.17 | 5,813.2 | 0.25 | `ContextualAgentSelector` + `TaskLedger` + `ProgressLedger`. |
| `bifrost-d2-guardrails-ledgers-ontology-guardrails` | 1,000 candidates & entries | 1,079.7 | 0.98 | 989.0 | 1.10 | Linear candidate scan; `O(1)` tail-chunked ledger append. |
| `bifrost-d2-guardrails-ledgers-ontology-guardrails` | 10,000 candidates & entries | 101.6 | 11.32 | 100.2 | 12.57 | Preserves SHA-256 content-hash integrity at 10k entries. |

## D3: Multi-Cell Portable Workflows (`multi-cell-distributed`, #649 / #652)

| Arm | PG 16 runs/s | PG 16 WAL B/run | PG 16 p99 / Cutover ms | PG 19 runs/s | PG 19 WAL B/run | PG 19 p99 / Cutover ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bifrost-multicell-forward-reply-multicell-r14` | 20.5 | 12,099.5 | `p99 = 981.7 ms` | 16.6 | 13,847.8 | `p99 = 1,230.5 ms` |
| `bifrost-multicell-escrow-borrow-multicell-r14` | 275.6 | 2,834.2 | `p99 = 110.5 ms` | 191.2 | 4,373.8 | `p99 = 163.5 ms` |
| `bifrost-multicell-bucket-cutover-multicell-r14` | 92.5 | 2,891.2 | `cutover = 91.0 ms` | 94.4 | 3,928.2 | `cutover = 95.1 ms` |

## Key Takeaways

1. **Sub-step memoization replay speedup (`D1`):** Replaying memoized tool turns from `bifrost_effects.attempt_step_memo` runs `5.8×–9.3×` faster than cold commits (`2,815.8` vs. `303.7 runs/s` at 1 turn; `502.3` vs. `85.9 runs/s` at 20 turns on PG 16) with `0.0 B` incremental WAL. Concurrent `AgentStepBase` streaming sustains `13,303–14,206 streams/s` (`2.20–2.35 μs/chunk`, `~17 KiB/stream`).
2. **Filtered `pgvector` HNSW + depth-tiered traversal (`D2`):** Combined HNSW filtered iterative-scan hybrid RRF retrieval and 2-hop depth-tiered SQL traversal sustains `282–327 ops/s` at `4.66–4.90 ms` `p95`, achieving `1.000 recall@5` in `4.00` SQL statements per combined operation (zero `N+1` queries).
3. **Two-cell Revision 14 portability (`D3`):** Cross-cell workflow forwarding with deduplicated reply wakeup settles cleanly with zero orphaned signals; peer escrow borrowing offloads `24/32` burst runs to Cell B under Cell A saturation (`275.6 runs/s` on PG 16); live bucket-ownership cutover fences stale generation-1 writers (`IntentStatus.Superseded`) with a `91.0–95.1 ms` cutover pause and zero lost runs.
