# Durable Dispatch Comparison: Bifrost (PostgreSQL 16) vs. Restate, DBOS, Warp, TickerQ, and Hangfire

Every number in the first three sections comes from one session on 2026-12-08: five interleaved rounds of every cell, each engine block on a fresh PostgreSQL container, the engine order shuffled per round. A table cell is the median of five drains, with the slowest and fastest drain in brackets. ‡ marks a cell whose five drains split into two clusters.

**Host.** Intel Xeon @ 2.10 GHz, 4 vCPUs (KVM), 16 GiB, Linux 6.18, Docker 29.9, .NET 10.0.404, Go 1.26.0. The store (PostgreSQL 16 or `restate-server`) is pinned to CPUs 0–1 with 4 GiB; every worker, driver and SDK endpoint is pinned to CPUs 2–3 with `DOTNET_PROCESSOR_COUNT=2` / `GOMAXPROCS=2`. The full host record, with each round's engine order and seed, is [postgres-dispatch-2026-12-08-host.json](postgres-dispatch-2026-12-08-host.json).

**Contract.** Each engine is warm, in the same process, and has drained a 200-job warm-up. For TickerQ, Hangfire, DBOS and the Bifrost `hosted` arm, the backlog is written in a state the engine cannot run and made eligible by one committed transaction, and the clock starts just before that commit. The other Bifrost arms preload the backlog and start the clock at `DrainAsync()`, and Restate starts it when the hold rule is released. Every clock stops when the last completion is durable. PostgreSQL runs with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, and a `CHECKPOINT` before every cell. Restate runs the replicated loglet with log-server WAL fsync on, checked against `--dump-config`. The per-engine gates and arm settings are in the [suite README](../../../verification/benchmarks/postgres-dispatch/README.md).

These numbers are not comparable with the earlier sessions further down this page, which ran on an Intel Core i9-13900K with unpinned workers, one run per cell for most engines, and different clock starts per engine.

## Persisted completions per second (2026-12-08)

`jobs / drain_seconds`. Keyed arms (`Bifrost KeyedRelaxed`, `restate-keyed-rules`, `dbos-keyed-*`) spread the backlog over eight keys with per-key caps; every other arm runs without key limits.

| Engine | Arm | In flight | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) |
|---|---|---|---:|---:|---:|
| **Bifrost `Relaxed`** | `hosted` | 128 | 2,246 (1,988–2,550) | 7,711 (3,961–9,196) ‡ | 8,221 (4,116–8,775) ‡ |
| **Bifrost `Relaxed`** | `default` | 128 | 2,319 (2,071–2,723) | 7,372 (6,964–9,026) | 7,763 (7,244–8,867) |
| **Bifrost `Relaxed`** | `cold` | 128 | 870 (750–958) | 6,294 (5,432–6,728) | 7,696 (6,799–8,557) |
| **Bifrost `Relaxed`** | `window32` | 32 | 2,302 (1,928–2,462) | 6,288 (5,703–6,579) | 5,742 (5,350–6,107) |
| Warp | `warp-dispatcher-prefetch-default` | 20 workers (default) | 324 (277–343) | 4,090 (3,287–4,145) | 5,506 (5,347–5,968) |
| Warp | `warp-dispatcher-prefetch-w10` | 10 workers + prefetch | 320 (301–338) | 3,928 (3,251–4,039) | 5,492 (5,090–5,947) |
| **Bifrost `Fifo`** | `default` | 128 | 2,645 (2,520–2,819) | 4,415 (3,884–5,643) | 4,806 (4,457–5,108) |
| **Bifrost `KeyedRelaxed`** | `default` | 128 | 1,871 (1,616–2,199) | 6,056 (5,438–7,510) | 4,732 (4,442–5,010) |
| **Bifrost `Fifo`** | `cold` | 128 | 1,262 (1,060–1,382) | 4,781 (4,498–4,992) | 4,695 (4,420–5,072) |
| **Bifrost `Fifo`** | `hosted` | 128 | 2,530 (755–2,949) ‡ | 4,776 (4,075–5,342) | 4,620 (4,278–5,057) |
| **Bifrost `KeyedRelaxed`** | `cold` | 128 | 648 (565–717) | 5,368 (4,561–5,774) | 4,473 (4,410–5,084) |
| Restate | `restate-default` | unbounded | 1,725 (1,098–2,051) ‡ | 4,788 (4,758–5,622) | 3,778 (3,713–4,370) |
| Warp | `warp-dispatcher-w10` | 10 | 335 (274–352) | 2,506 (2,466–2,880) | 3,740 (3,342–3,907) |
| Warp | `warp-dispatcher-default` | 20 workers (default) | 331 (300–365) | 2,514 (2,449–2,911) | 3,730 (3,548–3,892) |
| Restate | `restate-default-p4` | unbounded | 1,620 (1,194–1,739) | 5,007 (3,538–5,813) ‡ | 3,380 (2,445–3,897) ‡ |
| Restate | `restate-go-default-p4` | unbounded | 1,376 (1,042–2,126) ‡ | 2,802 (2,467–3,194) | 3,335 (2,994–3,958) |
| **Bifrost `Fifo`** | `window32` | 32 | 2,896 (2,336–3,107) | 3,125 (2,688–3,283) | 3,208 (3,154–3,382) |
| Restate | `restate-go-default` | unbounded | 1,492 (1,190–2,207) ‡ | 2,786 (2,609–3,154) | 3,200 (2,932–3,704) |
| Warp | `warp-dispatcher-prefetch-w4` | 4 workers + prefetch | 326 (312–348) | 2,498 (2,213–2,536) | 3,100 (3,044–3,324) |
| **Bifrost `KeyedRelaxed`** | `hosted` | 128 | 1,957 (1,468–2,098) | 5,888 (3,786–7,043) ‡ | 2,959 (2,261–4,885) ‡ |
| **Bifrost `KeyedRelaxed`** | `window32` | 32 | 1,557 (1,379–2,000) | 4,379 (4,028–4,806) | 2,929 (2,844–3,215) |
| DBOS | `dbos-default` | unbounded | 70 (60–565) ‡ | 1,411 (1,258–1,442) | 2,545 (2,421–2,970) |
| Restate | `restate-keyed-rules` | 128 | 1,542 (1,145–2,207) ‡ | 4,578 (3,165–4,697) | 2,263 (1,782–2,393) |
| Restate | `restate-w128` | 128 | 1,671 (1,285–1,877) | 4,491 (3,970–5,090) | 2,172 (1,713–2,225) |
| TickerQ | `tickerq-live` | processor count | 625 (587–652) | 1,489 (1,198–2,008) ‡ | 1,820 (1,788–1,972) |
| Warp | `warp-dispatcher-w4` | 4 | 346 (330–352) | 1,414 (1,315–1,430) | 1,798 (1,666–1,863) |
| DBOS | `dbos-keyed-local` | 128 | 604 (520–737) | 1,531 (1,320–1,556) | 1,708 (1,643–1,781) |
| DBOS | `dbos-local-w32` | 32 | 739 (632–1,063) ‡ | 1,574 (1,508–1,681) | 1,692 (1,574–1,744) |
| DBOS | `dbos-keyed-poll10` | 128 | 548 (521–591) | 1,444 (1,361–1,564) | 1,641 (1,400–1,799) |
| **Bifrost `Relaxed`** | `strict4` | 4 | 878 (586–1,046) ‡ | 1,438 (1,176–1,575) | 1,337 (1,114–1,475) |
| Restate | `restate-w32` | 32 | 1,675 (1,546–1,808) | 3,485 (2,904–4,183) | 776 (574–839) |
| TickerQ | `tickerq-w128` | 128 | 43 (42–47) | 309 (266–362) | 524 (492–570) |
| TickerQ | `tickerq-w32` | 32 | 42 (42–43) | 324 (277–378) | 522 (506–547) |
| TickerQ | `tickerq-default` | processor count | 43 (42–47) | 307 (284–404) | 518 (510–528) |
| TickerQ | `tickerq-strict4` | 4 | 41 (40–42) | 336 (325–377) | 511 (503–523) |
| Restate | `restate-strict4` | 4 | 760 (728–976) | 1,058 (1,025–1,185) | 460 (450–462) |
| **Bifrost `Fifo`** | `strict4` | 4 | 749 (695–924) | 447 (373–534) | 397 (366–420) |
| **Bifrost `KeyedRelaxed`** | `strict4` | 4 | 765 (599–826) | 807 (692–925) | 318 (298–335) |
| DBOS | `dbos-local-w4` | 4 | 254 (248–257) | 256 (250–262) | 253 (250–258) |
| Hangfire | `hangfire-w32` | 32 | 267 (159–272) ‡ | 284 (199–304) ‡ | 223 (177–228) |
| Hangfire | `hangfire-default` | min(5 x processors, 20) | 195 (188–242) | 238 (225–244) | 201 (176–222) |
| Hangfire | `hangfire-w128` | 128 | 133 (122–165) | 235 (229–261) | 174 (161–318) ‡ |
| Hangfire | `hangfire-strict4` | 4 | 164 (157–188) | 185 (181–195) | 154 (145–155) |

At 20,000 jobs, **Bifrost `Relaxed` (`7,763/s`) drains 2.05× Restate `default` (`3,778/s`)**, 1.41× Warp with prefetch (`5,506/s`), 3.05× DBOS `default` (`2,545/s`), 4.26× TickerQ `live` (`1,820/s`) and 34.8× Hangfire's best arm (`w32`, `223/s`). With eight keys capped, **Bifrost `KeyedRelaxed` (`4,732/s`) drains 2.09× Restate `keyed-rules` (`2,263/s`)** and 2.88× DBOS `keyed-poll10` (`1,641/s`), the two other engines that enforce key caps in the durable store. (DBOS `keyed-local`, `1,708/s`, caps each worker process rather than the queue.) Warp with prefetch, which has no key limits, drains 1.16× faster than capped Bifrost.

What the vendor-tuned arms show:

- **Restate `-p4`** (4 partitions instead of 24, sized to the 2-CPU store) is *slower* at 20,000 jobs (`3,380/s` against `3,778/s`), so the default arm is the one to compare against.
- **Restate's official Go SDK** (`restate-go-default`, `3,200/s`) is slower than the community .NET SDK (`3,778/s`) on this host. The SDK is not what limits Restate here.
- **TickerQ `live`** enqueues through `AddBatchAsync` inside the clock and drains at `1,820/s`. The preloaded arms sit near `520/s` whatever `MaxConcurrency` is, because TickerQ's scheduler sleeps `MinPollingInterval` (1 s by default) between batches.
- **Hangfire** does not scale with `WorkerCount`: `w128` (`174/s`) is slower than `w32` (`223/s`) and spends `332 ms` of PostgreSQL time per job on lock waits.

## Per-job cost at 20,000 jobs (2026-12-08)

`WAL syncs / job` is `pg_stat_wal.wal_sync` for the PostgreSQL engines and `restate_rocksdb_wal_synced_total` for Restate, so it compares durable flushes on both stacks. For Restate, `WAL bytes / job` is RocksDB WAL bytes and `Server ms / job` is `restate-server` CPU time; `Commits / job` and `Statements / job` do not apply.

| Engine | Arm | Drain (/s) | WAL syncs / job | Commits / job | Statements / job | WAL bytes / job | Server ms / job |
|---|---|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `hosted` | 8,221 | 0.0529 | 0.0611 | 0.043 | 2,235 | 0.233 |
| **Bifrost `Relaxed`** | `default` | 7,763 | 0.0321 | 0.0319 | 0.032 | 2,644 | 0.218 |
| **Bifrost `Relaxed`** | `cold` | 7,696 | 0.0328 | 0.0333 | 0.032 | 2,641 | 0.209 |
| **Bifrost `Relaxed`** | `window32` | 5,742 | 0.0634 | 0.0631 | 0.063 | 2,656 | 0.270 |
| Warp | `warp-dispatcher-prefetch-default` | 5,506 | 0.0724 | 0.0709 | 0.125 | 2,001 | 0.068 |
| Warp | `warp-dispatcher-prefetch-w10` | 5,492 | 0.0722 | 0.0709 | 0.125 | 2,012 | 0.068 |
| **Bifrost `Fifo`** | `default` | 4,806 | 0.0167 | 0.0159 | 0.016 | 2,663 | 0.185 |
| **Bifrost `KeyedRelaxed`** | `default` | 4,732 | 0.0326 | 0.0320 | 0.032 | 2,778 | 0.377 |
| **Bifrost `Fifo`** | `cold` | 4,695 | 0.0169 | 0.0165 | 0.016 | 2,665 | 0.189 |
| **Bifrost `Fifo`** | `hosted` | 4,620 | 0.0228 | 0.0305 | 0.016 | 2,260 | 0.257 |
| **Bifrost `KeyedRelaxed`** | `cold` | 4,473 | 0.0332 | 0.0333 | 0.032 | 2,777 | 0.398 |
| Restate | `restate-default` | 3,778 | 0.0733 | — | 3.108 | 803 | 0.359 |
| Warp | `warp-dispatcher-w10` | 3,740 | 0.1269 | 0.1268 | 0.233 | 1,999 | 0.080 |
| Warp | `warp-dispatcher-default` | 3,730 | 0.1268 | 0.1262 | 0.233 | 1,991 | 0.079 |
| Restate | `restate-default-p4` | 3,380 | 0.0747 | — | 3.110 | 804 | 0.353 |
| Restate | `restate-go-default-p4` | 3,335 | 0.0584 | — | 3.049 | 781 | 0.465 |
| **Bifrost `Fifo`** | `window32` | 3,208 | 0.0326 | 0.0316 | 0.032 | 2,624 | 0.260 |
| Restate | `restate-go-default` | 3,200 | 0.0544 | — | 3.051 | 781 | 0.468 |
| Warp | `warp-dispatcher-prefetch-w4` | 3,100 | 0.1528 | 0.1525 | 0.284 | 1,999 | 0.083 |
| **Bifrost `KeyedRelaxed`** | `hosted` | 2,959 | 0.0512 | 0.0585 | 0.040 | 2,385 | 0.500 |
| **Bifrost `KeyedRelaxed`** | `window32` | 2,929 | 0.0645 | 0.0641 | 0.063 | 2,804 | 0.593 |
| DBOS | `dbos-default` | 2,545 | 0.0934 | 1.0360 | 4.002 | 1,673 | 17.205 |
| Restate | `restate-keyed-rules` | 2,263 | 0.1209 | — | 3.179 | 826 | 0.469 |
| Restate | `restate-w128` | 2,172 | 0.1326 | — | 3.193 | 811 | 0.532 |
| TickerQ | `tickerq-live` | 1,820 | 0.2295 | 1.9123 | 3.014 | 1,432 | 2.960 |
| Warp | `warp-dispatcher-w4` | 1,798 | 0.3007 | 0.3013 | 0.582 | 2,002 | 0.112 |
| DBOS | `dbos-keyed-local` | 1,708 | 0.2195 | 1.1317 | 4.233 | 1,716 | 3.997 |
| DBOS | `dbos-local-w32` | 1,692 | 0.2947 | 1.1095 | 4.215 | 1,546 | 0.913 |
| DBOS | `dbos-keyed-poll10` | 1,641 | 0.1820 | 1.1038 | 4.374 | 1,726 | 5.020 |
| **Bifrost `Relaxed`** | `strict4` | 1,337 | 0.5715 | 0.5795 | 0.568 | 2,764 | 0.966 |
| Restate | `restate-w32` | 776 | 0.2412 | — | 3.314 | 823 | 0.817 |
| TickerQ | `tickerq-w128` | 524 | 1.1457 | 3.8964 | 4.227 | 1,460 | 1.213 |
| TickerQ | `tickerq-w32` | 522 | 1.1281 | 3.9485 | 4.197 | 1,451 | 1.711 |
| TickerQ | `tickerq-default` | 518 | 1.1381 | 4.0598 | 4.204 | 1,456 | 2.245 |
| TickerQ | `tickerq-strict4` | 511 | 1.0998 | 3.8115 | 4.124 | 1,445 | 1.949 |
| Restate | `restate-strict4` | 460 | 0.6529 | — | 3.713 | 865 | 1.389 |
| **Bifrost `Fifo`** | `strict4` | 397 | 0.3909 | 0.3967 | 0.385 | 2,580 | 1.918 |
| **Bifrost `KeyedRelaxed`** | `strict4` | 318 | 0.3101 | 0.3128 | 0.301 | 2,975 | 2.654 |
| DBOS | `dbos-local-w4` | 253 | 0.9217 | 1.5319 | 5.533 | 1,588 | 0.376 |
| Hangfire | `hangfire-w32` | 223 | 1.8891 | 20.8678 | 40.047 | 4,735 | 47.065 |
| Hangfire | `hangfire-default` | 201 | 4.9116 | 20.8545 | 40.016 | 4,712 | 15.746 |
| Hangfire | `hangfire-w128` | 174 | 0.6917 | 21.2615 | 40.597 | 4,850 | 332.007 |
| Hangfire | `hangfire-strict4` | 154 | 7.3385 | 20.9110 | 40.012 | 4,668 | 7.691 |


Bifrost `Relaxed` syncs the WAL `0.032` times per job, 2.3× fewer than Restate (`0.073`) and Warp (`0.072`), and 59× fewer than Hangfire `w32` (`1.89`). It writes more WAL per job than any engine except Hangfire: `2,644` bytes against Restate's `803` and Warp's `2,001`. It also spends 3.2× Warp's PostgreSQL time per job (`0.218 ms` against `0.068 ms`). Bifrost wins on fewer, larger commits; the per-row write and server cost is where it has headroom (see [Where Bifrost has headroom](#where-bifrost-has-headroom-2026-12-08)).

## Where Bifrost has headroom (2026-12-08)

Ranked by the size of the gap to the best competitor in the same cell, or to Bifrost's own best arm where Bifrost already leads.

| # | Dimension | Cell | Bifrost | Best competitor | Gap | Suspected bottleneck |
|---:|---|---|---:|---:|---:|---|
| 1 | Strict in-flight limit, ordered | `strict4`, 20k | `Fifo` 397/s, `KeyedRelaxed` 318/s | TickerQ `strict4` 511/s; Restate `strict4` 460/s | −22% / −38% | With 4 in flight and no prefetch every job pays its own grant and completion round trip: `0.39` WAL syncs and `1.9 ms` (`Fifo`) / `2.7 ms` (`KeyedRelaxed`) of server time per job. The ordered head and key-turn locks serialise what little batching remains. |
| 2 | Continuous loop stability | `hosted`, 20k and 2,048 | `Relaxed` 4,116–8,775/s ‡, `KeyedRelaxed` 2,261–4,885/s ‡ | — (own `default`: 7,244–8,867/s) | up to −50% in slow runs | `RunUntilCompletedAsync` runs bimodal while `DrainAsync` does not. At 64 jobs the hosted loop spends 4.6–5.8 commits per job against 0.27–0.58 for `DrainAsync`, so the idle poll and wake path does work the drain path skips. |
| 3 | Keyed fairness tax | default, 20k | `KeyedRelaxed` 4,732/s | Warp prefetch (no key limits) 5,506/s | −14% (−39% against own `Relaxed`) | `0.377 ms` server time per job against `0.218` for `Relaxed`: key-turn advisory locks, and, in this session, the key-turn lock-order deadlock that [migration 25](#allocator-migration-25-ordered-key-turn-locks-2026-12-08) has since removed; re-measure before starting on this item. |
| 4 | Ordered throughput | default, 20k | `Fifo` 4,806/s | Warp prefetch 5,506/s | −13% | A single ordered head per pool; `Fifo` cannot use the striped relaxed shards. |
| 5 | Server CPU per job | default, 20k | `Relaxed` 0.218 ms | Warp prefetch 0.068 ms | 3.2× | The PL/pgSQL handoff functions (`handoff_relaxed_shard_batch` and the foreign-key and trigger work they fire) per job. |
| 6 | Write volume | default, 20k | `Relaxed` 2,644 B/job | Restate 803 B/job; Warp 2,001 B/job | 3.3× / 1.3× | `intent`, `outcome` and `attempt_event` rows and their indexes per job, plus B-tree full-page images after each checkpoint. |
| 7 | Start-up | `cold` vs `default`, 64 | `Relaxed` 870/s cold vs 2,319/s warm; first handler 48–61 ms cold vs 9–13 ms warm | Restate `default` 1,725/s (warm) | −50% cold | Opening connections, setting up shards and preparing statements inside the clock. |
| 8 | Shallow backlog | default, 64 | `Fifo` 2,645/s, `Relaxed` 2,319/s | Restate `default` 1,725/s | Bifrost leads | No gap; listed because 64-job cells are dominated by fixed per-drain cost and are the noisiest cells in the suite. |
| 9 | Per-job latency (p50/p99) | not measured | — | — | — | The suite times whole drains. It records time to first handler but no per-job latency distribution; a latency arm is needed before this dimension can be ranked. |
| 10 | Durable workflow path | not measured | — | — | — | Every arm runs an empty job. Restate and DBOS are workflow engines, and no cell runs a multi-step Bifrost workflow (the generated Wolverine saga) against a multi-step Restate or DBOS workflow. |

## Earlier sessions (Intel Core i9-13900K, before the fairness audit)

The sections below are kept for the allocator history they record. They ran with unpinned workers, a different clock start per engine (Bifrost from a preloaded drain, TickerQ and Hangfire through their overdue-job fallbacks, Restate after deployment registration), and one run per cell for most engines, so their cross-engine ratios are superseded by the 2026-12-08 session above. Their raw data: [Bifrost](postgres-dispatch-bifrost.csv) · [Restate, Warp, TickerQ, Hangfire](postgres-dispatch-external.csv) · [DBOS and reruns](postgres-dispatch-dbos.csv) · [2026-12-07 runs](postgres-dispatch-2026-12-07-runs.csv).

### DBOS Transact vs. Bifrost: same-session runs (2026-12-07)

The tables above mix runs from two sessions. For a direct comparison, Bifrost `default` and DBOS ran back to back in the same fresh container, four times on the same host (`full1` suite plus `rep1`–`rep3`). DBOS also ran once alone in a fresh container (`dbos-only`). Medians and ranges:

| Engine / Arm | Runs | 2,048 jobs (/s), median (min–max) | 20,000 jobs (/s), median (min–max) | Commits / Job | SQL Stmts / Job | WAL KB / Job | Server ms / Job |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** (`default`) | 4 | 11,687.7 (7,696.6–13,664.6) | 8,379.2 (3,277.0–14,339.2) | 0.0166 | 4.24 | 5.65 | 0.853 |
| **Bifrost `KeyedRelaxed`** (8 keys, 128/32) | 4 | 9,626.9 (8,166.1–11,908.9) | 9,333.9 (3,555.6–12,268.5) | 0.0166 | 4.22 | 5.86 | 0.343 |
| **Bifrost `Exact`** (`default`) | 4 | 8,371.6 (7,622.5–9,442.9) | 9,051.4 (8,035.9–9,975.3) | 0.0083 | 4.16 | 7.94 | 0.267 |
| **Bifrost `Fifo`** (`default`) | 4 | 7,167.9 (6,092.5–9,098.2) | 8,527.9 (7,371.1–9,474.1) | 0.0083 | 4.16 | 8.36 | 0.285 |
| **Bifrost `KeyedExact`** (8 keys, 128/32) | 4 | 7,528.4 (6,256.9–8,932.3) | 7,613.7 (6,409.7–8,564.3) | 0.0082 | 5.18 | 8.22 | 0.340 |
| **Bifrost `Keyed`** (8 keys, 128/32) | 4 | 7,446.7 (5,781.7–8,716.0) | 7,259.4 (6,553.4–7,915.8) | 0.0082 | 5.18 | 8.18 | 0.344 |
| **DBOS `keyed-local`** (8 keys, 128/32 per process, 10 ms poll) | 5 | 4,000.5 (2,491.7–4,141.5) | 4,912.7 (2,600.3–5,265.3) | 1.0693 | 4.19 | 1.67 | 0.193 |
| **DBOS `keyed-poll10`** (8 keys, 128/32 global, 10 ms poll) | 5 | 4,468.2 (1,045.6–4,501.8) | 4,734.6 (2,473.2–4,985.9) | 1.0654 | 4.36 | 1.66 | 0.191 |
| **DBOS `default`** (no queue options) | 5 | 3,883.5 (2,319.6–7,912.7) | 2,594.6 (2,409.1–6,392.0) | 1.0369 | 4.00 | 1.56 | 0.431 |
| **DBOS `keyed`** (8 keys, 128/32 global, 1 s poll) | 5 | 119.5 (116.4–124.2) | 120.0 (118.6–123.3) | 1.1940 | 4.42 | 1.62 | 0.245 |

Cost columns are 20,000-job medians.

**Where DBOS beats Bifrost:**

- **WAL per job, every arm, every depth.** DBOS writes `1.56–1.67 KB/job` at 20,000 jobs. Bifrost writes `5.65 KB` (`Relaxed`) to `8.36 KB` (`Fifo`).
- **SQL statements per job.** DBOS `default` (`4.00`) issues fewer statements per job than every Bifrost policy (`4.16–5.18`). DBOS keyed arms (`4.19–4.42`) issue fewer than Bifrost `Keyed` / `KeyedExact` (`5.18`).
- **PostgreSQL server time per job at 20,000 jobs.** DBOS `keyed-poll10` (`0.191 ms`), `keyed-local` (`0.193 ms`), and `keyed` (`0.245 ms`) use less `pg_stat_statements` execution + planning time per job than any Bifrost policy's median (`0.267–0.853 ms`). At 2,048 jobs, DBOS `default` (`0.185 ms`) is also lower than every Bifrost policy (`0.270–0.335 ms`).
- **Individual throughput cells.** In every run except `rep1` and `rep2`, a DBOS arm drained faster than a Bifrost policy in the same container. In `full1`, DBOS `keyed-local` (`5,265/s`) and `keyed-poll10` (`4,751/s`) beat Bifrost `KeyedRelaxed` (`3,556/s`) at 20,000 jobs; in `rep3`, DBOS `default` (`6,377/s`), `keyed-poll10` (`4,986/s`), and `keyed-local` (`4,864/s`) beat Bifrost `Relaxed` (`3,898/s`). In `full2`, DBOS `keyed-local` (`4,444/s`) and `keyed-poll10` (`4,190/s`) beat Bifrost `Relaxed` (`3,318/s`) at 20,000 jobs, and `keyed-local` (`1,090/s`) beat `Relaxed` (`1,062/s`) at 64. In `full3`, DBOS `default` (`4,503/s`) beat Bifrost `Relaxed` (`3,258/s`) and `KeyedRelaxed` (`3,293/s`) at 20,000 jobs, and `keyed-local` (`925/s`) beat `Keyed` (`884/s`) and `KeyedRelaxed` (`887/s`) at 64. Every 20,000-job Bifrost cell that lost was in its plan-cache slow mode (see below).

**Where Bifrost leads:** median throughput in every pairing at 2,048 and 20,000 jobs, commits per job (`60–145×` fewer), and the 64-job cells (single run: Bifrost `1,590–2,572/s`, DBOS `701–1,127/s`). With matched durable fairness caps at 20,000 jobs, Bifrost `KeyedRelaxed` (`9,333.9/s`) leads DBOS `keyed-poll10` (`4,734.6/s`) by `1.97×`, and Bifrost `Keyed` (`7,259.4/s`) leads by `1.53×`.

#### Run-to-run variance (2026-12-07)

Single cells are noisy on this host, and several arms of both engines are bimodal. Every 2026-12-07 run used the harness at `c137654d`, where Bifrost's clock still starts with a cold connection pool (the current `cold` mode).

Bifrost `Relaxed` at 20,000 jobs measured `14,339`, `3,277`, `12,861`, `3,898`, `3,318`, and `3,258/s` across six runs (`full1`, `rep1`–`rep3`, `full2`, `full3`), so the slow mode came up in four of six. Bifrost `KeyedRelaxed` measured `3,556`, `8,926`, `9,742`, `12,268`, `11,617`, and `3,293/s`, slow in two of six. Slow cells show PostgreSQL server time near `1.5 ms/job`, against `~0.26–0.34 ms/job` in fast cells, with the same statement count and WAL per job.

**Cause: the PostgreSQL plan cache, not the host.** Six back-to-back `Relaxed` drains at 20,000 jobs, each in a fresh database in one fresh container, with only `plan_cache_mode` changed:

| Server setting | Drain (/s), six runs |
|---|---|
| default (`plan_cache_mode = auto`) | 10,921 · 3,205 · 11,143 · 11,540 · 3,335 · 3,379 |
| `plan_cache_mode = force_custom_plan` | 8,404 · 7,914 · 8,843 · 8,466 · 8,150 · 7,352 |

Npgsql auto-prepares the dispatcher's statements (`Max Auto Prepare=64`). With `auto`, PostgreSQL can switch a prepared statement to a generic plan after five executions, and some drains get a plan about 3× slower. Forcing custom plans removes the slow mode but plans every call, so it settles near `8,300/s` instead of the `~11,000–14,000/s` fast mode. The plan that flips is the `attempt_event_outcome` foreign-key check that each completion runs inside `handoff_relaxed_shard_batch`. PostgreSQL caches that plan whether or not the client prepares, and [allocator migration 23](#allocator-migration-23-stable-relaxed-plans-2026-12-07) fixes it. DBOS `default` at 20,000 jobs measured `2,434`, `2,409`, `2,595`, `6,377`, `6,392`, `2,421`, and `4,503/s`. That arm commits once per job, so it is the most exposed to fsync latency. `pg_test_fsync` on the PostgreSQL data volume measured `~0.73 ms` per sync early in the session and `2–5 ms` by its end; `full3` ran during that slowdown. Read the medians, not single cells.

The full six-engine rerun on 2026-12-07 also moved several original-session numbers well beyond noise at 20,000 jobs: Restate `default` `10,706.3/s` (published `6,693.4/s`), Warp `default` 4w `2,372.2/s` (`687.0/s`), Warp `default` 10w `6,151.8/s` (`2,554.7/s`), and TickerQ `strict4` `276.1/s` (`591.9/s`). Restate `keyed-rules` (`2,529.1/s`), Warp `prefetch` 10w (`10,980.4/s`), TickerQ `unpaced64` (`4,864.0/s`), and Hangfire `w32` (`414.4/s`) stayed within 10%. All rerun cells, including `full2` and `full3`, are in the [DBOS and same-session reruns raw CSV](postgres-dispatch-dbos.csv) (`run` column). The original-session tables above have not been re-baselined against these reruns.

### Allocator Migration 22 WAL & throughput impact (20,000 jobs)

Migration 22 (`20261204000022_CompactDispatchWal`) implemented three targeted WAL optimizations while preserving full lease fencing, `attempt_event` provenance, `outcome` receipts, and `GetWorkHistoryAsync` fidelity:

1. **Time-ordered `UUIDv7` `work_id` (`work_uuid_v7` + `Guid.CreateVersion7()`):** Clusters batch inserts onto hot right-edge B-tree leaf pages instead of scattering random `UUIDv4` keys across cold 8 KB pages (`full_page_writes=on`).
2. **Zero-write `fast_claim` `work_history` (`read_work_history` + `materialize_fast_claim_history`):** Eliminates three `jsonb` `work_history` rows + three PK index writes per single-attempt `fast_claim` job on the happy path while synthesizing identical history rows on read and materializing automatically on lease expiry, supervisor transitions, or operator decisions.
3. **Partial unique indexes & `intent` `fillfactor = 70`:** Adds `WHERE decision_id IS NOT NULL`, `WHERE lease_id IS NOT NULL`, and `WHERE outcome_revision IS NOT NULL` to nullable unique indexes and reserves heap page headroom on `intent`.

| Bifrost Policy (`default`, 20k) | Mig 21 WAL KB/Job | Mig 22 WAL KB/Job | WAL Delta | Mig 21 Stmts/Job | Mig 22 Stmts/Job | Mig 21 Drain (/s) | Mig 22 Drain (/s) | Throughput Delta |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`Relaxed`** | 9.65 | **5.68** | **-41.2%** | 7.23 | **4.24** | 14,057.1 | **14,086.5** | +0.2% |
| **`KeyedRelaxed`** | 9.88 | **5.95** | **-39.8%** | 7.22 | **4.21** | 11,398.5 | **13,038.2** | **+14.4%** |
| **`Exact`** | 13.69 | **7.93** | **-42.0%** | 7.15 | **4.15** | 7,678.3 | **9,113.2** | **+18.7%** |
| **`KeyedExact`** | 13.94 | **8.22** | **-41.0%** | 8.17 | **5.17** | 6,167.8 | **8,839.6** | **+43.3%** |
| **`Fifo`** | 14.16 | **8.37** | **-40.9%** | 7.15 | **4.15** | 7,780.2 | **7,736.9** | -0.6% |
| **`Keyed`** | 13.82 | **8.19** | **-40.8%** | 8.17 | **5.17** | 6,706.9 | **7,567.3** | **+12.8%** |


### Allocator Migration 24: stable relaxed plans (2026-12-07)

Before migration 24, a 20,000-job `Relaxed` or `KeyedRelaxed` drain on a fresh database ran in one of two modes: about `0.25 ms` of PostgreSQL server time per job, or about `1.5 ms`. The slow mode came from one cached plan.

**Cause.** Each completion inserts an `attempt_event` row, and the `attempt_event_outcome` foreign key runs `SELECT 1 FROM ONLY outcome x WHERE tenant = $1 AND work_id = $2 AND revision = $3 FOR KEY SHARE` for it. PostgreSQL keeps that check's plan per backend. After the harness's `VACUUM ANALYZE`, the first check in each backend plans again against the current size of `outcome`. At 200 rows (the warm-up drain) the generic plan is a sequential scan (cost `6.50` against `8.29` for `outcome_pkey`), and at 328 rows it is an index scan. Whether the first completing handoff has already pushed `outcome` past about 250 rows decides the mode. The plan then stays fixed while the drain grows `outcome` to 20,200 rows, so each check scans on average about 10,000 rows. In slow drains this check took `4,173 ms` per drain against `28 ms` in fast drains. The key-turn advisory lock waited `3,940 ms` against `214 ms`, because each handoff now held it longer. A production pool can enter the same state when autovacuum analyzes a small `outcome` table and a burst follows before the next analyze.

**Fix.** Migration 24 (`20261204000024_IndexPinnedRelaxedPlans`) sets `enable_seqscan = off` on the four relaxed shard functions (`grant_relaxed_shard_core`, `grant_relaxed_shard_batch`, `complete_relaxed_shard_batch`, `handoff_relaxed_shard_batch`). The setting applies only while one of these functions runs, including the triggers and foreign-key checks it fires. Every statement on this path is a keyed lookup, so its plans stay index plans at every table size. They stay cached and generic: `plan_cache_mode = force_custom_plan` also removed the slow mode, but it re-planned every statement on every call and drained at `7,352–8,843/s`. `PostgresAllocatorTests.RelaxedShardFunctionsNeverPlanSequentialScansOfKeyedTables` makes a sequential scan the cheapest plan on a new backend. It then asserts that the functions read `outcome`, `intent` and `attempt_event` only by index. Without the migration it counts 16 sequential scans of `outcome`, one for each completion.

**Repeated drains** (20,000 jobs, `default` mode, fresh database per drain, same container settings as above):

| Build | Run | Policy | Drains | Slow-mode drains | Range (/s) | Median (/s) |
|---|---|---|---:|---:|---:|---:|
| Migration 22 | sequential, #407 | `Relaxed` | 6 | 3 | 3,205–11,540 | 7,150 |
| Migration 22 | sequential | `Relaxed` | 10 | 4 | 3,487–13,425 | 12,388 |
| Migration 22 | sequential | `KeyedRelaxed` | 12 | 0 | 7,441–13,189 | 12,265 |
| Migration 24 | sequential | `Relaxed` | 12 | 0 | 11,056–13,271 | 12,577 |
| Migration 24 | sequential | `KeyedRelaxed` | 12 | 0 | 6,832–12,423 | 10,605 |
| Migration 22 | interleaved | `Relaxed` | 14 | 0 | 15,836–17,174 | 16,506 |
| Migration 24 | interleaved | `Relaxed` | 14 | 0 | 15,067–16,996 | 16,013 |
| Migration 22 | interleaved | `KeyedRelaxed` | 14 | 1 | 3,209–13,330 | 12,067 |
| Migration 24 | interleaved | `KeyedRelaxed` | 14 | 0 | 7,477–13,281 | 12,461 |

Each sequential row is a separate run at a different time, and host load changed between them, so compare their slow-mode counts, not their throughput. The interleaved rows alternate the two builds drain by drain, so host drift affects both builds equally; use them to compare throughput. The `outcome` check took `27–34 ms` per drain in all 24 traced migration 24 drains, against `4,173–4,207 ms` in the four slow migration 22 drains.

**Cost.** Index scans replace one-page sequential scans of `pool`, `pool_shard`, `generation` and `workflow_key_turn`. This costs `Relaxed` about 3% in the fast mode (interleaved median `16,013` against `16,506/s`). `KeyedRelaxed` shows no loss.

**Remaining variance.** `KeyedRelaxed` drains of about `7,500/s` (four of 26 with migration 24 and four of 26 without it) were a separate defect, a key-turn lock deadlock between handoffs. Migration 23's 25 ms `lock_timeout` on the handoff's steal breaks that cycle; [allocator migration 25](#allocator-migration-25-ordered-key-turn-locks-2026-12-08) makes the cycle impossible on every path.

### Allocator Migration 25: ordered key-turn locks (2026-12-08)

**Cause.** Admission and retirement of a key turn (`workflow_key_turn`) hold the key's transaction-scoped advisory lock until commit. Each statement took its keys' locks in sorted order, but a transaction can retire keys in more than one statement: a relaxed handoff in its own grant and again in its steal, and a direct grant in its own stripes and again in the stripes it steals. Two such transactions could take two keys' locks in opposite orders, and PostgreSQL aborted one after `deadlock_timeout` (1 s). On 2026-12-07 the server log recorded 12 `deadlock detected` errors between `handoff_relaxed_shard_batch` calls in about 60 `KeyedRelaxed` drains. Migration 23 bounded the handoff's steal with a 25 ms `lock_timeout` that rolls the steal back; the other paths kept the full wait.

**Fix.** Migration 25 (`20261204000025_OrderedKeyTurnLocks`) takes every turn lock through `claim_turn_locks`. A transaction waits for a turn lock only when its id is higher than every turn lock it already holds. It tries a lower id instead: admission still waits for it, because a key with pending rows must keep its turn, and retirement skips the busy key and leaves its turn. A wait cycle would need a transaction to wait for a lower id than one it holds, so turn locks cannot deadlock. A turn left without pending rows costs one index probe per grant until a later retirement or the empty-pool sweep removes it. The migration also fixes that sweep, which deleted idle turns without a lock. It could delete the turn of a key that an uncommitted admission was adding work to, which left that work without a turn. The sweep now only tries each lock.

**Tests.** `PostgresAllocatorTests` replays each interleaving with two open transactions. On `main` before this migration, `CrossOrderedPendingRetirementsBothCommit` fails with `40P01: deadlock detected`, and `EmptyPoolSweepKeepsTheTurnOfAKeyBeingAdmitted` loses the turn. Two more tests pin what must not change: a retirement never removes the turn of a key being admitted, and two concurrent retirements of one key still remove its turn.

**Repeated drains** (20,000 jobs, `default` mode, the two builds interleaved drain by drain, 2026-12-08):

| Policy | Build | Drains | Median (/s) | Range (/s) | Deadlocks logged |
|---|---|---:|---:|---:|---:|
| `KeyedRelaxed` | Migration 24 | 12 | 14,548 | 10,343–15,093 | 0 |
| `KeyedRelaxed` | Migration 25 | 12 | 14,363 | 10,512–15,191 | 0 |
| `Relaxed` | Migration 24 | 12 | 19,268 | 12,309–20,977 | 0 |
| `Relaxed` | Migration 25 | 12 | 19,738 | 12,944–20,599 | 0 |

The deadlock did not occur in this session with either build, so these rows show that migration 25 costs no throughput, not that it removes the stall. The tests show that.

## Reproduce

On a Linux host with at least 4 CPUs, Docker or Podman, .NET 10, Go 1.26+, Python 3 and Git:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results \
  --engine docker --repeats 5 --store-cpus 0,1 --worker-cpus 2,3
```

The 2026-12-08 session's files: [summary](postgres-dispatch-2026-12-08-summary.csv) · [every run](postgres-dispatch-2026-12-08-unified.csv) · [Bifrost](postgres-dispatch-2026-12-08-bifrost.csv) · [TickerQ and Hangfire](postgres-dispatch-2026-12-08-external.csv) · [Restate](postgres-dispatch-2026-12-08-restate.csv) · [DBOS](postgres-dispatch-2026-12-08-dbos.csv) · [host](postgres-dispatch-2026-12-08-host.json).

[Benchmark harness source](../../../verification/benchmarks/postgres-dispatch/)
