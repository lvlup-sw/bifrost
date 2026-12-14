# Theoretical Performance Bounds of Bifrost over PostgreSQL 16+

This document derives the first-principles performance bounds governing `LevelUp.Bifrost.Durable` (embedded `.NET`) and `LevelUp.Bifrost.Server` (stateless HTTP/2 NDJSON coordinator) over PostgreSQL 16+ with full crash durability (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`), and checks each mathematical bound against the verified 5-round `v4.2.0` benchmark sessions recorded at commit `e9d5dd90f9150188a48677b206b167391c530c72` ([Phase 1 summary](postgres-dispatch-2026-12-10-phase1-summary.csv), [Phase 1 latency](postgres-dispatch-2026-12-10-phase1-latency-summary.csv), [Gate G3 summary](postgres-dispatch-2026-12-10-g3-summary.csv), [Gate G3 latency](postgres-dispatch-2026-12-10-g3-latency-summary.csv)).

---

## 1. Hardware & Storage Physics Envelope

Every durable state transition in Bifrost commits to PostgreSQL's Write-Ahead Log (WAL) before acknowledging completion. Under `fsync=on` and `synchronous_commit=on`, throughput and latency are bounded by three physical resources on the pinned benchmark topology (`2` store vCPUs with `4 GiB` RAM; `2` worker/server vCPUs):

| Parameter | Symbol | Calibrated Host Value (`pg_test_fsync`, 8 KiB WAL write) | Source |
| :--- | :---: | :--- | :--- |
| Sequential 8 KiB WAL `fdatasync` rate | $I_{\text{sync}}$ | **`1,857.7 – 2,237.8 syncs/s`** | [`g3-host.json`](postgres-dispatch-2026-12-10-g3-host.json), [`phase1-host.json`](postgres-dispatch-2026-12-10-phase1-host.json) |
| Single WAL `fdatasync` latency | $t_{\text{sync}} = 1 / I_{\text{sync}}$ | **`447.0 – 538.0 µs/op`** | `pg_test_fsync` on `/var/lib/postgresql/data` |
| Store CPU budget | $C_{\text{store}}$ | **`2,000 cpu-ms / wall-s`** (`2` vCPUs) | `--store-cpus 0,1` |
| Worker + Server CPU budget | $C_{\text{worker}}$ | **`2,000 cpu-ms / wall-s`** (`2` vCPUs) | `--worker-cpus 2,3` (`DOTNET_PROCESSOR_COUNT=2`) |
| PostgreSQL page size | $P_{\text{pg}}$ | **`8,192 B`** (`8 KiB`) | Standard PostgreSQL block size |

From these constants, any PostgreSQL-backed engine operating at `synchronous_commit=on` obeys the global throughput roofline:

$$T_{\max} \le \min\!\left( \frac{I_{\text{sync}}}{s_{\text{job}}},\; \frac{B_{\text{disk}}}{w_{\text{job}}},\; \frac{C_{\text{store}}}{c_{\text{store}}},\; \frac{C_{\text{worker}}}{c_{\text{worker}}},\; \frac{W}{L_{\text{cycle}}} \right)$$

where:
- $s_{\text{job}}$ = WAL `fdatasync` operations per job (`wal_syncs_per_job`),
- $w_{\text{job}}$ = physical WAL bytes written per job (`wal_b_per_job`),
- $c_{\text{store}}, c_{\text{worker}}$ = store and worker CPU milliseconds per job,
- $W$ = maximum in-flight concurrency window, and $L_{\text{cycle}}$ = per-slot turn-around latency.

> **Immediate corollary (why 1-row-per-commit schedulers hit a ~2k/s wall):** Without set-based batching or group commit ($s_{\text{job}} \approx 1$), a single synchronous stream cannot exceed $I_{\text{sync}} \approx 1,858\text{–}2,238\text{ jobs/s}$ regardless of CPU speed. Reaching $14\text{k–}24\text{k jobs/s}$ on a $2\text{k syncs/s}$ disk requires driving $s_{\text{job}} \le 0.035$ ($\ge 30$ jobs per `fdatasync`) while keeping $c_{\text{store}} < 0.10\text{ ms/job}$ on a 2-vCPU PostgreSQL instance.

---

## 2. Batch Commit & `fsync` Amortization Bounds ($O(1 / B)$)

Suppose a dispatcher processes a backlog of $N$ jobs with batch size $B$ (bounded by the in-flight window $W$ and stripe count $S$). Let $k \in \{1, 2\}$ be the number of durable PostgreSQL transactions per batch lifecycle:
- $k = 1$ when claim and terminal outcome fuse into one transaction (either inline synchronous execution within the lock window, or claim-on-complete handoff where completing batch $i$ claims batch $i + 1$ in the same transaction).
- $k = 2$ when durable lease acquisition (`grant`) and durable settlement (`complete`) commit in separate transactions so workers can execute long-running asynchronous handlers outside any open database transaction.

The embedded window is $W = \min(\text{Pool}, \text{WorkerCount} \times (1 + \text{PrefetchPerWorker}))$. The default on two logical CPUs is $2 \times 32 = 64$ even when the pool admits 128 leases. The divisor $S$ below counts active shard sessions, not the number of priority stripes. A full handoff completes one batch and grants the next in the same transaction, so its steady-state $k$ is one. For an explicit 128-lease comparison use `hosted128`.

For full batches, the steady-state commit floor is $k/B$. Partial batches, initial grants and final settlements add transactions. The measured database counters also include other sessions. WAL flushes and transactions are separate counters. Group commit can share one flush and WAL activity outside the handler can add flushes.

| Dispatch Regime | Window $W$ | Stripes $S$ | Batch $B = W/S$ | Phases $k$ | Theoretical Floor ($k / B$) | Measured `commits/job` (20k) | Measured `wal_syncs/job` (20k) | Deviation from Floor |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`Bifrost.Server` HTTP/2** (`bifrost-server`) | `128` | `1` (coalesced) | `128` (coalesced) | `1`–`2` | **`0.0078 – 0.0156`** | **`0.0066`†** | **`0.0069`** (~`145` jobs/sync) | Sub-2 s `pg_stat` window† |
| **Embedded `Fifo` (`hosted` / `default`)** | `64` | `1` | `64` | `1` | **`0.015625`** | **`0.0162` / `0.0166`** | **`0.0160` / `0.0163`** | +3.7% / +6.2% |
| **Embedded `Relaxed` (`hosted`)** | `64` | `2` | `32` | `1` | **`0.03125`** | **`0.0322`** | **`0.0316`** | +3.0% |
| **Embedded `KeyedRelaxed` (`hosted`)** | `64` | `2` | `32` | `1` | **`0.03125`** | **`0.0323`** | **`0.0316`** | +3.4% |
| **Embedded `Fifo` (`strict4`, claim-on-complete)** | `4` | `1` | `4` | `1` | **`0.2500`** (`1 / 4`) | **`0.2543`** | **`0.2536`** | **`+1.7%`** (was `0.3351` in `v4.1.0-rc.7`) |
| **Embedded `KeyedRelaxed` (`strict4`)** | `4` | `1` | `4` | `1` | **`0.2500`** (`1 / 4`) | **`0.2543`** | **`0.2538`** | **`+1.7%`** |
| **Embedded `Relaxed` (`strict4`, 2 stripes × 2)** | `4` | `2` | `2` | `1` | **`0.5000`** (`1 / 2`) | **`0.5071`** | **`0.5047`** | **`+1.4%`** |

†`Bifrost.Server` runs with an in-flight window of `W = 128` (`inflight = 128` in [`g3-summary.csv`](postgres-dispatch-2026-12-10-g3-summary.csv)) and `MaxGroupCommitBatchSize = 128` (theoretical `1/128 = 0.0078` to `2/128 = 0.0156`). Its measured `0.0066` `commits/job` reflects coarse ~1-second `pg_stat_database.xact_commit` reporting over a sub-2-second (`1.39 s`) cell.

The [Azure follow-up](2026-12-11-dispatch-bounds.md) measures both effective windows and reports the throughput and latency limits separately.

---

## 3. Physical WAL Byte & Tuple-Mutation Bounds (8 KiB SQL Pages vs. LSM Logs)

Even when `fdatasync` calls are amortized to $< 0.032\text{/job}$, PostgreSQL must still write WAL records for every heap tuple and B-tree index mutation, plus an 8 KiB full-page image (`FPI`) the first time any dirty page is modified after a `CHECKPOINT` (`full_page_writes=on`).

### 3.1 Per-Job Relational Write Lower Bound

For a preloaded job in `bifrost_allocation`:
1. **1-Phase Deferred-Lease Fast Path (`Fifo hosted`, synchronous handler completing in `< 0.5 ms`):**
   - `LockWakeFifoSql` locks `workflow_pending` and `intent` rows without writing an intermediate `lease_id` or inserting into `open_work`.
   - `fastWakeFinalizeSucceededCommand` deletes the `workflow_pending` entry (heap delete + queue B-tree entry removal) and updates `intent` once to its terminal `outcome_kind = 1` (virtual outcome, zero separate `outcome` table insert, Heap-Only Tuple `HOT` update when non-indexed columns change on a page with free fillfactor slack).
   - **Theoretical steady-state WAL bound (including amortized FPIs across 20k rows after `CHECKPOINT`):**
     $$w_{\text{1-phase}} = w_{\text{pending\_del}} + w_{\text{intent\_hot\_upd}} + w_{\text{fpi\_amortized}} \approx 320\text{ B} + 280\text{ B} + 350\text{ B} \approx \mathbf{950\text{ B/job}}$$
   - **Measured (`Fifo hosted` / `cold`, 20k):** **`969.3 B/job` / `967.3 B/job`**.

2. **2-Phase Durable Lease + HOT Completion Path (`Relaxed`, `KeyedRelaxed`, `Fifo default`, `Bifrost.Server`):**
   - Phase 1 (`grant`): deletes `workflow_pending`, stamps `admitted_at`/`lease_id` onto `intent`, and inserts an active lease row into `open_work`.
   - Phase 2 (`complete`): deletes `open_work` and performs a HOT update on `intent` to record the terminal virtual outcome (replacing separate `outcome` + `attempt_event` table inserts from `v4.1.0-rc.7`, which previously cost `2,638.5 B/job`).
   - **Theoretical steady-state WAL bound:**
     $$w_{\text{2-phase}} = w_{\text{1-phase}} + w_{\text{open\_work\_ins\_del}} + w_{\text{intent\_lease\_upd}} \approx \mathbf{1,250\text{ – }1,700\text{ B/job}}$$
   - **Measured (20k):** **`1,287.7 B/job`** (`Relaxed hosted`), **`1,314.7 B/job`** (`KeyedRelaxed hosted`), **`1,525.4 B/job`** (`Bifrost.Server` HTTP/2), and **`1,690.3 B/job`** (`Relaxed default`).

### 3.2 Structural Gap vs. Non-Relational LSM Log Engines

An embedded Raft/RocksDB engine (such as Restate 1.8.1) appends sequential key-value frames into an unindexed MemTable + WAL log without 8 KiB SQL heap pages, B-tree leaf maintenance, or post-checkpoint 8 KiB full-page images, measuring **`800.9 B/job`** on 20k single-job drain. That `~168 B/job` (`Fifo hosted`) to `~487–724 B/job` (2-phase leased) differential is the **irreducible physical price of relational ACID tables, SQL queryability, shared-transaction admission (`admit_remote_v1`), and single-LSN PostgreSQL PITR**.

---

## 4. Little's Law, Concurrency Windows & Queueing Complexity (`Fifo` vs. `Relaxed` vs. `KeyedRelaxed`)

By Little's Law, a pool capped at $W$ concurrent leases with per-batch turn-around $L_{\text{turn}} = L_{\text{sql}} + L_{\text{handler}}$ is bounded by:

$$T(W, S) \le \min\!\left(\frac{W}{L_{\text{handler}} + L_{\text{sql}}(W/S) / S_{\text{eff}}},\; \frac{C_{\text{store}}}{c_{\text{store}}}\right)$$

where $S_{\text{eff}} \in [1, S]$ is the effective overlap of PostgreSQL round-trips across $S$ striped sessions.

### 4.1 In-Memory Worker Data Structures Are Never the Bottleneck

| Policy (`hosted`, 20k) | In-Memory Queue Complexity | Worker CPU / Job ($c_{\text{worker}}$) | Store CPU / Job ($c_{\text{store}}$) | Dominant Bound |
| :--- | :--- | ---: | ---: | :--- |
| **`Bifrost Fifo`** | $O(1)$ ring/list handoff | `0.0049 ms` (`4.9 µs`) | `0.0319 ms` (`31.9 µs`) | Store CPU + single-head WAL sync (`87%` store) |
| **`Bifrost Relaxed`** | $O(\log W)$ `ConcurrentPriorityQueue` (`CPQ`) | **`0.0043 ms` (`4.3 µs`)** | `0.0765 ms` (`76.5 µs`) | Store 2-phase CPU (`95%` store; 2-CPU ceiling $\approx 26.1\text{k/s}$) |
| **`Bifrost KeyedRelaxed`** | $O(\log W)$ `CPQ` + $O(1)$ key-turn rotation | **`0.0042 ms` (`4.2 µs`)** | `0.0954 ms` (`95.4 µs`) | Store 2-phase + turn CPU (`96%` store; 2-CPU ceiling $\approx 21.0\text{k/s}$) |

Notice how accurately the **2-vCPU store roofline** ($C_{\text{store}} / c_{\text{store}} = 2,000\text{ ms/s} / c_{\text{store}}$) predicts the measured sustained throughput when both store vCPUs saturate:
- **`Relaxed` 2-vCPU theoretical CPU ceiling:** $2,000 / 0.0765 = \mathbf{26,144\text{ jobs/s}}$ $\rightarrow$ measured **`20,267.5 jobs/s`** (`77.5%` of pure 2-core CPU saturation after accounting for `fdatasync` I/O wait).
- **`KeyedRelaxed` 2-vCPU theoretical CPU ceiling:** $2,000 / 0.0954 = \mathbf{20,964\text{ jobs/s}}$ $\rightarrow$ measured **`17,208.7 jobs/s`** (`82.1%` of pure 2-core CPU saturation).

### 4.2 Crossover Condition Between `Fifo` and `Relaxed`

Let $\tau_{\text{inline}} = 0.5\text{ ms}$ be the synchronous inline execution budget in `ExecuteWakeGrantAndCompleteAsync`:

1. **Regime A — Synchronous sub-`0.5 ms` in-process handlers ($L_{\text{handler}} \approx 0 < \tau_{\text{inline}}$, no priority ranking):**
   - `Fifo hosted` stays in $k = 1$ phase ($c_{\text{store}} = 0.0319\text{ ms}$, $s_{\text{job}} = 0.0160$), reaching **`24,064.5 jobs/s`**.
   - `Relaxed hosted` uses one steady-state handoff transaction per shard batch through `CPQ` ($c_{\text{store}} = 0.0765\text{ ms}$, $s_{\text{job}} = 0.0316$), reaching **`20,267.5 jobs/s`**.
2. **Regime B — Asynchronous I/O handlers ($L_{\text{handler}} > 0$ async: HTTP/2, LLM, DB, or `default` 2-phase drain):**
   - Both policies must materialize leases. A handoff amortizes the grant and completion into one transaction. `Fifo` has $S = 1$ serialized SQL head, so every network + WAL stall leaves workers waiting on one head (`14,872.1 jobs/s` with `1.73x` spread in `default` 20k at $W = 64$; `1,715.3 jobs/s` in `strict4` 20k at $W = 4$).
   - `Relaxed` overlaps $S = 2$ striped SQL sessions feeding the lock-free `CPQ`, hiding per-shard round-trip latency and delivering **`19,323.7 jobs/s` (+30%)** in `default` 20k at $W = 64$ (`2.34x` spread vs `Fifo`'s `1.73x` in `default` mode) and **`3,299.5 jobs/s` (+92%)** in `strict4` 20k at $W = 4$. In `hosted` mode 20k, `Relaxed` bounds run-to-run spread to `1.37x` (`20,267.5 jobs/s`) compared with `Fifo`'s `2.45x` (`24,064.5 jobs/s`).
3. **Regime C — Multi-tenant fairness (`KeyedRelaxed`, $K$ active keys with per-key caps):**
   - Naive FIFO with key caps suffers $O(K)$ head-of-line scan/rejection amplification; naive per-key row rewriting costs $O(N)$ updates (`24.99M` row updates in Act 0).
   - Resident indexed key-turn markers rotate across $K$ active keys in **$O(1)$ amortized SQL work per shard batch**, adding just `0.0189 ms` (`18.9 µs`) of store CPU per job over unkeyed `Relaxed` (`17,208.7/s` vs `20,267.5/s` — a **15.1% fairness tax**).

---

## 5. Multi-Step Durable Workflow Bounds (`W2`–`W6` Continuation Fusion)

Consider an $M$-step sequential workflow ($M = 3$ in `G1` and `G3`).

### 5.1 Unfused vs. Fused Commit Bound

- **Pre-`4.2.0` unfused supervisor bound (`v4.1.0-rc.7` `E1`):** Each step traversed independent Wolverine outbox, Marten document load/save, launch-output persistence, pool-budget lock, and allocator grant/complete transactions:
  $$C_{\text{unfused}}(M = 3) = 77.84\text{ commits/run} = 25.95\text{ commits/step} \implies T \approx 19.3\text{ runs/s } (58.0\text{ steps/s})$$
- **`4.2.0` fused continuation bound (`W3`):** Step $m$'s completion, pure deterministic route transition $S_m \to S_{m+1}$, workflow state checkpoint, and step $m + 1$'s slot claim execute in **one** transaction, coalesced across $B_{\text{wf}}$ concurrent runs per flush:
  $$\text{commits/step}_{\min} = \frac{M + 1}{M \cdot B_{\text{wf}}} \quad (\text{1 admission} + M \text{ fused step-completion/continuations divided across } B_{\text{wf}} \text{ runs})$$
  - **Embedded `G1` (`2,048` 3-step runs):** Measured **`0.333 commits/run` (`0.111 commits/step`)**, **`0.137` WAL syncs/run (`0.046` syncs/step)**, **`3,011.9 steps/s`** (`1,004.0 runs/s`, **51.9×** over `E1`).
  - **HTTP/2 `Bifrost.Server` `G3` (`2,048` 3-step runs):** Measured **`0.5425 commits/run` (`0.181 commits/step`)**, **`0.3945` WAL syncs/run (`0.132` syncs/step)**, **`4,770.6 steps/s`** (`1,590.2 runs/s`, **82.3×** over `E1`, **1.29×** in-process Go DBOS `3,693.0 steps/s`).

For [completed workflow targets](PERFORMANCE.md#postgresql-dispatch-and-completed-workflows), count durable terminal successes. The historical embedded arm stopped at the expected number of allocator outcomes, so its 1,004.0 runs/s is a proxy. The HTTP/2 arm also checked terminal success. The two-vCPU budget for the proposed 4,000 embedded and 3,333 HTTP/2 workflows/s is approximately 0.500 and 0.600 ms of store CPU per completed run at full utilization.

### 5.2 Store-CPU & Relational Write Roofline on Multi-Step Workflows

At `2,048` 3-step runs, `Bifrost.Server` consumes `0.8357 ms` store CPU/run (`0.279 ms/step`) and writes `12,992.6 B` WAL/run (`4.33 KiB/step`; embedded writes `10,799.6 B/run` = `3.60 KiB/step`) across workflow state JSONB, visit/cursor progression, and step-outcome memos:
- **2-vCPU store CPU roofline:** $2,000\text{ ms/s} / 0.8357\text{ ms/run} = \mathbf{2,393\text{ runs/s } (7,180\text{ steps/s})}$ upper ceiling at the current relational write footprint (`4,770.6 steps/s` achieves `66.4%` of pure 2-core store CPU saturation).
- Raising single-node 2-vCPU workflow step rate from `4.8k steps/s` toward `8k–10k steps/s` therefore requires shrinking per-step JSONB/memo/index WAL (`~4.3 KiB/step`) and SQL statement CPU (`~0.28 ms/step`), rather than further `fsync` coalescing (`0.132` syncs/step is already `14×` below the `1,858 syncs/s` NVMe limit).

---

## 6. Open-Loop Arrival & Tail-Latency Bounds

Under open-loop Poisson/paced arrivals at rate $\lambda$ (jobs/s), end-to-end durable latency $L = t_{\text{durable\_complete}} - t_{\text{due}}$ has two distinct regimes:

### 6.1 Low-Rate Physical Latency Floor ($\lambda = 100\text{/s}$)

When arrivals are sparse (1 job every `10 ms`, producer waking on a `5 ms` cadence), queueing delay vanishes ($W_q \to 0$) and minimum median latency is the sum of Producer Cadence + Enqueue Commit + `pg_notify` Wake + Claim + Handler + Completion Commit:

$$L_{p50,\min} \approx \frac{\Delta t_{\text{producer}}}{2} + t_{\text{sync,enq}} + t_{\text{notify+claim}} + L_{\text{handler}} + t_{\text{sync,done}}$$

With $\Delta t_{\text{producer}} = 5\text{ ms}$ (mean phase offset `2.5 ms`) and two durable WAL syncs ($2 \times 0.5\text{ ms} = 1.0\text{ ms}$) plus IPC/SQL round-trips (`~1.5–2.0 ms`):
- **Theoretical `p50` floor under `5 ms` producer ticks:** **`~5.0 – 5.5 ms`**.
- **Measured at `100/s`:** **`5.28 ms`** (`p50`, embedded `Fifo`, `p99 8.00 ms`) and **`5.68 ms`** (`p50`, HTTP/2 `Bifrost.Server`, `p99 9.51 ms`) — within **`0.3–0.7 ms`** of the physical harness + dual-`fdatasync` floor (vs `8.84 ms / 43.14 ms` on Restate and `529.8 ms` on poll-based DBOS).

### 6.2 High-Rate Queueing Stability Condition ($\lambda = 4,000\text{/s}$)

By queueing theory ($M/G/1$ batch-service discipline), let $\mu(b) = b / t_{\text{cycle}}(b)$ be the batch-service capacity at batch size $b \in [1, B_{\max}]$. The queue remains stable ($0/5$ saturated runs, bounded `p99`) if and only if the arrival rate $\lambda$ stays below full-batch service capacity $\mu(B_{\max})$:

$$\lambda < \mu(B_{\max}) = \frac{B_{\max}}{t_{\text{cycle}}(B_{\max})} \iff t_{\text{cycle}}(B_{\max}) < \frac{B_{\max}}{\lambda}$$

Below saturation ($\lambda < \mu(B_{\max})$), steady-state flow conservation fixes the realized batch size at $\bar{b}(\lambda) = \min\!\left(B_{\max},\; \max\!\left(1,\; \lambda \cdot t_{\text{cycle}}(\bar{b})\right)\right)$, where the realized departure rate satisfies $\bar{b}(\lambda) / t_{\text{cycle}}(\bar{b}) = \lambda$ for $1 < \bar{b}(\lambda) < B_{\max}$ while reserve service capacity remains $\mu(B_{\max}) > \lambda$.

- Pre-`4.2.0` (`v4.1.0-rc.7`), ordered `Fifo` claimed only small per-wake slices while paying full round-trip + `fdatasync` overhead, capping $\mu(B_{\max}) \approx 1,822\text{/s} < 4,000\text{/s}$ (`5/5` saturated).
- With `D1` micro-batched wake coalescing ($B_{\max} = 64$ embedded / $128$ server, $\bar{b} \approx 23\text{–}60$ jobs per `~6–15 ms` cycle), service capacity rises to $\mu(B_{\max}) > 20,000\text{/s} \gg 4,000\text{/s}$ ($\rho = \lambda / \mu(B_{\max}) \approx 0.20$), yielding **`0/5` saturated runs** with **`p50 5.87 ms / p99 10.33 ms`** (embedded `Fifo`) and **`p50 15.15 ms / p99 24.06 ms`** (HTTP/2 `Bifrost.Server`, **3.48× lower `p99`** than Restate's `83.69 ms`).

---

## 7. Summary of Verified Bounds vs. Remaining Headroom

| System Bound | Theoretical Limit (2 Store + 2 Worker vCPUs, `~2k fdatasync/s`) | Verified `v4.2.0` (`e9d5dd90`) | Headroom Assessment |
| :--- | :--- | :--- | :--- |
| **Commits / job (`64–128` window)** | `0.0078–0.0156` (`Server 128`) · `0.015625` (`Fifo 64`) · `0.03125` (`Relaxed 2×32`) | **`0.0066`† · `0.0162` · `0.0322`** | **At theoretical floor** (`< 4%` embedded delta; †1.39 s cell under ~1 s `pg_stat_database.xact_commit` flush) |
| **Commits / job (`strict4` cap)** | `0.2500` (`1 / 4` fused claim-on-complete) | **`0.2543`** | **At theoretical floor** (`+1.7%` delta) |
| **1-phase SQL WAL bytes / job** | `~900 – 1,000 B/job` (heap + B-tree + amortized 8 KiB FPI) | **`967.3 – 969.3 B/job`** | **At paged-SQL floor** |
| **2-phase leased SQL WAL bytes / job** | `~1,250 – 1,600 B/job` (with `open_work` + HOT virtual outcome) | **`1,287.7 – 1,525.4 B/job`** | **Near paged-SQL floor** |
| **Low-rate `100/s` durable `p50`** | `~5.0 – 5.5 ms` (`2.5 ms` tick phase + `2 × 0.5 ms` `fdatasync` + IPC) | **`5.28 ms` (embedded) · `5.68 ms` (HTTP/2)** | **At physical floor** |
| **Keyed fairness tax (8 keys)** | $O(1)$ resident turn rotation (`~10–20%` CPU delta) | **`15.1%`** (`17,209/s` vs `20,268/s`) | **At design target** (`spread 1.18x`) |
| **Embedded `Relaxed` `4,000/s` open-loop `p99`** | Should approach `Fifo` / `Server` (`~15–25 ms`) via low-depth stripe collapse | **`74.46 ms`** (`p50 19.28 ms`) | **Actionable headroom** (partial-stripe rotation wait) |
| **`Fifo` single-head 20k burst spread** | `~1.2–1.5x` if immune to single-head dirty-page flush stalls | **`2.45x`** (`9.9k–24.3k/s`) | **Structural 1-head sensitivity** (mitigated by `Relaxed` `1.37x`) |
| **3-step embedded workflow throughput** | ~2,413 workflows/s at 0.8290 ms/run store CPU | 1,004.0 runs/s by step count | Verify terminal success and reduce continuation overhead |
| **3-step HTTP/2 workflow throughput** | ~2,393 workflows/s at 0.8357 ms/run store CPU | **1,590.2 completed workflows/s** (4,770.6 steps/s) | **Actionable headroom** (compact JSONB/memo/cursor WAL) |
