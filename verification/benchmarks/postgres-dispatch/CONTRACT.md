# Suite contract

This file states the rules that every driver of Suites A to D follows. `profile.json` holds the values. `matrix.json`
holds the arms that a session must contain. `suite_schema.py` holds the checks. If a driver cannot follow a rule, the
matrix records an exclusion with a reason. A driver never replaces a rule with its own default.

The baseline modes (single-job drains, three-step workflows, paced latency) do not use this contract.

## 1. Profile

- `suite_schema.resolve(name)` writes one resolved file. `standard` is for measured sessions. `smoke` is for functional checks.
- `BENCH_PROFILE` holds the absolute path of that file. A driver reads it, hashes the raw bytes with SHA-256 and writes the hash in each row.
- A missing variable or key is an error. A driver has no fallback values and merges no overlays.
- The Restate endpoint is a second process. It reads the same file and reports its hash and effective limits on `/preflight`. The driver checks them at the start of each cell.

## 2. Driver interface

Each driver has the same two commands:

```text
<driver> suite-probe --store <store.json> --cells <cells.json> --out <verdicts.json>
<driver> suite-run   --store <store.json> --cells <cells.json> --out <rows.csv>
```

- `cells.json` is an ordered array of `{ "arm", "entry", "code", "load", "depth", "variant", "params" }`. `params` holds the resolved settings of the cell. The driver runs exactly these cells in this order and writes one row for each.
- An unknown arm, a failed census or a failed cell stops the driver with a nonzero exit code. The driver writes no row for a failed cell.
- `suite-run` gets one cell for each call, so each engine starts each cell in a new process. `suite-probe` gets one cell for each arm, and for the memo entries the one with the most `turns`, because a cell without turns has no step to prove.
- `store.json` holds `container_engine`, `session`, `store_cpus`, `data_dir`, `images` and, for a driver that uses PostgreSQL, `postgres` with `npgsql`, `url` and `container`. `npgsql` and `url` name no database. For the Inngest driver, `inngest` holds `base_url`, `event_key`, `signing_key`, `postgres_url` and `containers` with `server`, `postgres` and `redis`. An absent section means that the driver starts that store itself. `images` then holds the digest reference (`restate`, `rabbitmq`).
- A driver that starts a container adds the label `bifrost-bench=<session>`. The harness removes all containers with that label after each call.
- Each measured cell uses a new store: a new PostgreSQL container with a new data directory, a new Restate container with a new bind-mounted directory below `data_dir`, or a new Inngest stack. So no cell starts with the recycled WAL of an earlier cell. The harness may copy a data directory that `initdb` made once for the session. `suite-probe` may use one PostgreSQL container for all its arms.
- Store and engine server containers use the network of the host and listen on a free port of 127.0.0.1. A published container port sends each round trip through a proxy process that is not pinned and is in no CPU column.
- The store CPUs run everything that a deployment runs outside the worker: the store, and the engine server if the engine has one (`bifrost-server`, Restate, Inngest). The worker CPUs run the handlers, an engine that is a library of the worker, and the load generator.
- The harness runs all drivers from a copy that it made after the builds. It checks the hashes of that copy after each round.
- The Restate driver runs `restate-server --dump-config` with the environment of its cells in `suite-probe`. It fails if fsync of the log-server WAL is off.
- `verdicts.json` is `{ "profile_sha256", "effective": {...}, "arms": { "<arm>": { "step_barrier_verified": bool, "evidence": "..." } } }`. Each arm has its own probe. A verdict is never copied from another arm. `effective` has the keys `producers`, `max_executing_handlers`, `client_poll_ms` and `retry` (`max_attempts`, `delay_ms`). `producers` and `client_poll_ms` are the settings of the load generator. The driver reads the others from its engine options, not from the profile. `suite-probe` writes the file also when a verdict is false, and then exits with 1.

## 3. Load shapes

All times are wall-clock times of one host. Runs have an index `i` from 0. All work of run `i` follows from `i` and the seed.

**closed.** `depth` clients run at the same time. Each client starts one run, waits until it returns, and starts the next one, so
`depth` runs are in flight. The number of clients is `depth` and not `producers`. A smaller number would limit an engine with slow
start calls. The signal that a run returned is the return of the body of the last handler of a run, counted in the worker process, before the engine stores its result. In `tx-admit-emit` the last handler is the one that writes the outbox row. The load runs for `ramp_s + window_s`. Then the
clients stop and the driver waits for all started runs. Throughput is the number of runs whose terminal store
timestamp is in the window, divided by `window_s`.

**open.** `depth` is the offered rate in runs per second. Run `i` is due at `start + i / depth`. A late start call does not
move later due times. Latency is the terminal store timestamp minus the due time, for runs that are due in the window.

**parked.** The driver starts `depth` runs. It then proves from the store that all of them are parked and that no parked run
holds an execution slot. Only then do wakes or signals begin, at `release_per_s`. If fewer than `depth` runs are parked, the cell fails.
Run `i` is due at `release start + i / release_per_s`, and the window lasts `depth / release_per_s`. For timers the release start is
`lead_s` after the first start call, and the proof must pass before the first timer is due.

**fixed.** The driver does a fixed operation at least `min_samples` times, or for `trials` trials. If `depth` runs are in flight, `depth` clients start them.

All other starts and releases have `producers` clients: the open and parked loads, the warm-up and the backlog.

Rules for all shapes:

- The driver creates its clients, opens its pools and warms them before the clock starts. The clients of a cell use at most `producers` connections at the same time, for each load shape. A client that finds no free connection waits. The wait has no limit of its own and is part of the time in flight. An HTTP/2 connection carries many calls, so an HTTP/2 client has at most `producers` calls open at the same time.
- An embedded engine has one pool for its workers and its clients. The pool has `worker_db_connections + producers` connections, which is the total of an engine with two pools, and the driver lets at most `producers` client calls use it at the same time.
- Each container of a store has a memory limit of `store_memory_gb`, for each engine. The limit holds the server processes, the shared buffers and the page cache together. `/dev/shm` of a container that the harness starts is 1 GB, because PostgreSQL puts the memory of its parallel workers there, and it counts toward the limit.
- A PostgreSQL pool in the process of the driver, of a worker or of `Bifrost.Server` opens all its connections before the clock starts. This does not apply to a process that starts while the clock runs, or to the pool of an arm with one operation at a time. README.md names the other exceptions.
- Warm-up is `warmup_runs` runs of the measured workload with the same input shape, and all engines of an entry have the same number. The contract value is 1,024, so that the engines open their connections and .NET compiles most of the methods in use. An entry can state a smaller value: 256 for the entries with parked waits, with large payloads or with the slow control arms of `noisy-neighbor`, and 64 for the entries that kill a process, where each worker does its own warm-up. In `vector-search` a run is one search. The runs are in a scope that the census leaves out. A warm-up timer is due 1 s after its start call. A warm-up signal goes out only after the store shows the wait, except in `signal-early`. Each worker that can take over measured runs also runs the warm-up. If an engine cannot do this, the matrix note says so.
- The driver does not poll the store in the window. Handler entries are recorded in memory by the worker process. A cell that kills its worker writes each entry, before the body runs, to an append-only store table instead, and the driver subtracts those commits. The code of `memo-write` and `memo-replay` writes its entry after the last turn, so that the measured time has no write. A driver whose store has no such table uses an append-only file outside the store.
- After the load stops, the driver polls each `client_poll_ms` until all runs are terminal. It may read the returned-run counter of the worker process instead of the store while that counter still rises. The store always gives the final count.
- The terminal time of a run in `tx-admit-emit` and `tx-admit-emit-paced` is the later of the terminal store timestamp and the `written_at` of its outbox row, for each engine. A run without its outbox row is not finished.
- If the store stamps its records with a cached clock, the terminal time is the later of the store timestamp and the return of the last handler on the worker clock.
- The driver stops itself at `session.cell_timeout_s`, in a cell and in a probe, and exits with a nonzero code. The error text names the started runs that are not terminal in the store. The harness waits 30 s longer before it kills the driver.
- The store must not commit without a flush. The driver checks the settings `fsync`, `full_page_writes` and `synchronous_commit` of a PostgreSQL store on a connection of the engine. An embedded Bifrost driver also checks `pg_stat_statements` for a statement that changes `synchronous_commit`, because the pool dispatcher of Bifrost has an option that commits a claim without a flush. The embedded durable engine does not use that dispatcher now, and the check also covers a later change.
- `work_verified` is true only if the load was real. For `closed`, the mean number of runs in flight in the window is at least 90% of `depth`. A run is in flight from the begin of its start call, on the client clock, to its terminal store timestamp. For `parked`, the parked proof passed. For `fixed`, the sample count is met. For `open`, the driver called each start and the census found each run. For `noisy-neighbor`, the backlog also stays at or above `per_tenant_cap` in the whole window.
- `saturated=true` means that the arm did not sustain the offered load of an `open` cell. This is so if more than 5% of the window runs are unfinished at the end of the window, or if fewer than 99% of the start calls began within 100 ms of their due time, because slow start calls held all clients. The row stays valid, the arm gets no ratio, and the driver writes both counts to its log. The rule is the same for ranked, control and diagnostic arms, so a control arm that is too slow does not fail its block. The background load of `drained-cutover` must have its start calls in time, because the row measures something else.
- A cell fails if a run ends or a timer fires more than 2 ms before its due time. The 2 ms cover stores with millisecond timestamps.
- In `noisy-neighbor`, `depth` is the backlog of the noisy tenant. The offered rate is `quiet_tenants * quiet_rate_per_s`. `producers` clients fill the first backlog. After that, half of them send quiet runs and half refill the backlog. A refill starts below `noisy_low_water` and stops at `depth`.

## 4. Limits, retries and payloads

- At most `max_executing_handlers` handler bodies run at the same time, for each engine. A run that sleeps, waits for a signal or waits for a child does not use this limit. If the limit of an engine also counts such a run, the driver leaves that limit at the vendor default and holds the step bodies at a gate of `max_executing_handlers` in the worker. The matrix note says so. The limit does not have the same scope in each engine. A slot of `bifrost` and `bifrost-server` is held from the claim of a step to the commit of its result. The gates of DBOS and Restate hold only the body, so more runs than the limit can be in their claims, checkpoints and commits. A run takes its place at the gate before the transaction of its step begins, so a run that waits there holds no transaction and no connection.
- Each engine gets the cheapest supported form of a start, a child and a wake that gives the durable result of section 8. A driver does not add a queue, a poll or a second invocation that the engine does not need. The form that a vendor also shows, but that costs more, can be a diagnostic arm.
- A ranked arm uses a configuration that its product accepts in production. `bifrost-server` signs its dispatches and callbacks and uses an address allowlist, because its production mode requires both. Restate does not require request signing. `bifrost-server-wf-fork4-unsigned` shows the cost of the difference, which includes the duplex and fused step sessions that the product turns off with a signing key.
- Restate gets `restate_inactivity_timeout_ms` only for the entries with a parked proof (`sleep-timers`, `signal-late`, `approval`). All other entries use the vendor default.
- Restate gets the defaults of its vendor for its server and its store, among them 24 partitions and 2 GiB of RocksDB memory. The harness sets PostgreSQL for the size of the host (`shared_buffers` 1 GB, `max_wal_size` 4 GB, `checkpoint_timeout` 30 min). `restate-go-wf-fork4-partitions4` is a diagnostic arm with 4 partitions. The driver counts the partitions of the running server before each cell and fails if the number is not the one of the arm.
- The Inngest server gets `--tick <client_poll_ms>` and a pool of `worker_db_connections` open and idle PostgreSQL connections. The Inngest worker has one process for each worker CPU.
- No engine has a limit on the number of waiting runs. If the product has such an option, the driver sets it to no limit and uses a public option for it.
- `producers`, `client_poll_ms` and `http2_max_streams` have the same value for each engine. `producers` is the number of clients of the open and parked loads and the number of client connections of each load.
- The retry policy is `max_attempts` attempts in total with `delay_ms` between them. Inngest cannot wait less than 1 s, so its arms use the server backoff and no Inngest arm in a comparison retries.
- The Inngest server gets `--retry-interval <inngest_retry_interval_s>` only for `crash-takeover` and `memo-replay`.
- A durable wait has the timeout `session.cell_timeout_s`.
- A payload comes from the shared generator (section 7). `json` compresses about 4.5 to 1 with zlib. LZ4 and pglz cannot compress `random`. No driver uses a repeated byte.
- In `payload-io-matrix` each step receives the full payload and returns the full payload with a new step number, so each engine stores it for each step.

## 5. Census

After the drain the driver reads the store and compares each run with the value that its index implies. It checks:

- the exact set of run identities, with no missing, extra or duplicate run;
- the terminal status and the stored result of each run;
- the exact number of retries, compensations, child runs, fork arms, signals, timers and outbox rows that the indexes imply;
- the number of handler entries for each run and step;
- the duration of each body that must wait `handler_delay_ms`, `chunk_delay_ms` or `hold_ms`. The cell fails if one body ended before its delay. 1 ms of tolerance covers the timer of the runtime;
- no held slot, no open work, no unread signal. The drain ends when all runs are terminal, and it does not wait for slots. The driver then waits for the open work. After a kill, it waits at most `2 * lease_s`. In all other cells it waits at most half a lease, so that a slot that only its lease gives back fails the cell. Inngest has a fixed server lease, so its driver uses the `lease_s` of the `contract` section and not the one of the workload.

A dispatch that the engine lost and repeated is a retry, even if no step ran twice. In `crash-takeover` and `memo-replay` each run loses one open dispatch, so `retries` equals `started`. In `cell-crash` only the runs that are held at the kill lose one.
Section 8 names the work of each entry. An entry that names no retry, compensation or child has 0 of them.
If the store has no attempts, the driver counts them from the handler entries.

`census_verified` is true only after all checks pass. A start response, a completion count or a check inside a handler is not evidence.
Expected values: a retry run is `i % fault_every == 0`. A compensated run is `i % fault_every == 0`. An escalated run is `i % 10 >= 7`.

## 6. Row

One header for each driver, in this order (`suite_schema.ROW_COLUMNS`):

```text
arm,entry,engine,store,depth,variant,units,started,window_s,runs_per_s,saturated,
p50_ms,p95_ms,p99_ms,max_ms,samples,
timer_lag_p50_ms,timer_lag_p99_ms,wake_lag_p50_ms,wake_lag_p99_ms,
quiet_p50_ms,quiet_p95_ms,quiet_p99_ms,noisy_per_s,jain,
takeover_ms,delivery_lag_p50_ms,delivery_lag_p99_ms,recall,overhead_ms,
commits_per_unit,stmts_per_unit,wal_b_per_unit,db_ms_per_unit,wal_syncs_per_unit,store_cpu_ms_per_unit,worker_cpu_ms_per_unit,
retries,compensations,children,re_executions,resends,parked_peak,parked_slots,peak_handlers,
work_verified,census_verified,profile_sha256
```

- `units` is the number of measured runs or operations. `started` is the number of runs that the driver started after the warm-up. Cost columns cover the whole cell from the first start to the end of the drain, divided by all started runs. They do not cover warm-up.
- `engine` is the engine name in `matrix.json`. `store` starts with `postgres` if and only if the store is PostgreSQL alone.
- `runs_per_s` counts the runs with a terminal timestamp in the window for `closed` and `open`. It is blank for `parked` and `fixed`. `units` counts the same runs for `closed` and equals `samples` for all other loads. In `crash-takeover` one trial is one unit.
- In `noisy-neighbor`, `units`, `runs_per_s`, `saturated`, `p50_ms` to `max_ms` and `samples` are those of the quiet runs, and the `quiet_` columns repeat the latency. `started` and the cost columns cover all runs.
- `saturated` is blank for all loads except `open`.
- `p50_ms` to `max_ms` and `samples` hold the latency from the due time for `open` and `parked`, and the operation time for `fixed`. They are blank for `closed`. `samples` counts each run that is due in the window. A slow run is never left out.
- `timer_lag` is the store timestamp at which the timer was resolved minus the due time. It is blank if the store has no such timestamp. A store timestamp before the due time counts as 0 if the store uses a cached clock. `wake_lag` is the entry of the first handler after the wait minus the due time. It proves that no timer fired early. It is required for each ranked arm of a `parked` entry.
- `delivery_lag` belongs to `tx-admit-emit`, `tx-admit-emit-paced` and `forward-reply` only. It covers the measured runs. In the first two it is the time at which the outbox row of the application was stored minus the terminal timestamp of the run. It is blank for an engine that stores the row in a step, because the row then exists before the run ends. In `forward-reply` it is the time at which cell A stored the reply minus the terminal timestamp in cell B.
- `jain` is `(sum x)^2 / (n * sum x^2)`. `x` is the number of runs of each quiet tenant that were due in the window and terminal at its end.
- `takeover_ms` is the median over the trials of the first new entry of a held step minus the time of SIGKILL.
- `overhead_ms` is the median over the runs. For `memo-write` it is the time from the request of the first turn to the first moment at which the code after the last turn runs, divided by `turns`. For `memo-replay` it is the time from the entry of the code in the new process to that moment, not divided.
- `retries`, `compensations` and `children` count all started runs. `children` counts escalation runs, not fork arms.
- `re_executions` is the number of step bodies that were entered again. It is 0 for `memo-replay`, because only the code outside the steps runs again. For all other entries it equals `retries`. The entries that kill a worker must report it. The others can leave it blank.
- `parked_slots` is the number of execution slots that parked runs hold. `peak_handlers` leaves out the warm-up and is required for each ranked arm. A run that is held in the code outside a step until the kill counts as one executing handler. In `memo-write` a handler is the step, or the workflow code, that contains the turns, so `peak_handlers` is the number of runs whose code is active.
- A value that a driver did not measure is blank. A blank is never replaced by zero or by a value of another kind.
- `commits`, `stmts`, `db_ms` and `wal_syncs` are blank for a store without PostgreSQL. A store that adds another product to PostgreSQL has the text `<product>+postgres`, for example `redis+postgres` and `rabbitmq+postgres`. `wal_b` is filled for each store but is never ranked between stores. For such a store the PostgreSQL columns cover the PostgreSQL part only. `wal_b` adds the growth of the append-only file of Redis, and leaves out the files of RabbitMQ.
- `stmts`, `db_ms` and `wal_b` are the sums of `calls`, `total_exec_time + total_plan_time` and `wal_bytes` in `pg_stat_statements` for the cell database. The cell fails if entries were deallocated. `commits` is `xact_commit`. `wal_syncs` is `pg_stat_wal.wal_sync` up to PostgreSQL 17, and `fsyncs` of `pg_stat_io` with object `wal` and context `normal` from PostgreSQL 18.
- Each driver with a PostgreSQL store runs one plain `ANALYZE` of each cell database after the warm-up and `settle_ms`, and before the first counter read and the clock. The rule and the place are the same for `bifrost`, `bifrost-server`, DBOS, Inngest and the arms with Wolverine, RabbitMQ, the agent and the vector search. Its cost is in no column. Restate has no PostgreSQL store.
  - `crash-takeover`, `memo-replay` and `cell-crash`: Bifrost, `bifrost-server` and Inngest warm all their workers before the first trial, and one `ANALYZE` follows. DBOS warms a new process in each trial, so it runs one in each trial, before the clock of that trial. A process that starts after a kill has no warm-up, and no `ANALYZE` runs then.
  - `run-search` runs it in addition to the VACUUM below.
  - No arm runs `ANALYZE` after the clock started. Autovacuum has its defaults for all engines.
- No driver runs VACUUM or CHECKPOINT between the warm-up and the last counter read. The one exception is `run-search`, which runs VACUUM ANALYZE one time after its seed and before the first counter read. CPU counters are read at the end of the drain, before the workers stop.
- `store_cpu_ms` is the sum over all processes on the store CPUs: the store containers and the engine server. `worker_cpu_ms` covers all worker processes. When the driver shares a process with them, its CPU is included, and the README names these arms.
- Before the first counter read, the driver waits `settle_ms` after warm-up, and then until each worker backend reported its warm-up counts. The flush statement must scan a table, because PostgreSQL skips the report of a backend that has only commits to report. Before the last read, it stops the host, closes the worker pools and waits until no worker backend is left. PostgreSQL then holds complete counters. The driver counts its own polls and subtracts them from `commits`. Its connection sets `max_parallel_workers_per_gather=0` and `pg_stat_statements.track=none`, so one poll is one commit.
- Percentiles use the nearest-rank method. A p99 needs at least 1,000 samples in the `standard` profile. With fewer samples the column is blank.

## 7. Shared input

The generator is SplitMix64 with state `seed ^ (i * 0x9E3779B97F4A7C15)`, all arithmetic modulo 2^64. `next()` adds `0x9E3779B97F4A7C15` to the state and returns the mixed value.

- `random` payload of `n` bytes: take one `next()` for each character and use `ALPHABET[value & 63]`, where the alphabet is `A-Z a-z 0-9 - _`.
- `json` payload of `n` bytes: blocks of 16 characters. Blocks 0, 4, 8 and so on are drawn as above. All other blocks are the fixed text `"status":"open",`. `next()` is called only for drawn characters. Quotation marks are escaped by the serializer.
- `payload_checksum` is the first 16 hexadecimal digits of the SHA-256 of the UTF-8 bytes.
- `testdata/payloads.py` is the reference and `testdata/payloads.json` holds its vectors. Each driver checks them in `suite-probe`. A driver may embed a copy if a test proves that the files are equal.

## 8. Workloads

| Entry | Work of one run |
| --- | --- |
| `fork4`, `fork8` | `prepare`, K arms that are durable on their own and can run at the same time, join, `finalize`. Arm `a` returns `i * K + a`. The result is the sum plus K. |
| `branch-loop` | `validate` returns `10 * i`. A standard run then does 2 iterations of `process`. An escalated run does 3 iterations of `review`, then a child run with `audit` and `approve`. Each of these steps adds 1. |
| `saga-0` | `reserve`, `charge` and `fulfill` return `1000 + i`, `2000 + i` and `3000 + i`. A retry policy and a compensation are declared and not used. |
| `saga-retry` | The same. The first attempt of `charge` fails for retry runs. |
| `saga-compensate` | The same. `charge` fails for compensated runs, with a limit of one attempt. The engine then runs `release` once, which returns `-(1000 + i)`. |
| `sleep-timers` | `before` returns `i`, a durable sleep until the due time, `after` returns `i + 1`. |
| `signal-late` | `request` returns `i`, a durable wait, `apply` returns `i` plus the signal value `100 + i`. The signal goes out only after the run is parked. |
| `approval` | The same with the decision `{ id: "decision-<i>", approver: "reviewer-<i>", approved: true }`. `apply` checks it and returns `i + 1`. An engine that gives the decision to no handler must run `apply` only after an approval, and the census then checks the stored decision identity, approver and result. An engine that needs a UUID derives it from the name `decision-<i>`. |
| `signal-early` | The graph of `signal-late`. The signal goes out as soon as the start call returns. A refused signal is sent again with the same identity after `client_poll_ms`, and counted in `resends`. |
| `tx-admit-emit` | One transaction inserts an order with the amount `100 * i` and starts the run. The run does `process` and writes one outbox row with the order and the amount. Each arm has the same two tables: `bench_order(order_id integer primary key, amount integer, written_at timestamptz)` and `bench_outbox` with the same columns. `written_at` is `clock_timestamp()` in the insert. An arm that must keep an engine identity adds one column, and its note says so. |
| `noisy-neighbor` | One durable step that takes `handler_delay_ms` and returns `i`. The input of each run carries the payload of the profile, and the census checks the checksum of the stored input. One tenant holds a backlog. Ten quiet tenants send open-loop work. |
| `payload-io-matrix` | Three steps that each wait `handler_delay_ms` and carry the payload. The result is the last step number. |
| `run-search` | List the 50 newest finished runs of a tenant that has no live runs, while other tenants carry load. The history is copies of a real finished run with every row that the engine keeps for it, and the census compares the row count of each such table. `started` counts the live runs. `units` and `samples` count the pages. The costs are for each live run and include the pages. `work_verified` also needs the live load to fill the window. |
| `schedules` | Durable schedules start runs while live load runs. `started`, `units`, `samples` and the latency columns belong to the live load. `timer_lag` is the time from the due time of an occurrence to its recorded delivery. Every occurrence from the first to the last must be delivered once and have one finished run. The costs are for each live run and include the scheduled runs. |
| `crash-takeover` | `prepare`, `hold`, `finish` return `i`, `i + 1` and `i + 2`. In the first process `hold` does not return. The driver sends SIGKILL to the worker process when all runs are inside `hold`, and checks that the process ended by that signal while each run still had its lease. The engine server of `bifrost-server`, Restate and Inngest keeps running. In the next process `hold` takes `hold_ms`. A second worker is warm where the engine supports it. |
| `memo-write`, `memo-replay` | `turns` memoized sub-steps in one step. Turn `k` from 0 returns the `json` payload of `result_bytes` with the index `i * turns + k`. The run returns `turns`. In `memo-replay` the code after the last turn holds until SIGKILL, and the replay runs in a new process. |
| `agent-stream` | One durable step runs the agent step of the product over a mock model stream of `chunks` chunks, with `chunk_delay_ms` before each chunk. The reply is JSON that follows from the run index and the seed, with 16 payload bytes for each chunk. The census checks the stored reply and each streamed token. |
| `vector-search` | Nearest-neighbour search, unfiltered and filtered by category, one search at a time. Both clients use the same pool, transaction, statements and HNSW settings. The sessions set `enable_seqscan=off`, because the planner prefers an exact scan for a small filtered table. The exact top 10 comes from a full scan of the stored rows. The number of index scans must equal the number of searches. Each cell builds its own index, so two arms can have a different graph and a slightly different recall. The step barrier verdict means that the stored documents are committed and equal to the generator, and that the index with the settings of the cell served each search. |
| `forward-reply` | `prepare`, `hold` and `finish` run in cell B, and `hold` does not wait. Starts go to cell A, which forwards them and stores the replies. The latency ends when cell A stores the reply. |
| `escrow-transfer` | One signed borrow moves one unit from the ledger of cell B to the ledger of cell A. The latency ends when cell A stores the credit. The dispatch path does not use the units. `started`, `units` and `samples` are the number of transfers, which is the larger of `depth` and `min_samples`. |
| `drained-cutover` | `side_runs` runs in cell A, a drain, the move of the bucket, then `side_runs` starts in cell B, while other tenants load cell A. The sample is the time that these starts were held. `depth` is the number of moves, and one move begins each `1 / moves_per_s` seconds. `started` is `2 * side_runs * depth` plus `background_per_s * depth / moves_per_s` runs of the other tenants. The move uses an internal product call. A move carries no runs and no queue, so this is not a live migration. |
| `cell-crash` | SIGKILL ends the server and the worker of cell B while `depth` runs are inside `hold`. Cell A takes `depth` more starts while cell B is down. Thus `started` is `2 * depth * trials`, and `retries` and `re_executions` are `depth * trials`. `takeover_ms` includes the cold start of the new process and the step lease. |

The two cells are two processes and two databases on one PostgreSQL server and one host. These entries do not show scaling over hosts.

## 9. Ranking

- Compare two arms only in one topology bucket, one entry, one depth, one variant and one session.
- Pair the values by round and take the ratio. The interval is the widest trim of the sorted ratios that keeps at least 93.75% exact coverage.
- State a difference only if the interval excludes 1 and the median effect is at least `min_effect`. In all other cases print `no difference shown`.
- Publish only a session that `qualify.py --suites` accepts. The gate uses the profile of the measured commit, and the floors in `suite_schema.py` whatever that profile says: `FLOORS` for the rounds, the window, the effect and the samples of a p99, and `SAMPLE_FLOORS` for the workloads without a window.
- The gate also needs an unchanged host for all rounds: the same .NET runtimes, Node.js, kernel, container runtime, CPU count and memory. It needs at most 0.5 busy CPUs before each round and each block. The file of each block must have its recorded SHA-256 and hold exactly the rows that the driver wrote.
- If an arm of an open cell is `saturated` in a round, the pair has no ratio. The verdict then names the arm that did not sustain the load. A ranked arm that is alone in its bucket is named in the same way.
- A diagnostic arm can be a ranked arm with its store sized for the host, as `restate-go-wf-fork4-partitions4` is. If that arm gives another verdict than the ranked arm, the pair has no verdict, because the result depends on the setting and not on the engine. The row keeps its ratio and names the arm. An entry without such an arm does not test this, so its verdict holds for the vendor defaults only.
- `control` and `diagnostic` arms have no verdict. An engine that is alone in its bucket has no verdict. Inngest is alone in its bucket in each entry.
- Each verdict stands alone. Each report states the number of verdicts of the session and how many of them would be wrong by chance at 93.75% coverage if no real difference existed.
