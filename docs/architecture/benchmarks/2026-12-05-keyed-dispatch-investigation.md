# Why keyed dispatch differs from queue throughput

## Queue-only control

Six measured rounds after warm-up used a stable population of 4,096 elements, 16 CPQ stripes and 262,144 successful enqueue/dequeue pairs per case. Dedicated threads each inserted a random-priority item and removed an item. The exact BCL priority queue took a shared lock per operation. The CPQ used its own stripe locks. The third condition added a shared lock around each CPQ operation. Table entries are median millions of successful pairs per second.

| Threads | Locked PQ | CPQ | CPQ with outer lock | CPQ / locked PQ |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 25.49 | 14.29 | 11.98 | 0.56× |
| 4 | 12.11 | 13.77 | 6.03 | 1.14× |
| 16 | 6.16 | 11.23 | 2.60 | 1.82× |

At 16 threads, serializing CPQ operations cut throughput from 11.23 million to 2.60 million pairs/s. Even at four threads, directly accessing the CPQ was faster than the locked PQ, while placing a lock around the CPQ made it slower.

## Dispatcher rerun

Each case uses the [original 64-job workload and latency definitions](2026-12-05-keyed-dispatch.md). The in-memory dispatcher takes a pool lock to choose a key, reserve capacity and assign a worker. Exact reads the minimum of a sorted set. Relaxed samples sorted sets for the chosen key. A worker can run a handler concurrently with other handlers, but queue selection under this lock is serial.

The revised in-memory selector tracks occupied stripes and jumps directly to the next occupied stripe after two misses. It preserves the original sampled ranks and cyclic fallback. Queues with dependencies still check eligibility. PostgreSQL now aggregates active counts once per selection and returns the rows tied for the winning turn. A single pass finds the best eligible rank in each stripe. Each admission still locks the physical pool and checks whether the caller’s reservation won.

| Backend | Keys | Exact dispatches/s | Relaxed dispatches/s | Relaxed change vs exact | Exact p95 | Relaxed p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| In memory | 1 | 811,968 | 707,356 | -12.9% | 76.8 µs | 88.7 µs |
| In memory | 8 | 954,068 | 761,068 | -20.2% | 64.8 µs | 81.7 µs |
| PostgreSQL | 1 | 18.54 | 12.55 | -32.3% | 3.42 s | 5.08 s |
| PostgreSQL | 8 | 14.26 | 11.19 | -21.5% | 4.47 s | 5.68 s |

The outer-lock control isolates queue serialization. The burst benchmark also includes worker handoff, fairness and capacity bookkeeping. The PostgreSQL timings include commits and retries of individual reservations. Absolute rates across the two experiments have different units and timing boundaries. Before/after dispatcher runs were separate sessions on the same host. Exact and relaxed cases alternated within each session.

On a separate PostgreSQL 16 fixture with 64 pending jobs, eight keys and three active jobs, `EXPLAIN (ANALYZE, BUFFERS)` showed each of the old selector’s two correlated capacity subplans running 64 times. The new selector computed activity once. Rows returned fell from 64 to eight and shared buffer hits from 614 to 304. The individual plans took 0.51 ms and 0.57 ms respectively. The demonstrated saving here is in repeated work and rows transferred.

The remaining bottleneck is the serialized dispatch decision. Exploiting CPQ concurrency would require separating fair-turn and capacity reservations from independent queue operations, while keeping cancellation and dependency permits atomic. For PostgreSQL, a claim-next operation could return the winning reservation directly. In the rerun with one hot key, request-specific admission took 16.52 polls per relaxed grant and 10.45 per exact grant.

## Reproduce

Use the environment and command from the [original benchmark](2026-12-05-keyed-dispatch.md). Run the same executable again with the filter `/*/*/KeyedDispatchBenchmark/MeasureQueueContention` for the queue-only control. It writes a second file with the suffix `.queue.csv`.

[Queue-control rounds](2026-12-05-keyed-queue-control.csv) · [Dispatcher rounds](2026-12-05-keyed-dispatch-rerun.csv)
