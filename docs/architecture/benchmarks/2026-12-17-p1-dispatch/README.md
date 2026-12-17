# Seven-engine PostgreSQL dispatch qualification

16–17 December 2026 · Bifrost `5fb7d930e6bb` · [Protocol](../../../../verification/benchmarks/postgres-dispatch/README.md#full-seven-engine-qualification)

This local study measures throughput and delay under specific durability and queue settings. It includes Bifrost, DBOS, Restate, Inngest, Hangfire, TickerQ and Warp. Use the workload boundaries below when choosing a comparison. Concurrent experiments used disjoint CPU sets but shared the machine and physical disk. Several ranges are wide. Use an exclusive release host for marketing comparisons.

## Inngest

The self-hosted Inngest 1.57.0 server used Redis with append-only writes and `appendfsync always`, plus PostgreSQL history. Both stores and the Inngest server shared two logical CPUs. The Node.js producer and HTTP handler used two others. The SDK version was 4.28.0. The producer awaited batches of up to 100 events. The clock included submission and confirmation of durable success for every distinct measured run ID. The worker checked the stored return value and excluded warm-up events. PostgreSQL counters alone would omit Redis work, so the cost fields are empty.

| Submissions | Single handler jobs/s, median (range) | Three-step workflows/s, median (range) |
| ---: | ---: | ---: |
| 64 | 28.0 (22.9–76.1) | 24.1 (22.9–25.0) |
| 2,048 | 36.2 (32.7–133.6) | 36.1 (33.4–45.1) |
| 20,000 | 35.1 (33.5–35.7) | 35.1 (32.7–36.5) |

The paced driver used a three-second ramp followed by twenty seconds of arrivals at the target rate. Each latency starts at the job's original due time, including any delay submitting it. The last durable finish can occur well after arrivals stop. All 510,000 measured arrivals completed across fifteen cells. **All fifteen saturated.** The large percentiles measure accumulated backlog. They cannot predict single-request latency on an idle system.

| Offered jobs/s | Achieved jobs/s | Median completion delay | p99 completion delay |
| ---: | ---: | ---: | ---: |
| 100 | 34.97 | 28.08 s | 45.04 s |
| 1,000 | 35.81 | 368.02 s | 625.86 s |
| 4,000 | 33.14 | 1,437.99 s | 2,586.05 s |

Across the nine paced configurations at 4,000 arrivals/s, embedded Relaxed, Bifrost.Server, Restate and TickerQ kept up in all five rounds. FIFO and KeyedRelaxed saturated once each. DBOS, Hangfire and Inngest saturated every round. Compare the [per-round completion distributions](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/latency.csv) before choosing a load target.

## Timing boundaries

Values are medians across five rounds. The live rows include submission. Parked rows time release of prepared work. The three-step rows count distinct durable terminal successes. Each run has three logical steps. Differences in SDK, concurrency, storage, submission batching and control-plane placement matter. The [rounds](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/unified.csv) and [summary](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/summary.csv) include all depth, policy and concurrency variants.

| Workload | Engine | Rate per second at depth 20,000, median (range) |
| --- | --- | ---: |
| Live jobs | TickerQ live | 3,983.4 (3,519.8–4,223.0) |
| Live jobs | Inngest | 35.1 (33.5–35.7) |
| Backlog | Bifrost.Server | 8,359.8 (6,236.7–14,525.4) |
| Backlog | Restate .NET default | 6,222.4 (5,840.8–9,549.3) |
| Backlog | DBOS Go default | 4,110.4 (3,631.8–5,249.5) |
| Backlog | Warp dispatcher default | 1,183.6 (1,170.2–1,761.8) |
| Backlog | Hangfire default | 89.2 (84.1–169.7) |
| Backlog | TickerQ default | 87.4 (76.9–789.8) |
| Live workflows | Bifrost embedded | 1,183.9 (559.3–5,492.7) |
| Live workflows | Bifrost.Server | 1,854.0 (608.5–2,276.0) |
| Live workflows | Inngest | 35.1 (32.7–36.5) |
| Parked workflows | Restate .NET | 4,745.0 (2,659.3–5,120.2) |
| Parked workflows | Restate Go | 3,039.1 (2,710.5–3,344.2) |
| Parked workflows | DBOS Go | 1,477.9 (1,323.6–2,122.5) |

Bifrost missed the [existing throughput objectives](../PERFORMANCE.md#postgresql-dispatch-and-completed-workflows) on this machine. At 20,000 jobs the 128-lease hosted medians were 14,341 FIFO and 12,217 Relaxed jobs/s. Both workflow transports fell short of 2,500 workflows/s at 2,048 and 20,000 submissions. Both stayed under 5,000 WAL bytes per completed workflow at those depths. Historical results retain their original host and version.

## Reproduction and interruptions

Use the [source command](../../../../verification/benchmarks/postgres-dispatch/README.md#full-seven-engine-qualification) against the tested revision, then use the later qualification checker on the resulting directory. The host was a Core i9-13900K running Linux with Podman. Storage used logical CPUs 4 and 5, and workers used 6 and 7. Each pair shared a physical core. PostgreSQL 16.16 used fsync, synchronous commits and full-page writes. The random seed was 587. [Host settings and block order](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/host.json) include the original failures and replacement timings. [Engine versions](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/commits.txt) accompany the Node and image versions in the host file.

The initial driver exited during round three. We retained the interrupted files separately and reran that entire round with the same order. In the retained run, the combined TickerQ and Hangfire paced block timed out in rounds one and three. The Bifrost.Server paced block timed out in round one. We repeated those whole blocks on fresh stores using the same CPU assignments and binaries. The [paced rounds](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/latency.csv) and [paced summary](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/architecture/benchmarks/2026-12-17-p1-dispatch/latency-summary.csv) include the replacement blocks. They ran after the interleaved workload. The separately run baseline and standalone Inngest trials are excluded.

The check reproduced the five-round summary of 825 throughput observations and 135 paced observations. It recalculated the paced results from the per-job files. The large per-job files are in the separate raw evidence archive. Run the checker against the extracted `engines/bif-p1-qualification-recovered` directory.
