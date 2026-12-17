# P1 qualification and the 500-developer disposition

17 December 2026 · [Plan](../plans/2026-12-15-stack-587-p1.md) · [68 test results](../testing/evidence/p1-587/p1-ledger.csv) · [500 developer assessments](../testing/evidence/p1-587/disposition.csv) · [P0 baseline](2026-12-15-stack-579-disposition.md)

All 68 named acceptance tests passed against one product revision above [the evidence layer of stack #587](https://github.com/lvlup-sw/bifrost/pull/586). This advances 66 previously partial needs and two missing needs, IDs 137 and 170. The other 432 assessments are unchanged. Each account contributes one row. A supported assessment describes a demonstrated capability within the stated boundary. It does not establish adoption, endorsement or a vendor certification.

| Classification | Supported | Partial | Missing | Total |
| --- | ---: | ---: | ---: | ---: |
| Adoption candidate | 14 | 0 | 0 | 14 |
| Interview candidate | 91 | 39 | 17 | 147 |
| Product evidence | 105 | 116 | 118 | 339 |
| **All accounts** | **210** | **155** | **135** | **500** |

Of 228 explicit requests, 107 are supported, 67 partial and 54 missing. Of 272 reported needs, 103 are supported, 88 partial and 81 missing. The 68 cases comprise 25 requests and 43 reports, including four adoption candidates, 35 interview candidates and 29 product evidence accounts.

## What changed

- **Deadlines and retries** cover twelve requests. The client spends one absolute budget across keyed starts and safe attachment. An expired call can leave a committed run, which the caller should reconcile by its key. Cron and group policies preserve the resolved attempt settings. Delayed children inherit the parent cutoff. Batches can reserve dispatch time ahead of the earliest member deadline.
- **Drain and recovery** cover fifteen requests. Readiness drops before launch stops. Active work keeps its lease within the grace period. A stale generation cannot record a result after takeover. Operators can pause recovery, replace a failed activity, reconcile a dead letter and reject an obsolete callback. Termination of arbitrary in-process code remains outside the host's control.
- **Shared limits and ordering** cover nine requests. A single PostgreSQL authority charges all applicable provider resources at once. Partition ownership survives a parked run. Strict lanes require a receiver checkpoint in the same transaction as the effect. A peer stream requires an unpooled session and a receiver fence.
- **Delivery safety** covers eleven requests. A stable command key shares outcomes across duplicate callers. A provider can commit after the caller loses the reply. Require receiver deduplication or authoritative lookup to reconcile that case. If neither is available, preserve it for review. The library cannot guarantee exactly one external write at an arbitrary receiver.
- **Storage and latency** cover twenty-one requests. The new controls bound concurrent writers and expose acquisition, connection, execution and commit costs. The measurements below record what happened under the tested load.

The [sample](../../samples/provider-recovery/README.md) exercises two tenants, ordered batches, a delayed child, an HTTP 429 and a provider write whose response is lost during drain. A second host recovers the result by authenticated lookup. The test observed five charged attempts and four logical writes. The [rollout and rollback guide](../operations/p1-workflow-rollout.md) covers the migrations, compatible readers and writers, fencing and recovery steps.

## What the comparisons show

Each timed acceptance study used six pairs, three in each order. For regression gates the verifier checks the paired median and each order separately. The typical limits were 5% throughput loss and 10% growth in p95, SQL or WAL, subject to the individual test's bounds. Values below summarize the individual arms. A ratio of arm medians can differ from the median of paired ratios.

| ID | Observed result |
| --- | --- |
| 127 | With no jobs, median SQL calls/min went from 238.8 to 239.2 and WAL bytes/min from 6,383 to 6,394. At one job/min, calls/job went from 221.0 to 221.4 and WAL bytes/job from 7,896 to 7,908. The control database had no matching work. |
| 128 | At 100,000 EF activity inserts the median round-trip count fell from 100,000 to 391. An injected failure rolled the batch back. |
| 129 | At the same cleanup batch size, median p95 was 8.63 ms with 10,000 rows and 7.81 ms with one million. The indexed plan preserved unsettled rows. |
| 132, 420 | With separate physical cores, notifications reduced idle SQL calls by 92.5% for one store and 91.8% for twenty. Notification p95 was 33.1 and 231.9 ms respectively. The slowest dropped notification recovered in 690 ms against a one-second bound. |
| 137 | Statistics preparation reduced median first grant from 3.96 to 3.63 ms. Subsequent p95 increased from 0.83 to 1.38 ms. The acceptance check covers the first indexed grant on a newly loaded store. Run preparation under a maintenance role if the workload role cannot analyze. |
| 140 | Twelve 30-minute runs at 100/s settled 2.16 million jobs. At six pairs the median SQL calls per completion were 0.602 for both builds and WAL was 904 versus 905 bytes. Store CPU was 0.952 versus 0.838 ms/job and worker CPU 0.239 versus 0.208 ms/job. The backlog and pool checks passed. |
| 415 | All 2.16 million jobs settled at depths 10,000 and 50,000 with 5, 20 and 50 ms handlers. The lowest throughput ratio by order was 0.9905× baseline. The highest p95 ratio by order was 1.010×. |
| 416 | Median scheduled tick p95 was 8.37 ms without the onboarding flood and 8.07 ms during it. The worst loaded p95 was 8.90 ms. The schedule had a reserved lane. |
| 417 | With four clients, a cap of eight changed throughput from 105.7 to 104.6 jobs/s. A cap of two limited concurrency to two and throughput to 43.7 jobs/s. Every client finished at least 152 of 720 jobs in every capped trial. |
| 418 | Across two active hosts, median start p95 was 4.35 ms without registration and 4.43 ms with registration. The worse order measured 1.010× control against the 1.20 limit. Both hosts kept their pinned deployment. |
| 422 | Trace capture p95 medians were 2.00, 4.48 and 17.58 ms for 1 KiB, 64 KiB and 1 MiB. The worst order-specific p95 ratio was 1.028×. All sizes passed bounded retrieval, byte equality, redaction, SQL and WAL checks. |
| 424 | Across twelve bursts of fifty starts, median round trips fell from 3,026 to 162.5. Median burst time fell from 45.9 to 27.8 ms. Each item kept its own receipt. |

## Verification and limitations

The ledger is keyed to the last product revision, `5fb7d930e6bbfca66e341f10d4feb0176e22a694`. Later commits changed test fixtures, reporting and documentation. The [verifier](../../verification/consumer-needs/README.md) matches discovery and execution against the original issue links and rejects missing, skipped, duplicate and stale results. The checked-in TRX extracts omit host and console information. The original files and compressed job-level traces are in the separate local archive. The [seven-engine qualification](../architecture/benchmarks/2026-12-17-p1-dispatch/README.md) has its own workloads and success conditions.

**First failures are part of the evidence.** Earlier trials overlapped other local disk activity. The first backlog comparison missed its throughput limit in one ordering. The 5 ms, 10,000-job trial later showed 0.929× baseline in one order. Registration p95 reached 1.237× control in one order. One onboarding pair reached 111 ms. Trace capture saw a 17% p95 increase at 64 KiB in one order. Earlier sparse-load comparisons had 13.5% and 14.5% higher paired p95. A twenty-store run on an earlier build reached 277 ms. For 415, 416, 418 and 422 the final confirmation ran after the comparison workloads stopped, with PostgreSQL on CPUs 20–21 and the worker on 22–23. The final runs retain the original numerical gates. Treat these variations as a reason to qualify on the deployment's own hardware. Do not promise the observed latency for other installations.

**Suite coverage.** The complete durable project at `9d411104` recorded 978 passes, 28 conditional skips and no failures, both with two parallel tests and in the source CI run. Both prior P0 timeouts passed in the full suite. A previous warehouse test started its peer during a two-second cooldown. The revised fixture starts it first and checks the same deadline. The full server suite passed 81 tests with PostgreSQL isolated after two shared-instance HOT-ratio failures. The generator suite passed 486 after adding the missing portable batch deadline example. Architecture, core, services, transport and server SDK recorded 60, 435, 259, 68 and 10 passes respectively.

The migration rehearsal, API build, contract regeneration, schema diff, package probes, fast gates and source CI passed. P0 passed 42/42, including twenty operations benchmark executions at two scales. Median paired dispatch losses were −0.27% and −1.73%. Negative values indicate a small observed gain. The checks demonstrate scheduling compatibility and process-level shutdown behavior. They do not certify managed AWS SQS or a Kubernetes distribution.

## Evidence package

Use the [manifest and verifier](../../verification/consumer-needs/README.md) to repeat a run. The local archive `p1-587-evidence.tar.gz` contains 2,890 files plus an internal SHA-256 list. It includes prior failures and raw trials as well as the selected runs. Verify the extracted directory with `sha256sum -c sha256.txt`. Keep the original TRX files local because they include machine-specific paths and console output. The [ledger](../testing/evidence/p1-587/p1-ledger.csv) links to the public extracts and paired reports relative to its own directory. Its test source paths are relative to the repository root at the tested revision.

Archive SHA-256 is `ff80ad393ac2d2dbd7f0852ad67e08eba504d89634d406fc679aabcfcf320fba`.
