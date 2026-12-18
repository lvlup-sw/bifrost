# What Bifrost covers across 500 GitHub accounts

The [catalogue](2026-12-17-consumer-needs.csv) records **260 supported, 125 partial and 115 missing** needs across 41 repositories. Each row links the developer's post to the assessment and its limits. The three rounds covered 160 distinct needs. The other 340 retain their original assessments.

| Round | Acceptance criteria | Supported | Partial | Missing | Original results |
| --- | --- | ---: | ---: | ---: | --- |
| Baseline | — | 100 | 258 | 142 | [Assessment](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-stack-579-assessment.md) |
| P0 | [42 producer, calendar and inspection cases](../plans/2026-12-15-stack-579-p0.md) | 142 | 221 | 137 | [Initial run](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-stack-579-p0-results.md) and [10 follow-ups](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-stack-579-p0-followup.md) |
| P1 | [68 retry, drain, ordering, delivery and performance cases](../plans/2026-12-15-stack-587-p1.md) | 210 | 155 | 135 | [Qualification at 5fb7d930](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-17-stack-587-p1-results.md) |
| P2 | [50 recovery, diagnostics and intervention cases](../plans/2026-12-17-stack-587-p2.md) | 260 | 125 | 115 | [First run](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-17-stack-587-p2-results.md) and [50-case repeat at 54e454eb](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-17-stack-587-p2-followup.md) |

Supported means an application can demonstrate the behavior within the stated scope. For example, Bifrost can skip overlapping polls while the application owns its queue client. We exercised ElasticMQ. Live AWS SQS and Kubernetes deployments remain unverified.

For case 313, earlier comparisons missed the dispatch throughput floor. The final pinned runs met the budgets with diagnostics both on and off at scales 70 and 700. The [paired measurements](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-17-stack-587-p2-followup.md#performance-history) include both run orders and earlier failures. The [seven-engine study](../architecture/benchmarks/2026-12-17-p1-dispatch/README.md) measured different workloads and missed some throughput targets.

## Where to focus next

Filter the catalogue to partial and missing rows, then group by capability and count distinct handles. The largest remaining groups are versioning and upgrades (21), history retention and cleanup (16), and SDK and transport interoperability (16).

The [study](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-github-consumer-catalog.md) selected one concrete need per GitHub account, including 228 requests and 272 problem reports. It favors recent, active English-language threads. The [interview prompts](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-github-consumer-catalog.csv) distinguish 14 adoption candidates, 147 interview candidates and 339 accounts with product evidence. A public post does not establish buying intent.

## Reproduce the assessments

The [verification guide](../../verification/consumer-needs/README.md) explains how to run the tests. The [prior ratings](2026-12-17-prior-ratings.csv) store only the fields needed to reconstruct earlier baselines. The [evidence archive](https://github.com/lvlup-sw/bifrost/tree/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/testing/evidence/) preserves the original ledgers, extracts and benchmark trials. Those results apply to the recorded revisions.

For deployment, follow the guides for [producers and schedules](../operations/p0-workflow-rollout.md), [worker drain and retries](../operations/p1-workflow-rollout.md), [recovery](../operations/p2-recovery.md), [diagnostics](../operations/p2-diagnostics.md) and [queue controls](../operations/p2-queues.md).
