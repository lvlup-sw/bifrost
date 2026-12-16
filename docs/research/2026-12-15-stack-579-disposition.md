# Where the 500 consumer needs stand after P0

[All 500 decisions and source links](2026-12-15-stack-579-disposition.csv) · [Original assessment](2026-12-15-stack-579-assessment.md) · [P0 evidence](2026-12-15-stack-579-p0-followup.md) · [Epic #581](https://github.com/lvlup-sw/bifrost/issues/581)

**142 supported (28.4%), 221 partial (44.2%), 137 missing (27.4%).** Each entry represents a distinct GitHub account. These numbers describe the catalog from 41 repositories. They do not estimate market share or adoption intent.

The stack addresses all 42 selected needs. It moves 37 partial and five missing entries to supported, up 8.4 percentage points from 20%. Only those 42 received a fresh assessment. The other 458 retain their original ratings. The feature assessment separates deployment verification from the behavior Bifrost can express. Live AWS SQS and Kubernetes deployments remain unverified.

| Classification | Supported | Partial | Missing | Total |
| --- | ---: | ---: | ---: | ---: |
| Adoption candidate | 10 | 4 | 0 | 14 |
| Interview candidate | 56 | 74 | 17 | 147 |
| Product evidence | 76 | 143 | 120 | 339 |
| Total | 142 | 221 | 137 | 500 |

Of 228 explicit requests, 82 are supported, 92 partial and 54 missing. The other 272 needs came from problem reports. Repeated tests add no votes.

## Recommended next moves

1. **Demonstrate the ten supported adoption cases.** Start with the six newly covered producer cases (182, 363, 364, 392, 429, 430). Show the relevant test or sample and ask whether it fits the original workload. Check current context before contacting anyone.
2. **Validate the four remaining adoption cases.** Test HTTP startup during storage failure (96), pooled connection timeouts (124), connection growth under concurrent submissions (125) and short jobs under a large backlog (415).
3. **Prioritize the next 36 partial needs.** Rank by explicit requests. Deadlines and retries have eight requests from 12 accounts, graceful drain and recovery have seven from 15, and shared limits and ordering have six from nine. Recheck the overlap with P0 before starting implementation.
4. **Keep the wider backlog visible.** The [roadmap](2026-12-15-stack-579-roadmap.csv) also assigns 32 needs to validation, 47 to later features and 24 to discovery. Another 219 remain unscheduled. These groups and the 36 next needs account for all 358 gaps. The four adoption cases are already included.

## Reading the evidence

The CSV joins the [baseline](2026-12-15-stack-579-fit.csv) and [P0 coverage](2026-12-15-stack-579-p0-coverage.csv) by ID and source URL. The assessment basis identifies each row's evidence. Baseline links refer to the original stack. P0 test paths are relative to the repository root. The earlier reports record local development revisions. The published stack groups those changes into review layers on top of the merged #580 tree.
