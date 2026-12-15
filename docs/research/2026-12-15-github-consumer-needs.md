# What workflow operators need from Bifrost

[See the expanded 500-account catalog and capability counts](2026-12-15-github-consumer-catalog.md)

15 December 2026 · [144 new GitHub accounts and questions (CSV)](2026-12-15-github-consumer-needs.csv) · [Original study](https://github.com/lvlup-sw/bifrost/blob/abc6892a8dd036a691963dd8332efb68fadb98b9/docs/research/2026-12-14-restate-consumer-needs.md) · [Earlier 30 accounts](https://github.com/lvlup-sw/bifrost/blob/abc6892a8dd036a691963dd8332efb68fadb98b9/docs/research/2026-12-14-bifrost-interview-candidates.csv)

**Start with a crash demonstration that counts writes in the receiving system.** A [Durable Functions user](https://github.com/Azure/azure-functions-durable-extension/issues/3323) reports duplicate records after shutdown. A [Hatchet user](https://github.com/hatchet-dev/hatchet/issues/5757) deliberately wants another call after a timeout. An [Inngest user](https://github.com/inngest/inngest/issues/5029) already tests worker death but wants the test fast enough for routine development. Together they suggest a useful question for Bifrost. Can a developer tell which work will repeat, choose when to repeat it and prove the outcome in CI?

Keep the original study's shared quota demo. Add a scheduled tenant and a batch producer to it. The strongest new benchmark opportunity is the cost of keeping queues ready between bursts.

## Product experiments in priority order

These are proposed acceptance tests against checkout `763c0ca6`. The linked Bifrost files are starting points. None of the experiments below was run for this study.

| Decision | Evidence and Bifrost starting point | What would change the decision |
| --- | --- | --- |
| 1. Make recovery understandable before adding more retry options | [Temporal reset boundary](https://github.com/temporalio/temporal/issues/13310#issuecomment-7602490163), [DBOS rewind](https://github.com/dbos-inc/dbos-transact-ts/issues/1489), [Bifrost review resolution tests](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ReviewResolution.cs) | Kill the worker after a receiver commits and before acknowledgment. Compare a receiver that deduplicates by key with one that cannot. Record attempts, distinct writes, review decisions and late callbacks. If an operator cannot distinguish a safe retry from an uncertain write, prototype that view first. |
| 2. Show which workload gets the next slot | [Temporal scheduled priority](https://github.com/temporalio/sdk-dotnet/issues/1064), [Hatchet batch limits](https://github.com/hatchet-dev/hatchet/issues/5808), [keyed schedule test](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Fairness.cs), [dispatch policy](../src/content/docs/guide/dispatch-policy.md) | Mix scheduled imports, manual requests and batches across two tenants. Saturate one credential. Chart actual outbound calls, per-key wait and progress on the other credential. If job starts diverge from call counts, test per-call metering before advertising provider compliance. |
| 3. Publish idle cost alongside throughput | [DBOS polling](https://github.com/dbos-inc/dbos-transact-py/issues/1016), [River limits](https://github.com/riverqueue/river/issues/1145), [current benchmark](../architecture/benchmarks/postgres-dispatch-comparison.md) | Compare 1, 12 and 24 idle queues, then send a burst. Record transactions, bytes, WAL per idle hour and p95 first-start delay. Hold worker count fixed when enabling limits. Try adaptive polling only if the fast queue can still start within a second. |
| 4. Test an upgrade with work in flight | [Temporal preflight](https://github.com/temporalio/temporal/issues/13901), [Restate registration](https://github.com/restatedev/restate/issues/5523), [Bifrost upgrade guide](../src/content/docs/guide/change-a-workflow.md) | Keep an approval open, roll out a new version and time unrelated starts. Verify the old run can finish and a removal check flags its dependency. Ask whether teams also need historical replay in CI. |
| 5. Decide whether agent clients need a resumable stream | [DBOS browser reconnect](https://github.com/dbos-inc/dbos-transact-ts/issues/1338), [Temporal .NET streaming](https://github.com/temporalio/sdk-dotnet/issues/803), [agent sample](../../samples/Bifrost.AgentFramework/README.md) | Disconnect midway through output. Compare returning the latest state with replaying each missing delta and joining the live feed. Build a cursor API only if consumers need the individual deltas. |

## First interviews

The CSV starts with 16 accounts that described a workload or evaluation. Five issues were open at collection. These are candidates for learning. Public authorship alone establishes neither interest in switching nor permission to send promotions.

| Start with | Context to acknowledge | Ask about |
| --- | --- | --- |
| [houdinisparks](https://github.com/hatchet-dev/hatchet/issues/5757) | They want a fresh call and wait after fixing an external system. | How to handle a late response to the first attempt |
| [setvik](https://github.com/inngest/inngest/issues/5029) | Two recovery cases dominate their Python suite. [Someone offered to work on it](https://github.com/inngest/inngest/issues/5029#issuecomment-7686783915). | How short a test lease can be while still exercising production behavior |
| [stormbo488](https://github.com/dbos-inc/dbos-transact-py/issues/1016#issuecomment-7748692678) | One queue needs roughly one-second starts. Others tolerate longer intervals. | Idle cost after tuning, by integration |
| [dm5991](https://github.com/riverqueue/river/issues/1145#issuecomment-3906068948) | A maintainer benchmarked the four-client configuration. | Where their workload still differs from the benchmark |
| [KassandraAlexandrou](https://github.com/Azure/azure-functions-durable-extension/issues/3565) | Several applications archive Dataverse data. | Which require independent scaling or isolation |

For closed reports, lead with what changed. The links below record why the original issue may be stale.

| Account | What to check before an interview |
| --- | --- |
| [marcus-sa](https://github.com/restatedev/restate/issues/5523#issuecomment-6214461781) | Confirmed the rollout fix worked. Learn which latency metric proved it. |
| [tomassapogsif](https://github.com/Arcenox-co/TickerQ/issues/881#issuecomment-6400004389) | The reply points to StageAsync in a release candidate. Ask whether they adopted it. |
| [RoboBurned](https://github.com/quartznet/quartznet/issues/4560#issuecomment-7603705513) | A reply describes per-trigger timeouts on main. Explore live updates. |
| [sabinayakc](https://github.com/dbos-inc/dbos-transact-ts/issues/1338#issuecomment-5317951317) | A linked change adds offset support. Ask about reconnect behavior in the browser. |
| [mark41nz](https://github.com/dbos-inc/dbos-transact-py/issues/806#issuecomment-5135995727) | The image pipeline was an evaluation. Find out which worker boundary mattered. |
| [landaiqing](https://github.com/dbos-inc/dbos-transact-golang/issues/350) | They evaluated moving agent execution off Temporal. Ask what they chose and whether a .NET worker is viable. |
| [nabeelio](https://github.com/hatchet-dev/hatchet/issues/5153#issuecomment-6072941328) | Storage placement complicated the measurements. Ask for the post-change baseline. |
| [Mivaweb](https://github.com/Azure/azure-functions-durable-extension/issues/3323#issuecomment-3889191732) | The discussion recommends idempotent activities. Ask what the destination could enforce. |
| [dssysolyatin](https://github.com/temporalio/temporal/issues/13310#issuecomment-7602490163) | Reset granularity was constrained. Explore how they retained the key. |
| [eugenelinau](https://github.com/temporalio/sdk-dotnet/issues/1064) | Check scheduled fairness on the version they now use. |
| [erayaraz](https://github.com/temporalio/temporal/issues/13901) | Ask how they test long-lived approval workflows today. |

### Example invitation for a feedback channel

> Hi, I work on Bifrost, a .NET workflow library. I read your Hatchet question about starting a fresh callback wait after a timeout. We're designing a recovery example and I'm curious how you handle an old callback arriving after the second request. Would you be open to comparing notes here or on a short call? A written answer would be helpful too.

Check the current thread and the author's preferred contact route first. Use a channel where they welcome project inquiries. Skip promotional replies on issue trackers. Ask before quoting anyone publicly. For adoption discussions, establish .NET and PostgreSQL fit first. For other stacks, ask for feedback on the behavior. No one was contacted.

## Sampling and reuse

The [benchmark](../architecture/benchmarks/postgres-dispatch-comparison.md), [competitive audit](2026-12-07-durable-execution-competitive-audit.md) and prior interviews set the initial scope. Adjacent projects cover schedulers, messaging, data pipelines and agents. These are different buying contexts.

- **20 product groups across 27 repositories contributed rows.** DBOS 20, Azure Durable Functions and Durable Task 16, Restate 11, Inngest 11, Temporal 10, TickerQ 9, Hatchet 8, Hangfire and Quartz.NET 7 each, River and Prefect 6 each, MassTransit and Dagster 5 each, Airflow, Trigger.dev and Workflow Core 4 each, Elsa, Microsoft Agent Framework and Orleans 3 each, Wolverine 2.
- **Warp was the 28th repository.** All 115 issues in the date search fell outside the eligibility filter. Treat [cancellation and retries](https://github.com/moberghr/warp/issues/477) and [finding affected jobs](https://github.com/moberghr/warp/issues/478) as contributor design prompts only.
- **One primary theme per row.** Recovery 29, deployment 20, operations 19, integration and timing 15 each, dispatch 13, performance and storage 12 each, testing 9. These counts reflect editorial selection and overlap across themes. They cannot estimate prevalence, market share or competitor reliability.
- **Snapshot.** 69 open and 75 closed. GitHub's completion flag alone does not prove a release or customer outcome. Workload marks the selected interview group. Research marks the other 128 reports, including isolated reproductions and proposals. Needs and questions are our interpretations. Author identity, employment, current use and purchase intent are unverified.

### Repeat the search

1. Take the distinct Repository values from the CSV and add `moberghr/warp`. For each, search GitHub issues with `repo:OWNER/NAME is:public is:issue created:2024-01-01..2026-12-15`. Use the REST search endpoint sorted by creation descending, 100 results per repository, plus Warp page two. For a refresh, advance the date window and page through new results. Split busy repositories by month when needed.
2. Keep nonempty reports from GitHub User accounts with author association NONE, FIRST_TIMER or FIRST_TIME_CONTRIBUTOR. The initial pool contained 1,471 reports before deduplication. Screen obvious automation, repeated handles and the original 30 handles case-insensitively. Contributor exclusion also loses legitimate consumers. Private feedback, discussions and comment-only authors are outside this pass.
3. Select concrete operational failures, integration decisions and requests that suggest a test. Prefer breadth across products and themes. Review opening reports and check replies for interview candidates. Record the direct issue, public profile, dates, state, one inferred need and a question. Keep separate records of distinct accounts only when the evidence supports them. The newest-first cap favors recent releases and misses older high-interest threads.
4. For the next pass, search high-comment issues and discussions for independent users describing the same constraints. Record comment permalinks and distinguish additional corroboration from new accounts. Recheck issue status before treating any report as unresolved.
