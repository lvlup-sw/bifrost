# Bifrost consumer needs from Restate, DBOS and Inngest

[See the assessment of all 30 requests against main at 763c0ca6](2026-12-14-bifrost-main-consumer-fit.md)

[30 interview candidates and their requests](2026-12-14-bifrost-interview-candidates.md) · [CSV for outreach planning](2026-12-14-bifrost-interview-candidates.csv) · [Cross-project findings](#what-dbos-and-inngest-add)

14 December 2026 · Bifrost checkout `fb86d4c5` · Qualitative product research

**Lead with a working .NET example that protects one external API across multiple jobs.** A team evaluating an [Aspire agent platform][4763] described SDK availability as a blocker. A separate [production user][warehouse] already runs with concurrency limits and still writes scheduling code to meet a supplier's two-request-per-second quota. Bifrost can demonstrate both hosting and shared job quotas today. These are two different prospects. Combining their needs in one demonstration is a product hypothesis.

**The first feature worth prototyping is an operator view by dependency.** It answers a question asked by both the [original evaluator][3291] and the [production user][warehouse]. Why is work waiting, what else is consuming this limit, and when could the next job start? The first runtime question to investigate is how often one job makes several independently metered calls.

## How to read the evidence

I read the posts and comments in [#1677][1677] and [#3291][3291], followed related threads and searched public GitHub issues across Restate, DBOS and Inngest for .NET, rate limits, concurrency and related user feedback. The catalog cites 32 threads across the Restate ecosystem (14 including one community SDK issue), DBOS Python, TypeScript and Go (9), and Inngest core and JavaScript (9). It uses public posts through the date above. Private conversations linked from issues were outside the sample.

- **Repeated** means at least two distinct participants described the need. **Single** means one firsthand account or request. **Indirect** means a maintainer proposal, relayed feedback or implementation example. Multiple comments by one author count once per need. These labels describe evidence for the problem. The proposed tests are ours.
- GitHub selects for people who hit friction. Reactions, offers to contribute and software releases do not establish customer counts, market size or willingness to pay. Comparisons with Inngest, MassTransit, Temporal, Hangfire and Azure reflect individual evaluations.
- **Show** means a relevant capability appears in the checkout. **Extend** means there is a narrower mechanism. **Explore** means I did not find a matching end-to-end path in the reviewed surfaces. These are source and documentation checks, without runtime certification. Follow the local links for scope.

### What changed during the discussions

The [June 2024 SDK request][1677] led to a [community implementation][sdk] and an [October 2026 update][sdkupdate] reporting protocol and server compatibility tests. In May a [maintainer][support] cited maintenance cost when discussing official backing. The adoption question now includes who keeps an integration working across upgrades.

The [May 2025 flow-control request][3291] combined concurrency, time-based limits and visibility. A [July 2026 reply][release] announced concurrency in 1.7. The [December follow-up][warehouse] described the remaining production problem. These dates matter when using the threads for positioning. They do not establish a current competitor feature matrix.

## .NET adoption and deployment

| Consumer need and evidence | Bifrost fit | What to demonstrate or learn |
| --- | --- | --- |
| **1. A maintained C# path. Repeated.** An [SDK requester][1677], a [Knative user concerned about protocol changes][knative] and an [agent-platform evaluator][4763] want confidence they can keep deploying. | **Show** the [NuGet packages](../../README.md), [versioned handler registration](../src/content/docs/guide/server.md) and [upgrade procedure](../src/content/docs/guide/change-a-workflow.md). | Publish tested server, worker and framework combinations. Ask which compatibility guarantees a team needs before adoption. |
| **2. Add durable work to an ASP.NET Core app. Single.** The [Aspire evaluator][4763] wants DI, hosted workers, familiar async handlers and a small operational footprint. A [second team][redis] built a Redis limiter while evaluating self-hosting. | **Show** [embedded PostgreSQL](../src/content/docs/reference/configuration.md) and [Aspire with HTTP/2 workers](../src/content/docs/guide/server.md). | Let a developer start in an existing app, stop it mid-run and retrieve the result after restart. Record setup time and each extra process required. |
| **3. Stateful agent conversations. Single.** [One evaluation][4763] is a .NET 10 agent platform. The [actor-model preference][knative] comes from another user. | **Show** the [Agent Framework sample](../../samples/Bifrost.AgentFramework/README.md) with serialized session turns and a signal wait. It uses a scripted model. | Run two sessions concurrently, send a second message to the busy one and resume after a customer response. Ask whether session ordering suffices or they need arbitrary addressable actors. |
| **4. Mixed-language document processing. Single.** A [C#, TypeScript and Kotlin developer][pdf] describes a prior PDF pipeline slowed by state persistence and caching. | **Extend** the [C# and TypeScript wire contracts](../../contracts/README.md) and [HTTP worker interface](../src/content/docs/guide/server.md). Generated types alone do not prove worker parity. | Start an export from TypeScript and collect its C# result. Measure database writes, payload sizes and tail latency with real documents. Ask whether Kotlin must host work or only submit it. |
| **5. Scale-to-zero event handlers. Single.** A [Knative and NativeAOT user][knative] wants scheduling and event queues. The [SDK author's Lambda adapter][sdk] is an implementation example. | **Explore** NativeAOT deployment of a [remote handler](../../src/Bifrost.Server.Sdk/README.md). | Publish a trimmed handler, test discovery after a cold start and recover a lost response. Check whether inbound HTTP/2 is viable on the target host. |
| **6. Older clients. Single per environment.** [#4763][4763] asks for .NET 8/9 compatibility. A [Unity developer][160] asks for .NET Standard 2.1, Mono and separate hosting. | **Explore** beyond the [.NET 10/11 baseline](../../README.md). | First try submission and status reads from an older client. Ask whether the legacy process has to execute handlers before expanding runtime support. |

Warehouse, manufacturing and ERP systems appear as examples in [#4763][4763]. Only the agent platform is described there as an active evaluation. Treat the other sectors as interview leads.

## Protecting shared dependencies

A concurrency cap bounds simultaneous work. A rate bounds starts over time. At 150 ms per call, one continuously busy worker can start six or more calls a second. The [warehouse API][warehouse] allows two. Bifrost's [named quota](../../src/Bifrost.Durable/README.md#named-dependency-quotas) uses a token bucket. Its burst size controls accumulated credit. Verify the provider's precise window and retry rules before promising compliance.

| Consumer need and evidence | Bifrost fit | What to demonstrate or learn |
| --- | --- | --- |
| **7. Set concurrency and rate together. Repeated.** [Stripe and GPT examples][3291] and the [warehouse report][warehouse] describe different constraints. | **Show** supervised routes with `DurableDependencyQuota` setting `MaximumConcurrent`, `StartsPerSecond` and `Burst`. [Quota administration test](../../tests/Bifrost.Durable.Tests/DependencyQuotaAdministrationTests.cs) | Compare fast and slow calls with the same configuration. Measure actual request timestamps separately from job launches. |
| **8. Share one allowance across callers. Repeated.** A [common service][shared] supports many workflows. The [warehouse user][warehouse] explicitly rejects separate per-function budgets. | **Show** one named dependency across jobs, tenants and pools in one workflow document store. [Input binding](../../src/Bifrost.Durable/Workflow/DurableDependencyBinding.cs) selects enrolled resources. | Send two job types through one provider account and a third through another. Check aggregate usage and independent progress. Ask whether dynamic wildcard rules are needed. |
| **9. Defer accepted work. Repeated.** [One commenter][shape] and a [production user][warehouse] want delayed starts when credit runs out. | **Show** [eligibility, bounded admission and retry rules](../src/content/docs/guide/dispatch-policy.md). A full queue can reject new work and accepted jobs can expire. | Follow accepted receipts through saturation and recovery. Report rejected submissions and expired jobs separately. |
| **10. Preserve credit through failover. Single.** The [production user][warehouse] asks whether leadership changes create a fresh burst. | **Show** the [installed-worker test](../../tests/installed-durable-worker/NamedDependencies.cs) for database-time refill and host restart. PostgreSQL failover is a separate test. | Exhaust credit, replace a dispatcher and then separately fail over the database. Check for an extra burst, duplicate launches and leaked permits. |
| **11. Meter each external operation. Repeated.** [#5060][5060] describes fan-out to different dependencies and the cost of splitting services. [#3291][warehouse] asks about three requests in one handler. | **Extend** job-level quotas. The [remote RunAsync overloads](../../src/Bifrost.Server.Sdk/HandlerAttemptContext.cs) memoize steps without accepting a quota key. | Compare separate jobs with inline per-call acquisition. Count each real outbound attempt, skip memo hits, and check that an unrelated database call can proceed. |
| **12. Honor provider backoff across jobs. Single.** A [warehouse user][warehouse] wants one Retry-After response to close a key until a timestamp. [#3589][3589] raises recovery from an excessive delay. | **Extend** [individual launch deferral](../../tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs) to a shared pause. | Have one worker receive a 429. Check that siblings sharing the credential wait across restart, another credential progresses and an audited override still respects rate limits. |
| **13. Release capacity while waiting. Indirect.** [Suspension tests][6213] describe idle calls consuming scarce slots. | **Show** [parked dependency policies](../../src/Bifrost.Durable/README.md#named-dependency-quotas). Retaining a provider permit and releasing a worker are separate decisions. | Compare a remote render still consuming provider capacity with an idle callback wait. Verify reacquisition before the next observation. |
| **14. Protect a deployment shared by several services. Indirect.** [#2760][2760] separates engine and target overload. [#4548][4548] highlights old versions blocking new work. | **Extend** [pool controls](../src/content/docs/guide/dispatch-policy.md) where physical capacity follows a deployment across pools. | Saturate an old deployment during rollout. Check whether jobs eligible for the new deployment keep moving. |
| **15. Batch small events by key, size and age. Repeated.** [A batching request][batch] and [a follow-up][warehouse] align with [relayed Kafka feedback][974]. | **Explore** application-level aggregation. [Grouped database commits](../src/content/docs/guide/dispatch-policy.md) still deliver individual jobs. | Flush a busy key at maximum size and a quiet key on timeout. Crash during flush and account for each input, including partial failures. |

## Operating long-running work

| Consumer need and evidence | Bifrost fit | What to demonstrate or learn |
| --- | --- | --- |
| **16. Explain a backlog by limit key. Repeated.** [The evaluator][3291] wants queued, running and retrying counts. [The operator][warehouse] adds the blocking rule and next start. [#4454][4454] also discusses time spent throttled. | **Extend** [receipt history and pool demand](../../src/Bifrost.Durable/README.md#named-dependency-quotas) and [Inspector](../../src/Bifrost.Inspector/README.md) with a dependency-wide query. | Show effective policy, permits in use, oldest wait, counts, reason and earliest possible refill. Mark permit release time unknown when it depends on running work. Restrict cross-tenant detail to authorized operators. |
| **17. Run calendar-based syncs without drift. Repeated.** Users describe [periodic imports][sync], [daylight saving changes][dst], [dynamic schedules][dynamic] and [replacing Airflow][airflow]. | **Show** [time zones and missed occurrences](../../src/Bifrost/Services/ScheduleDefinition.cs) and [calendar operations](../../contracts/ScheduleOperatorRules.cs). | Demonstrate a daily tenant sync across clock changes and downtime. Check whether registering predefined generations meets the request for arbitrary schedules created at runtime. |
| **18. Intervene without resubmitting. Indirect.** [#4111][4111] asks to accelerate a scheduled invocation. [#3589][3589] concerns a delayed retry. | **Extend** the [schedule trigger](../../contracts/ScheduleOperatorRules.cs). Triggering an occurrence may create distinct work. | Confirm whether the user wants an extra run or to advance an existing one. Test duplicate operator clicks and preservation of the original identity. |
| **19. Know when old code can be removed. Single.** [#1958][1958] describes risky deployment deletion. A [.NET user][pdf] also cites versioning as a selection criterion. | **Show** the [run census and retained graphs](../src/content/docs/guide/change-a-workflow.md#drain-the-old-graph). The census covers workflow activations. | Hold an approval open across an upgrade. Have CI flag the pinned version until it drains. Check other jobs and deployment references before deleting infrastructure. |

## What DBOS and Inngest add

**The strongest cross-project evidence is for sharing provider limits.** The [Restate warehouse operator][warehouse] and [Inngest integrator][i3701] both need multiple handlers to draw on the same budget. The latter also wants room for interactive requests during scheduled imports and [submitted a change][i3701.3]. A [DBOS report][p586] relays a request to tune API capacity dynamically. For needs 7–9, demonstrate a policy change under load in one store. Ask whether accounts must share credit across separate databases.

**Keep the endpoint visible.** A [multi-provider sync team][j1729] centralized throttling but wanted endpoint names in the UI. They [closed the request after finding wildcard triggers][j1729.2]. An [Inngest UI report][i3186] describes waiting jobs shown as running. For need 16, group by dependency and let operators drill down to endpoint and state. For callers, distinguish submission from execution as in need 27.

**The .NET signal is concentrated.** The author of [Restate #4763][4763] also requested [embedded C# with PostgreSQL in DBOS][p754] and [asked about a smaller cross-language client][p754.5]. This is one evaluator pursuing alternatives. Ask what they eventually chose and whether the licensing concerns they raised affect Bifrost adoption. No comparable firsthand Inngest .NET request surfaced in this search.

| Consumer need and evidence | Bifrost fit | What to demonstrate or learn |
| --- | --- | --- |
| **20. Apply several limits to one operation. Single plus indirect.** An [Inngest developer][i2493] chained jobs to enforce Google user and project rates. [DBOS][p896] relays independent user and model concurrency limits. | **Extend** [fairness keys](../src/content/docs/guide/dispatch-policy.md) and a [selected dependency](../../src/Bifrost.Durable/Workflow/DurableDependencyBinding.cs). Per-user concurrency alone cannot meter a per-user rate. | Exhaust the project budget and verify that waiting jobs preserve their user credit. Reverse the test with one busy user. |
| **21. Borrow idle capacity. Single.** An [Inngest production report][i4345] describes over 400 queued runs while roughly 200–300 of 550 slots were occupied. | **Explore** minimum shares and elastic ceilings beyond [key rotation and caps](../src/content/docs/guide/dispatch-policy.md). Rate burst tokens govern starts, not guaranteed slots. | Let one workspace borrow idle slots, then reintroduce competitors. Measure how soon they recover their share without exceeding hard provider limits. |
| **22. Prevent schedule overlap. Single.** A [DBOS scheduler user][p718] added a parent workflow to deduplicate ticks under a shared limit. | **Extend** [keyed concurrency](../src/content/docs/guide/dispatch-policy.md) with explicit overlap behavior. Serial execution can still accumulate stale ticks. | Run a ten-minute import every minute. Compare skipping, keeping one pending run and processing all ticks. |
| **23. Bound catch-up after downtime. Single.** A [self-hosted Inngest user][i5217] reported about 1,100 executions in 4.5 minutes after an 18-hour outage. | **Show** [Skip, Coalesce and Replay with a replay limit](../../src/Bifrost/Services/ScheduleDefinition.cs). Missed ticks and overlap during normal operation are different decisions. | Restart after a simulated outage and count provider calls under each policy. Verify the next regular tick still fires. |
| **24. Respect worker memory per step. Single.** An [Inngest user][i4179] wants to place roughly 100 MB steps on 512 MB workers without overloading any one machine. | **Explore** resource-aware placement beyond [pool-level worker scaling](../../src/Bifrost.Durable/README.md#named-dependency-quotas). | Mix heavy and light tasks on different worker sizes. Check peak memory per machine and whether light work still progresses. |
| **25. Refill a dynamic graph as each child completes. Single.** A [DBOS Go evaluator][g580] needs a durable wait for the first completed child. | **Explore** beyond the documented [fixed fork and join](../src/content/docs/guide/parallel.md). | With two slots and one slow child, start the fast child's successor immediately. Crash after completion and verify one successor launch on recovery. |
| **26. Start idle chat work quickly. Single.** A [DBOS TypeScript team][t1465] measured polling latency and [reported pre-launch tradeoffs][t1465.2] from notifying every listener. | **Show** [durable admission wakes and fallback polling](../src/content/docs/guide/dispatch-policy.md). Measure full message-to-handler latency. | Compare idle p95, database statements and busy throughput as workers increase. Separate first-message latency from sustained throughput. |
| **27. Tell the sender what was accepted. Single.** An [Inngest caller][i2226] received an event ID and could not tell if a rate-limited run would follow. | **Show** [receipt recovery](../../tests/bifrost-one-job-smoke/Program.cs) and [run lookup](../src/content/docs/guide/workflow-consumption.md) for direct submissions. | Trace full-queue rejection, acceptance, delayed start and expiration. Check which states callers can distinguish without operator access. |
| **28. Deduplicate across partitions. Single.** A [DBOS user][t1350] wants consistent queue-wide duplicate detection from local and remote clients. | **Explore** beyond [retrying with a stable delivery key](../../src/Bifrost.Durable/README.md). Verify the identity scope before claiming parity. | Submit the same business event under two keys through different clients. Define the deduplication lifetime and preserve tenant isolation. |
| **29. Stop retrying permanent failures. Single.** A [DBOS developer][t1243] wants steps to distinguish transient errors from permanent ones. | **Show** [NonRetryableJobException](../../src/Bifrost/Execution/NonRetryableJobException.cs) with the [in-process durable launcher](../../src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs). | Compare a validation failure and a timeout under the same retry policy. Verify remote worker behavior separately. |
| **30. Preserve event order under serialization. Single plus test evidence.** An [Inngest user][i3050] expected submission order at concurrency one. A [DBOS report][p966] found timestamp ties [during testing][p966.2]. | **Show** [FIFO among eligible jobs](../src/content/docs/guide/dispatch-policy.md). End-to-end producer order also depends on ingress, delays and retries. | Send a burst with sequence numbers and a delayed first event. Compare producer, admission and start order. |

## Recommended validation order

1. **Publish a warehouse sync walkthrough.** Use two supervised jobs sharing one quota in PostgreSQL, each making one external request per launch. Set concurrency to 2, refill to 2 starts/s and burst to 1. Include a second key, slow responses and a restart. Show request traces, queue age and final receipts. This tests needs 7–10 and 17 with existing mechanisms.
2. **Test the operator view with an incident.** Give an operator a slow provider, a depleted rate bucket and a saturated tenant. Ask them to identify which constraint applies to one waiting job without reading SQL. Measure time to diagnosis and wrong interventions. Start with a read-only query that can serve a CLI or Inspector.
3. **Interview teams before changing execution semantics.** Ask for a trace of the last quota incident. How many provider requests occurred per job, which callers shared credentials, and did the provider count retries or tokens? If one launch routinely makes several calls, prioritize need 11. If a single 429 causes many sibling failures, prioritize need 12.
4. **Run a separate .NET onboarding study.** Give an Aspire team the [agent sample](../../samples/Bifrost.AgentFramework/README.md) and a worker upgrade. Record first successful run, recovery after disconnect and the point where support or compatibility becomes a blocker. Defer new language runtimes and legacy hosting until a client-only integration fails a concrete use case.

[i3701]: https://github.com/inngest/inngest/issues/3701
[i3701.3]: https://github.com/inngest/inngest/issues/3701#issuecomment-4702952672
[p586]: https://github.com/dbos-inc/dbos-transact-py/issues/586
[j1729]: https://github.com/inngest/inngest-js/issues/1729
[j1729.2]: https://github.com/inngest/inngest-js/issues/1729#issuecomment-5740705673
[i3186]: https://github.com/inngest/inngest/issues/3186
[p754]: https://github.com/dbos-inc/dbos-transact-py/issues/754
[p754.5]: https://github.com/dbos-inc/dbos-transact-py/issues/754#issuecomment-5741297184
[i2493]: https://github.com/inngest/inngest/issues/2493
[p896]: https://github.com/dbos-inc/dbos-transact-py/issues/896
[i4345]: https://github.com/inngest/inngest/issues/4345
[p718]: https://github.com/dbos-inc/dbos-transact-py/issues/718
[i5217]: https://github.com/inngest/inngest/issues/5217
[i4179]: https://github.com/inngest/inngest/issues/4179
[g580]: https://github.com/dbos-inc/dbos-transact-golang/issues/580
[t1465]: https://github.com/dbos-inc/dbos-transact-ts/issues/1465
[t1465.2]: https://github.com/dbos-inc/dbos-transact-ts/issues/1465#issuecomment-7306333655
[i2226]: https://github.com/inngest/inngest/issues/2226
[t1350]: https://github.com/dbos-inc/dbos-transact-ts/issues/1350
[t1243]: https://github.com/dbos-inc/dbos-transact-ts/issues/1243
[i3050]: https://github.com/inngest/inngest/issues/3050
[p966]: https://github.com/dbos-inc/dbos-transact-py/issues/966
[p966.2]: https://github.com/dbos-inc/dbos-transact-py/issues/966#issuecomment-7026957219
[sync]: https://github.com/restatedev/restate/issues/12#issuecomment-2624825082
[dst]: https://github.com/restatedev/restate/issues/12#issuecomment-2840973144
[dynamic]: https://github.com/restatedev/restate/issues/12#issuecomment-2845055550
[airflow]: https://github.com/restatedev/restate/issues/12#issuecomment-2866923871
[160]: https://github.com/BeshoyHindy/restate-sdk-dotnet/issues/160
[974]: https://github.com/restatedev/restate/issues/974
[1677]: https://github.com/restatedev/restate/issues/1677
[sdk]: https://github.com/restatedev/restate/issues/1677#issuecomment-3881713111
[sdkupdate]: https://github.com/restatedev/restate/issues/1677#issuecomment-6397444595
[knative]: https://github.com/restatedev/restate/issues/1677#issuecomment-4532772785
[pdf]: https://github.com/restatedev/restate/issues/1677#issuecomment-3894692318
[support]: https://github.com/restatedev/restate/issues/1677#issuecomment-4541788138
[1958]: https://github.com/restatedev/restate/issues/1958
[2760]: https://github.com/restatedev/restate/issues/2760
[3291]: https://github.com/restatedev/restate/issues/3291
[warehouse]: https://github.com/restatedev/restate/issues/3291#issuecomment-7586924670
[redis]: https://github.com/restatedev/restate/issues/3291#issuecomment-2892972598
[shared]: https://github.com/restatedev/restate/issues/3291#issuecomment-3148378877
[shape]: https://github.com/restatedev/restate/issues/3291#issuecomment-5225312937
[release]: https://github.com/restatedev/restate/issues/3291#issuecomment-5021779215
[batch]: https://github.com/restatedev/restate/issues/3291#issuecomment-3661654280
[3589]: https://github.com/restatedev/restate/issues/3589
[4111]: https://github.com/restatedev/restate/issues/4111
[4454]: https://github.com/restatedev/restate/issues/4454
[4548]: https://github.com/restatedev/restate/issues/4548
[4763]: https://github.com/restatedev/restate/issues/4763
[5060]: https://github.com/restatedev/restate/issues/5060
[6213]: https://github.com/restatedev/restate/issues/6213
