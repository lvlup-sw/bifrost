# Bifrost interview candidates from Restate, DBOS and Inngest

14 December 2026 · [Feature catalog and research method](2026-12-14-restate-consumer-needs.md)

These 30 public GitHub accounts described their own use case, request or unexpected behavior. Each profile links to GitHub and each issue link points to the relevant post. Dates refer to posts cited here. The questions are suggested conversation starters. No one has been contacted. A request may have been resolved since posting.

Start with the first eight for concrete adoption decisions, operational examples or workarounds close to Bifrost. The remaining groups cover narrower questions. The same handle appears once, even across projects. No assumption is made about buying authority, current interest, employer or use of .NET outside the stated cases.

## First interviews

| GitHub profile | Request or reported behavior | Opening question | Evidence |
| --- | --- | --- | --- |
| [@gimmickj](https://github.com/gimmickj) | Official C# SDK, embedded PostgreSQL orchestration, Aspire, and a possible client-only bridge | Which workflows must execute in C# and which could use a submit-only client? | [Restate #4763 · 2026-05-20](https://github.com/restatedev/restate/issues/4763) · [DBOS Py #754 · 2026-07-03](https://github.com/dbos-inc/dbos-transact-py/issues/754) · [DBOS Py #754 · 2026-09-19](https://github.com/dbos-inc/dbos-transact-py/issues/754#issuecomment-5741297184) |
| [@vody](https://github.com/vody) | Shared 2/s warehouse quota, burst control, durable waiting, key cooldown and batch flush rules | How many real requests and retries can one job issue? | [Restate #3291 · 2026-12-10](https://github.com/restatedev/restate/issues/3291#issuecomment-7586924670) |
| [@feliche93](https://github.com/feliche93) | Shared provider throttle across functions and environments, with capacity for interactive requests | How should a scheduled backlog yield to a user request? | [Inngest #3701 · 2026-02-18](https://github.com/inngest/inngest/issues/3701) |
| [@johnsykim](https://github.com/johnsykim) | Guaranteed capacity per key plus borrowing up to a ceiling when others are idle | How quickly must a returning tenant reclaim capacity? | [Inngest #4345 · 2026-06-05](https://github.com/inngest/inngest/issues/4345) |
| [@Giuzzilla](https://github.com/Giuzzilla) | Suppress overlapping schedule ticks while enforcing a shared queue limit | When a tick collides, should it be skipped, merged or queued? | [DBOS Py #718 · 2026-06-12](https://github.com/dbos-inc/dbos-transact-py/issues/718) |
| [@stevefan1999-personal](https://github.com/stevefan1999-personal) | Supported C# workers, mixed-language PDF processing, NativeAOT scheduling on Knative and versioning | Which deployment and upgrade test would establish confidence? | [Restate #1677 · 2026-02-13](https://github.com/restatedev/restate/issues/1677#issuecomment-3894692318) · [Restate #1677 · 2026-05-25](https://github.com/restatedev/restate/issues/1677#issuecomment-4532772785) |
| [@sergeyzwezdin](https://github.com/sergeyzwezdin) | Independent concurrency limits for inline side effects without extracting a service | Which operations must compete for one permit across workers? | [Restate #5060 · 2026-07-20](https://github.com/restatedev/restate/issues/5060) |
| [@hikmatelhaj](https://github.com/hikmatelhaj) | Apply per-user and project-wide Google API rates together without a proxy job | How often do the two limits bind at once? | [Inngest #2493 · 2025-06-01](https://github.com/inngest/inngest/issues/2493) |

## Restate and community SDK

| GitHub profile | Request or reported behavior | Opening question | Evidence |
| --- | --- | --- | --- |
| [@michael-dm](https://github.com/michael-dm) | Declarative Stripe concurrency, GPT request rate and per-key queue statistics | Which queue state would change an operator decision? | [Restate #3291 · 2025-05-19](https://github.com/restatedev/restate/issues/3291) |
| [@trancong12102](https://github.com/trancong12102) | Production self-hosting with built-in limiting to replace application Redis logic | What state must survive removing the Redis limiter? | [Restate #3291 · 2025-05-20](https://github.com/restatedev/restate/issues/3291#issuecomment-2892972598) |
| [@thanhnguyen2187](https://github.com/thanhnguyen2187) | Rate limiting one downstream service used by many workflows and cron for an Airflow migration | What schedule semantics would make migration feasible? | [Restate #3291 · 2025-08-03](https://github.com/restatedev/restate/issues/3291#issuecomment-3148378877) · [Restate #12 · 2025-05-09](https://github.com/restatedev/restate/issues/12#issuecomment-2866923871) |
| [@arashilmg](https://github.com/arashilmg) | Delay excess work until eligible under a time-based limit | How long can a job wait before it loses value? | [Restate #3291 · 2026-08-08](https://github.com/restatedev/restate/issues/3291#issuecomment-5225312937) |
| [@filmon-arefayne](https://github.com/filmon-arefayne) | Batch events without an extra service round trip | What determines the flush threshold? | [Restate #3291 · 2025-12-16](https://github.com/restatedev/restate/issues/3291#issuecomment-3661654280) |
| [@Ibrahimogod](https://github.com/Ibrahimogod) | .NET SDK and guidance on contributing | Which missing API originally blocked a proof of concept? | [Restate #1677 · 2024-06-30](https://github.com/restatedev/restate/issues/1677) |
| [@NoahHahm](https://github.com/NoahHahm) | Unity and Mono compatibility, .NET Standard 2.1 and separate hosting adapters | Would a small client library be sufficient? | [Community SDK #160 · 2026-10-28](https://github.com/BeshoyHindy/restate-sdk-dotnet/issues/160) |
| [@ariskk](https://github.com/ariskk) | Poll an external system that cannot push events and process state changes | How do you prevent overlapping polls? | [Restate #12 · 2024-08-29](https://github.com/restatedev/restate/issues/12#issuecomment-2319119719) |
| [@geoff-nunan](https://github.com/geoff-nunan) | BPMN timer starts using ISO 8601 repeating intervals | Which interval expressions must survive an import? | [Restate #12 · 2024-09-05](https://github.com/restatedev/restate/issues/12#issuecomment-2331342599) |
| [@mupperton](https://github.com/mupperton) | Weekly schedules with distinct inputs, calendar exceptions and local time | Should a skipped date produce an audit entry? | [Restate #12 · 2024-09-05](https://github.com/restatedev/restate/issues/12#issuecomment-2331695243) |
| [@kpwebb](https://github.com/kpwebb) | Calendar-based data sync without drift from chained delays | How should late imports handle the next tick? | [Restate #12 · 2025-01-30](https://github.com/restatedev/restate/issues/12#issuecomment-2624825082) |
| [@Emsu](https://github.com/Emsu) | Time-zone-aware cron through daylight saving changes | What should happen in the repeated hour? | [Restate #12 · 2025-04-30](https://github.com/restatedev/restate/issues/12#issuecomment-2840973144) |
| [@Mahamed-Belkheir](https://github.com/Mahamed-Belkheir) | Dynamic cron creation with configuration | Who can change schedules at runtime? | [Restate #12 · 2025-05-01](https://github.com/restatedev/restate/issues/12#issuecomment-2845055550) |

## DBOS

| GitHub profile | Request or reported behavior | Opening question | Evidence |
| --- | --- | --- | --- |
| [@jlalmes](https://github.com/jlalmes) | Queue-wide deduplication across partitions and permanent errors inside retried steps | How long does a deduplication key remain active after failure? | [DBOS TS #1350 · 2026-09-08](https://github.com/dbos-inc/dbos-transact-ts/issues/1350) · [DBOS TS #1243 · 2026-05-07](https://github.com/dbos-inc/dbos-transact-ts/issues/1243) |
| [@Albert-Gao](https://github.com/Albert-Gao) | Faster wake-up for idle chat queues with low PostgreSQL load, measured before launch | What first-reply latency justifies more database traffic? | [DBOS TS #1465 · 2026-11-29](https://github.com/dbos-inc/dbos-transact-ts/issues/1465) · [DBOS TS #1465 · 2026-12-01](https://github.com/dbos-inc/dbos-transact-ts/issues/1465#issuecomment-7306333655) |
| [@zyz23333](https://github.com/zyz23333) | Durable first-child completion for a dynamically scheduled DAG | What must replay preserve when several children finish together? | [DBOS Go #580 · 2026-12-14](https://github.com/dbos-inc/dbos-transact-golang/issues/580) |

## Inngest

| GitHub profile | Request or reported behavior | Opening question | Evidence |
| --- | --- | --- | --- |
| [@pedrosimao](https://github.com/pedrosimao) | Provider-wide throttle with endpoint visibility, later used wildcard triggers | What remains hard to identify after the workaround? | [Inngest JS #1729 · 2026-09-18](https://github.com/inngest/inngest-js/issues/1729) · [Inngest JS #1729 · 2026-09-19](https://github.com/inngest/inngest-js/issues/1729#issuecomment-5740705673) |
| [@Figedi](https://github.com/Figedi) | Tell whether an accepted event will lead to a run under rate limiting | Which disposition must be returned synchronously? | [Inngest #2226 · 2025-03-05](https://github.com/inngest/inngest/issues/2226) |
| [@smoothdvd](https://github.com/smoothdvd) | Distinguish queued and running work in the development UI | Which status should appear while a slot is unavailable? | [Inngest #3186 · 2025-10-24](https://github.com/inngest/inngest/issues/3186) |
| [@ZiggiZagga](https://github.com/ZiggiZagga) | Prevent a burst of missed cron executions after self-hosted downtime | Which jobs need every missed occurrence? | [Inngest #5217 · 2026-11-08](https://github.com/inngest/inngest/issues/5217) |
| [@anthonyjoeseph](https://github.com/anthonyjoeseph) | Distribute memory-heavy steps according to individual worker capacity | Can steps declare memory or must the worker estimate it? | [Inngest #4179 · 2026-05-12](https://github.com/inngest/inngest/issues/4179) |
| [@marvinroger](https://github.com/marvinroger) | Preserve event submission order with concurrency one | Does ordering need to hold across producers or only within a key? | [Inngest #3050 · 2025-09-23](https://github.com/inngest/inngest/issues/3050) |
