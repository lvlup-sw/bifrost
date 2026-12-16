# Follow-up on the ten partial P0 needs

The [original verification](2026-12-15-stack-579-p0-results.md) counted 32 supported and ten partial needs. **Bifrost now supports all 42 P0 needs.** We count a capability as supported when an application can express the requested behavior through Bifrost and the evidence demonstrates that behavior. A dedicated integration is optional when the application can use its existing provider or deployment platform.

For ID 50, the application owns the queue client and Bifrost enforces `SkipIfActive`. For ID 309, Bifrost reads outbox state from configured tenant stores independently of the container orchestrator. Neither capability requires a platform-specific adapter. The original benchmark, 500-entry catalog and independent developer counts remain unchanged.

The [updated assessment](2026-12-15-stack-579-p0-coverage.csv) preserves each original source and previous rating. The [rollout guide](../operations/p0-workflow-rollout.md) covers migration 46, grants and optional installations.

## What changed

| ID | Result | Evidence and boundary |
| --- | --- | --- |
| 50 | Supported | A leased poll held an SQS-compatible receive open on ElasticMQ 1.6.12. A second journal advanced twenty 30-second ticks. All were skipped. Only the next tick ran after the message was received, deleted and the lease completed. The clock was advanced programmatically. AWS SQS remains unverified. |
| 56 | Supported | Scheduler and publisher identities follow the occurrence. Allocator 46 records grant time and worker on the intent, including fast grants and reclaim by a different worker. Set a distinct Npgsql application name. Historical or unnamed workers can remain unknown. |
| 89 | Supported | Two independent .NET hosts used the same store and coordinator schema. They raced the same wake. One workflow parked without an active worker, blocked the next tick and accepted a release signal through the other host. Both hosts ran in one process. |
| 254 | Supported | A bounded one-second capacity sample shares work for concurrent readers of the same tenant, pool and fairness key. Fresh reads remain available. The query count below measures sharing. The historical throughput measurement applies to the original run search workload only. |
| 306 | Supported | A host worker can resume deferred targets using their original IDs. Competing workers cannot admit the same locked event twice. A failed callback rolls back the staged admission and postpones the event. Replays preserve original decisions. The event view returns current decisions. The host must persist and reload operation data. |
| 309 | Supported | Two tenant databases, three local HTTP hosts and RabbitMQ exercised totals, individual tenant drain, live settlement and quarantine. A fleet totals grant cannot drill into another tenant. No Kubernetes deployment was exercised. |
| 310 | Supported | Standalone job admissions support system and application filters through Inspector and the client. Cross-tenant results, user-supplied system tags and cross-endpoint cursors were excluded. Writers opt in by annotating jobs. Live state is available by invocation ID. |
| 363 | Supported | The EF mapping binds a uint saga-state property to PostgreSQL xmin. A stale save loses its outbox entry and command with the state write. Applications still define their saga transitions. |
| 433 | Supported | Twelve opposing transfers acquired declared keys in database order with one attempt each. The final balances were 100 and 100 with 12 commands and 24 deliveries. Uncoordinated writers can still deadlock. A separate test forces a real deadlock and checks retry and reconciliation. |
| 443 | Supported | A read-committed outer transaction can commit or roll back repository writes with a direct workflow start or lease completion. One explicit PostgreSQL resource participates. Nested producer writes and a second participant were rejected. Distributed transactions remain unsupported. |

## Evidence

[Functional executions](../testing/evidence/p0-579/followup.csv) include all 40 original functional criteria, both integrated modes and six supplemental tests. The verifier treats skips as failures. Set `BIFROST_ELASTICMQ_URL` to a disposable loopback ElasticMQ endpoint with the default account ID in addition to the [original prerequisites](2026-12-15-stack-579-p0-results.md#reproduce-the-acceptance-run). Use a fresh output directory.

```bash
python3 verification/consumer-needs/verify.py /tmp/p0-functional
```

All 54 executions passed on the code in `facad5e5`. The two long-running performance cases were not repeated. The updated client, server, Inspector and EF adapter also built for net11.0. The adjacent suites passed 27 Inspector, 79 server and 60 architecture tests.

The broader durable run began before the final retry and EF helper edits. It had 916 passes, 14 conditional skips and two timeouts in 932 cases. The restart case `MidRunHostRestartAfterFastPathStepOneRecoversFromCursorAndResumesStepTwoWithoutRerunningStepOne` timed out waiting for the second host. `WorkActionAuditRequiresCurrentOperatorAuthorityAndExactCommittedDecision` timed out during startup. Both passed together three consecutive times on the final build against another database with unchanged deadlines. The cause of the timeouts remains unresolved.

The installed schema tool passed `scripts/ci/schema-migrations.sh` against two separate PostgreSQL 17 instances. The tests covered upgrades, drift, interrupted writes, atomic retry and runtime access with limited privileges. Chromium searched an indexed job by system tag under an application path prefix and verified the application tag in the returned row.

### Queue polling cost

On a dedicated disposable PostgreSQL 17 instance with pg_stat_statements enabled, `QueueSamplesAreShared` issued 64 concurrent HTTP requests for one selector, then one each for another tenant, another fairness key and the original selector after expiry. The first 64 responses shared a timestamp. The server executed the queue count statement four times in total and the policy query twice. Both unknown selectors stopped after the count. These are statement counts for a small fixture, with no claim about absolute latency, sustained throughput or cross-host cache sharing.

### Optional deployment checks

Run these checks before claiming that a specific deployment has been verified.

- On a disposable AWS SQS queue, repeat the slow poll with the deployed consumer's visibility timeout and retry policy. Check for exactly one active owner and zero catch-up work after completion. The local test covers the queue protocol and scheduling behavior.
- In a Kubernetes test namespace give each pod a unique application name, map two test tenant stores to the operations replicas and pause the publishers. Compare the fleet count against both stores. Resume one publisher, replace its pod during delivery and confirm that pending, active, quarantined and delivered counts reconcile after settlement. Verify that a totals-only principal receives HTTP 403 for individual tenant requests.
