# Rolling out durable retries, worker drain and shared limits

Start with the [producer and calendar rollout](p0-workflow-rollout.md). Use the [two-tenant sample](../../samples/provider-recovery/README.md) on disposable infrastructure before enabling provider sends. Start with one queue and one tenant. Keep their original request keys and provider receipts available throughout the rollout.

## Upgrade in dependency order

1. Record the workload cluster identifier, the database name, schema targets, broker destinations and the queues that share each supplier quota. Back up the workload and independent recovery stores and confirm the recovery procedure. Disable admissions to affected pools before changing their policy. Drain old senders before mixing protocols.
2. Use the matching [schema tool](../../src/Bifrost.Schema/README.md) with a migration role. Run the plans below on the workload database. Use the literal targets shown only when the tool reports them. Apply allocator before effects. An interrupted apply can be planned again. The stores commit separately.
3. Apply the [producer](../../src/Bifrost.Durable.EntityFrameworkCore/README.md), [publisher](../../src/Bifrost.Durable.RabbitMQ/README.md) and receiver installations in a maintenance window. Call `ProducerStore.InstallAsync`, `DeliveryWorker.InstallAsync` and `DeliveryReceiver.InstallAsync` against their respective stores. Check `VerifyWriterSchemaAsync` before allowing new writes. Index creation can block concurrent writes. Make sure the runtime role can use the new objects.
4. Migrate the workflow host with its normal `MigrateBifrostWorkflowStorageAsync` step. A current cursor layout skips the redundant exclusive table lock. Upgrading an older layout still needs the lock. Check readiness, activate the same graph and executable bindings on the new workers and keep previous activations available for pinned runs.
5. Roll out consumers before producers. Confirm every active and standby worker understands the new fields and uses the same pool policy. A deployment that omits a local adapter or ignores an unfamiliar message field cannot enforce that option. Fence old replicas before turning on ordered delivery, timed commands, drain or limits. Reopen admission by tenant.

```sh
bifrost-schema plan allocator
bifrost-schema apply allocator 20261204000049_ContinuationTurns
bifrost-schema status allocator
bifrost-schema plan effects
bifrost-schema apply effects 20261216000010_ProviderBudgets
bifrost-schema status effects
```

| Migration | Existing data and new responsibilities |
| --- | --- |
| Allocator 49 | Existing intents start as fresh work and continuation streaks start at zero. Leave `ContinuationBurst` at zero to retain default ordering. Values 1 through 1000 require capacity mode without virtual priority. |
| Effects 8 | New command and result tables retain the winning key and SHA-256 digest. The workload role needs select, insert, update and delete on commands, plus select and insert on results. |
| Effects 9 | Revision zero keeps the original caller-managed delay. New policies store absolute UTC bounds, attempt limits and the chosen retry instant. |
| Effects 10 | Existing commands have no provider resources. Grant the trusted role select on `provider_authority` and select, insert and update on `provider_budget`. The partial GIN index covers sending and review rows. |
| Producer and receiver | Existing deliveries have no sequence. A strict lane needs a tenant and ordering key, an upgraded sender and a cooperating receiver that commits the position with the effect. |

## Configure the safety boundaries

**Calls and attempts.** Reuse a keyed start's original bytes when a reply is lost. An HTTP deadline covers connection, retry and response. A client timeout can leave a committed run. Reconcile using its key. Set absolute UTC eligibility, latest start and execution cutoff at PostgreSQL microsecond precision. Equality expires the relevant bound. A calendar edit or new deployment applies to new admissions. Group only idempotent members and preserve their checkpoint rows. Use `FlushBeforeDeadline` to leave time for dispatch.

**Shared providers.** Read `GetProviderAuthorityAsync` during provisioning. Pin it in host configuration. All environments sharing a quota must debit the same live database. A restored copy can carry the same identifier, so fence the old primary and any clones. Commands without provider resources use the original unmetered path. A claim can span up to 16 resources. Configure identical rates, bursts, concurrency and reservations everywhere. Return a waiting job to scheduling until it is eligible. Monitor wait reasons, granted attempts, token balances, oldest ready work and commands in review. A supplier 429 can debit an attempt and start a cooldown even if the supplier rejected the write.

**External effects.** Use the independent effect authorization and protection contract for real sends. A command receipt coordinates callers. Persist a send intent before any network write, keep the provider key stable and record definitive proof before permitting a retry. A failed response or expired lease cannot exclude an external write. Preserve the unresolved claim and its occupied slot. Only a trusted, read-only adapter may use `ReconcileProviderAsync` to recover a metered command from an authoritative receipt. Null leaves the case in review. Keep result retrieval bounded with `ReadBoundedResultAsync`. Keep terminal keys and receiver deduplication history through the longest replay window. Never delete unresolved rows to free capacity.

**Ordering and recovery.** Serialize publishes with `StrictOrder` and supply `NotBefore` for deferred heads. Do not mix strict and unsequenced messages on the same lane. Requeue a receiver gap. Use independent keys for independent recipients. A quarantined head needs an audited decision. For each peer mailbox, reserve a dedicated direct PostgreSQL session with `Pooling=false`, multiplexing disabled and default session reset settings. Set a positive queue capacity. A full or closed mailbox rejects new exchanges immediately. The peer must persist its generation and reject stale sessions. Reconcile a failed exchange before retrying. Review failed activities with the original tenant, actor, revision and decision identity. A replacement wait needs a fresh callback cursor. When the caller owns a database commit, confirm the exact receipt after an ambiguous reply before running the staged commit callback.

**Shutdown.** Register `AddBifrostWorkerDrain` on each worker. Budget more process termination time than the grace interval. Confirm readiness goes down, no new attempts start and completed work is recorded. A draining server still accepts the memos and the effect results of its open Fetch attempts, refuses new effect permits, and keeps its web server until those attempts end or the grace interval passes. Verify lease expiry or fencing before takeover. Isolated workers can be terminated. In-process handlers can ignore cancellation and must lose completion authority. If opting in to [degraded HTTP startup](../../src/Bifrost.Server/README.md), check both probes and verify that a wrong cluster cannot open the readiness gate. Test forced exit, missed notifications and a control-store outage in staging.

## Disable and recover

Close new admissions and pause automatic replays. Leave compatible readers, consumers and recovery controls running. Wait for active grants and in-flight broker deliveries, then reconcile uncertain provider writes and outstanding ordered positions. Preserve group checkpoints, deduplication receipts, quota balances and callback history. Disable the relevant feature on all replicas together. Validate counts, oldest pending work, deadlines, lease ownership and balances before reopening.

Keep the upgraded schema when disabling features on compatible binaries. The additive migrations do not supply destructive down operations. Older fingerprints can fail preflight. If an older binary requires an older schema, restore a verified compatible backup into a fenced environment and reconcile every subsequent admission and external write before resuming. Never let both copies dispatch.
