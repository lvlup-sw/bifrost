
## done aa96245299
Task 3.1 is committed as aa962452 on wip/pr3-a in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr3-a. Both PostgreSQL suites, schema-migrations and the fast gates pass on the committed tree.

Files: migrations 4 and 5 edited in place, new `src/Bifrost.Schema/Workflow/Migrations/20261217000008_PortableWorkflows.cs`, `StoreDefinition.cs` (digests for 4 to 8), `tests/Bifrost.Server.Tests/WorkflowStoreTests.cs`, new `tests/Bifrost.Server.Tests/WorkflowKernelProtocolSqlTests.cs`, and minimal caller edits in `WorkflowKernel.Functions.cs`, `.Slots.cs`, `.Recovery.cs`, `.Checkpoints.cs`, `EmbeddedWorkflowKernelStore*.cs`, `ServerStepStore.cs`.

## Rules that hold for every kernel function

- **Lock order (written once in the class comment of migration 8):** recovery epoch row (shared), generation, run (`FOR NO KEY UPDATE`), visit (timer, signal cursor, approval), signal, child link / child wait / join barrier, queue, slot, allocator intent, pool, tenant count. Each kind in key order (`COLLATE "C"`). Exceptions: claim functions lock the pool first and then take queue and run rows with `SKIP LOCKED`; registry functions lock only the catalog epoch row of the tenant, then registry rows.
- **Clock:** sampled one time, after the locks. Expiry equal to the sample is stale. New expiry = sample + duration. No current time from the caller.
- **Result codes (`o_code`):** 1 Applied, 2 Duplicate, 3 DecidedNotAdvanced, 4 Buffered, 5 WaitingForDecision, 6 Stale, 7 Busy, 8 Conflict, 9 Forbidden, 10 NotFound, 11 Superseded, 12 Terminal, 13 Expired, 14 NotDue, 15 Invalid.
- **Wait mode:** lane functions use `SKIP LOCKED` and return Busy; `p_wait => true` locks the runs first in key order and waits.
- **Recovery epoch:** last two arguments `p_recovery_installation text, p_recovery_epoch bigint` (default NULL); a moved epoch raises SQLSTATE `BFR01`.
- **Side records:** twelve arrays `p_side_ord, p_side_kind, p_side_uuid1..3, p_side_int, p_side_big, p_side_text1..5`. Kind 1 ledger entry, 2 child settled, 3 arm settled, 4 terminal message, 5 decision failure, 6 ledger entry rolled back. Written only for applied items.
- **Queue kinds:** 0 start, 1 retry delay, 2 sleep, 3 continuation, 4 signal timeout, 5 approval timeout, 6 run ready.

## Functions added (migration 8)

| Function | Signature (short) | Returns / codes | Exchanges |
| --- | --- | --- | --- |
| `read_workflow_snapshots_v1` | `(p_tenant text[], p_wf_name text[], p_wf_ver int[], p_scope text[], p_held_digests text[]=NULL, p_byte_limit int=16777216)` | rows by `o_kind`: 1 run (+visit, next signal or saved decision, `o_updated_at`), 2 program bytes once per missing digest, 3 settled child, 4 settled arm, 5 ledger entry; `o_now`, `o_truncated`. No locks, no code | 1 |
| `register_wait_v1` | `(p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_lease_id, p_wait_kind smallint [2 sleep, 4 signal, 5 approval, 9 review], p_wait_id, p_node, p_state, p_loops, p_staged, p_pool, p_delay=NULL, p_deadline=NULL, p_wake_token=NULL, p_signal_name=NULL, p_payload_schema=NULL, p_required_grant=NULL, p_prompt=NULL, p_check_generation=true, p_wait=true, side×12, epoch×2)` | `(o_code, o_revision, o_now, o_deadline, o_signal_id, o_signal_delivery_id, o_signal_payload, o_signal_actor, o_signal_at)`; 1, 6, 7, 10, 11, 12, 15 | 1 |
| `start_children_v1` | same claim as register, then `p_wait_kind [7 children, 8 fork], p_wait_id, p_node, p_state, p_loops, p_staged, p_pool, p_join_node, p_eligible_ids uuid[]`, 18 `p_child_*` arrays (call_id, index, item_key, wf_name, wf_ver, scope, run_id, deployment_id, digest, format, node, effect_scope, state, staged, origin, invocation_id, pool, state_schema), `p_check_generation=true, p_wait=true, side×12, epoch×2` | `(o_code, o_revision, o_now, o_started)`; register codes + 8; raises `BFK03` on a late child conflict | 1 |
| `apply_wait_inputs_v1` | `(p_service_schema, p_pool, p_ord int[], p_tenant[], p_wf_name[], p_wf_ver[], p_scope[], p_expected_gen bigint[], p_expected_rev int[] [NULL = no proposal], p_kind smallint[] [1 approval, 2 signal, 3 timer, 4 parent wake, 5 discard signal], p_visit_id uuid[], p_input_id text[], p_input_name text[], p_input_schema[], p_input_sha[], p_input_payload[], p_actor[], p_adapter_digest[], p_store bool[], p_grant_ord int[], p_grant text[], p_next_status[], p_next_node[], p_next_effect_scope[], p_state[], p_loops[], p_staged[], p_wait_kind[], p_wait_id[], p_wait_name[], p_wait_schema[], p_wait_grant[], p_wait_prompt[], p_wait_delay interval[], p_wait_deadline timestamptz[], p_wake_token[], p_next_invocation[], p_next_work[], p_next_lease[], p_reserved bool[], p_next_pool[], p_workflow_capacity, p_tenant_capacity, p_pool_limit, p_tenant_limit, p_lease, p_virtual_policy, p_check_generation=true, p_wait=false, p_held_digests, p_byte_limit, side×12, epoch×2)` | one row per item: `o_ord, o_code, o_generation, o_revision, o_now, o_admitted, o_lease_expires_at`, snapshot (`o_status, o_node, o_effect_scope, o_state, o_loops, o_staged, o_origin, o_deployment_id, o_graph_digest, o_format, o_visit_id, o_visit_deadline, o_visit_wake_token`), `o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at, o_program`; all 15 codes; raises `BFK01` (>128 items), `BFK02` (byte limit) | 1 per call; approval or waiting signal = 2 |
| `renew_leases_v1` | `(p_tenant[], p_wf_name[], p_wf_ver[], p_scope[], p_work_id uuid[], p_lease_id uuid[], p_lease interval, p_check_generation=true, p_wait=false, epoch×2)` | `(o_ord [position from 1], o_code, o_lease_expires_at)`; 1, 6, 7 | 1 |
| `hand_off_cross_pool_v1` | `(p_ord[], p_tenant[], p_wf_name[], p_wf_ver[], p_scope[], p_expected_gen[], p_expected_rev[], p_work_id[], p_prev_lease_id[], p_next_node[], p_state[], p_loops[], p_next_effect_scope[], p_staged[], p_source_pool[], p_target_pool[], p_reserved bool[], p_next_work_id[], p_next_lease_id[], p_next_invocation_id[], p_workflow_capacity int[], p_tenant_capacity int[], p_pool_limit int[], p_tenant_limit int[], p_lease interval, p_check_generation=true, p_wait=false, side×12, epoch×2)` | `(o_ord, o_code, o_admitted, o_committed_at, o_lease_expires_at)`; 1, 6, 7, 10, 11, 15 | 1 |
| `migrate_run_v1` | `(p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_target_digest, p_target_deployment_id, p_target_format smallint, p_target_node, p_state, p_loops, p_adapter_digest, p_actor, p_reason, p_pool, p_invocation_id, epoch×2)` | `(o_code, o_generation, o_revision, o_now)`; 1, 6, 7, 8, 10, 11, 12, 15 | 1 |
| `abandon_run_v1` | `(p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_actor, p_reason, p_settle_kind smallint=0 [0 find child link, 2 link, 3 arm], p_settle_id=NULL, p_settle_index=NULL, epoch×2)` | `(o_code, o_generation, o_revision, o_now, o_parent_released)`; same codes, 8 also for an open effect permit | 1 |
| `claim_emission_relays_v1` | `(p_service_schema, p_owner uuid, p_lease interval, p_limit int, epoch×2)` | `(o_emission_id, o_tenant, o_scope, o_generation, o_revision, o_payload, o_attempt, o_claimed_until)` | 1 |
| `settle_emission_relays_v1` | `(p_service_schema, p_emission_ids uuid[], p_owner uuid, epoch×2)` | `(o_ord, o_code)`; 1, 2, 6, 10 | 1 |
| `publish_program_v1` | `(p_tenant, p_graph_digest, p_program bytea, p_format smallint, p_semantics_version int, p_publisher, p_unproved_actions text[], p_max_stored_bytes bigint, p_max_publications int, p_rate_window interval)` | `(o_code, o_epoch, o_stored_bytes, o_proof_status, o_unproved_actions)`; registry codes 1 Published, 2 Duplicate, 3 DigestMismatch, 4 OverByteLimit, 5 OverRateLimit | 1 |
| `activate_program_v1` | `(p_tenant, p_service_schema, p_service_key, p_graph_digest, p_activation_id, p_expected_digest, p_actor, p_workflow_names text[])` | `(o_code, o_epoch, o_active_digest, o_activation_id, o_conflict_name, o_owner_schema, o_owner_key)`; 1 Activated, 2 Duplicate, 3 Conflict, 4 NotFound, 5 Retired, 6 NameOwned | 1 |
| `claim_workflow_names_v1` | `(p_tenant, p_service_schema, p_service_key, p_workflow_names text[])` | `(o_workflow_name, o_owned, o_owner_schema, o_owner_key)`; takes none when one name has another owner | 1 |
| `retire_program_v1` | `(p_tenant, p_graph_digest)` | `(o_code, o_epoch)`; 1, 2, 4 NotFound, 7 Active | 1 |
| `publish_adapter_v1` | `(p_tenant, p_source_digest, p_target_digest, p_adapter bytea, p_adapter_digest, p_publisher)` | `(o_code, o_epoch)`; 1, 2, 3 DigestMismatch, 8 Conflict | 1 |
| `read_program_catalog_v1` | `(p_tenant, p_service_schema, p_service_key, p_digests text[]=NULL, p_held_digests text[]=NULL)` | `(o_epoch, o_active, o_graph_digest, o_activation_id, o_format, o_semantics_version, o_retired, o_proof_status, o_program)` | 1 |
| `require_recovery_epoch_v1` | `(p_installation text, p_epoch bigint)` | void; raises `BFR01` | 0 (called inside) |
| `raise_catalog_epoch_v1` | `(p_tenant text)` | new epoch; notifies `bifrost_catalog_changed`; trigger function `raise_catalog_epoch()` | 0 |
| Internal helpers | `kernel_side_records_v1`, `sync_wait_queue_v1`, `open_visit_v1`, `close_visits_v1`, `kernel_leave_step_v1`, `kernel_advance_waiting_v1`, `kernel_lock_for_operator_v1` | called by the functions above only | 0 |

## Second versions (first versions dropped)

| New | Change to the first version | Returns |
| --- | --- | --- |
| `advance_leases_v2` (migration 4) | The unread 25th array is gone: finish arrays 1 to 12, start arrays 13 to 31, pool scalars 32 to 43. Then `p_wait=false, p_formats smallint[]=NULL, side×12, epoch×2`. Finish: `SKIP LOCKED`, one sample after the locks, side records before the pool lock | `(o_kind, o_ord, o_started_at, o_admitted_at)`; kind 1 finished, 2 started, 4 queue full, 7 finish Busy; a finish with no row was not applied |
| `hand_off_lease_v2` | arguments 1 to 17 as v1, then `p_wait=false, side×12, epoch×2`; `SKIP LOCKED`, one sample after the locks | `(o_ord, o_code, o_rotated_at)`, a row for each item: 1, 6, 7 |
| `hand_off_v2`, `finish_carriers_v2` | v1 arguments + `side×12, epoch×2`; lock the intent rows before the sample | v1 shapes: applied rows only |
| `release_slot_v2`, `claim_expired_leases_v2` | v1 arguments + `epoch×2`; the claim samples after its locks | v1 shapes |
| `materialize_carrier_v2` | `(text, uuid, bigint, uuid, uuid, epoch×2)`; locks the run by key, then one sample (defect B-15) | boolean; false writes nothing |

## Changed in place

- `park_timed_wait_v1`: 19 old arguments + `p_delays interval[]=NULL, epoch×2`; locks run and carrier intent before the sample; a stale lease returns no row.
- `claim_queued_leases_v2`: + `epoch×2`; lease starts at a sample after the locks.
- `claim_due_waits_v1`: serves kinds 2, 4, 5, 6; + `epoch×2`.

## Removed

`advance_leases_v1`, `hand_off_lease_v1`, `hand_off_v1`, `finish_carriers_v1`, `release_slot_v1`, `claim_expired_leases_v1`, `claim_queued_leases_v1`, `materialize_carrier_v1`, `claim_due_sleeps_v1`, and the migration 4 copy of `advance_waiting_run_v1`.

## Not changed, to be deleted with their callers in 3.6 and 3.7

`park_or_consume_signal_v1`, `deliver_signal_v1`, `open_approval_v1`, `decide_approval_v1`, `advance_waiting_run_v1` (migration 5), trigger `schedule_wait_registration`. `lower_pool_counts_v1` stays as a helper.

## Kept optimizations, before and after

| Hot path | Before | After |
| --- | --- | --- |
| Same-pool hand-off | 1 exchange, 1 statement | 1 exchange, 1 statement; same data statement, lock clause gains `SKIP LOCKED` |
| Finish and start | 1 exchange, 44 parameters | 1 exchange, 43 parameters |
| Carrier hand-off and finish, claims, park, release | unchanged counts | unchanged counts |
| Cross-pool step | 3 exchanges (present caller, unchanged) | new function: 1 exchange |
| Enter a wait / approval or waiting signal | present callers unchanged | new functions: 1 / 2 |

A start still reads no owner, pointer, retirement or epoch row. `workflow_run` gains one `smallint` and the checkpoint gains no column.

Two decisions for whoever owns the stack: the carrier-pool gap in `hand_off_cross_pool_v1` (task 4.1) and the `materialize_carrier_v2` name against the plan text. Both are in the open points with the other deviations.

Not met:

Open points:
- Name deviation: the plan and task 3.15 say materialize_carrier_v1. The rule for a released function whose contract changes gives materialize_carrier_v2 (lock first, epoch arguments), and v1 is dropped. ServerStepStore calls v2.
- The five wait functions from before the protocol stay, unchanged and with no epoch argument, because present callers use them: park_or_consume_signal_v1, deliver_signal_v1, open_approval_v1, decide_approval_v1, advance_waiting_run_v1, and the trigger schedule_wait_registration. Tasks 3.6 and 3.7 must delete them from migration 5 with their callers. decide_approval_v1 locks the approval row before the run row, so it can deadlock with apply_wait_inputs_v1 while both exist.
- Present C# callers call hand_off_lease_v2 and advance_leases_v2 with p_wait = true (and filter o_code = 1), so they wait for a locked run as before and never see Busy. Task 3.5 or 3.10 must switch the lanes to p_wait = false and handle code 7 (hand_off_lease_v2) and row kind 7 (advance_leases_v2).
- hand_off_cross_pool_v1 writes no allocator intent row. A target pool that needs a carrier (DR-8, third row) is not served by it. Task 4.1 needs either a change of that function or the present allocator route; I did not write allocator rows without proof of the intent checks (defect B-17 shows they are strict).
- A moved recovery epoch is an exception (SQLSTATE BFR01), not a result code. The 15 result codes stay closed. In a caller-owned transaction the exception aborts that transaction or savepoint.
- A child or fork start is not a successor of apply_wait_inputs_v1. The flow is: apply with status Running and a node (a continuation queue row is written), then start_children_v1 with the new revision and a null claim, or a claim of the queue row first.
- A side record with JSON that is not valid fails the whole call, because the run update is already made in that statement. The host must check side payloads before the call; the item payloads of apply_wait_inputs_v1 are checked for each item with pg_input_is_valid.
- park_timed_wait_v1 still waits for a locked run (no SKIP LOCKED, no Busy). It gained p_delays (a duration added to the clock sample) so that the host clock moves no due time; the instant array stays for present callers.
- Defaults that later tasks must know: workflow_run.format is 0 for a legacy run and 4 for a published program; workflow_emission_receipt.relay_state defaults to 1 (sent) and the kernel writes 0, so a receipt written by the present inline insert is not a relay duty; visit and link rows written by present inline SQL have pool '' and get no run-ready row.
- The catalog epoch triggers are row triggers that lock the epoch row of the tenant. A transaction that writes the catalog of several tenants must write them in tenant order.
- HandlerProtocolV1.tsp and its generated files still name hand_off_lease_v1 in a description. I did not change the contracts project, because a change there needs a ContractsVersion bump and belongs to pull request 1.
- One flaky test outside this change: PostgresAllocatorTests.ContinuousShardedDispatcherParksEmptyShardsWithoutGrantCommitsAndWakesOnNotify failed once in the first full parallel run (it counts database commits inside fixed delays), passed twice alone and passed in the three later full runs.
- The lock-wait harness ledger and scripts/ci/lock-wait-cases.tsv are not changed. My lock-wait tests use a small helper in the test class; task 3.15 owns the harness cases and the copies of each function that read the clock first.
- The C# removal of the unread visited-nodes array (part of the Done-when of 3.5) is already made in WorkflowKernel.Slots.cs, because advance_leases_v2 has no such argument.

## done 93912ed4
Task 3.1 had already written read_workflow_snapshots_v1 in migration 8, with a test for the no-lock read and the program-once rule. A C# caller and a 128-run proof were missing. I added the caller constant and the test. I did not change the migration or the shape digests. I made one local commit on wip/pr3-a, and it is not pushed.

Not met:

Open points:
- No migration or digest change: the SQL function from 3.1 was complete for this task. No hot-path count changes, because the new constant has no caller yet. The read is 1 exchange and 1 statement for up to 128 runs. Every kept optimization is untouched.
- The caller is only the SQL constant, the row-kind constants and a test. I wrote no typed reader, because the PR 2 planner and codec types are not in this tree. Tasks 3.6 or 3.10 must map the 32 columns to types.
- The test for the 128-run read is in tests/Bifrost.Durable.Tests/WorkflowKernelSweeperAndQueueTests.cs, not Server.Tests. Bifrost.Server.Tests cannot see the internals of Bifrost.Durable. The task's file list names WorkflowStoreTests.cs and WorkflowKernelProtocolSqlTests.cs, so this is a small deviation.
- The 128 limit is not in the SQL function: read_workflow_snapshots_v1 accepts any array length, and only the byte limit bounds the result. The caller must keep its batch at 128 or fewer.
- Not checked: whether PostgreSQL stays free of row locks under contention beyond the held-FOR-UPDATE case. The lock-wait harness cases belong to task 3.15.

## done a8088db9
Task 3.9 is committed as a8088db9 on wip/pr3-c, in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr3-c. A terminal transition now commits only its receipt, with relay_state 0. Both emit paths write it this way: DurableTerminalMessages.StageAsync (coordinator) and StageKernelAsync (kernel). No emitter code and no envelope are in that transaction. After the commit, the new TerminalMessageRelay (src/Bifrost.Durable/Workflow/TerminalMessageRelay.cs) claims unsent receipts with claim_emission_relays_v1. It checks the committed bytes again (digest, codec, type, emission id). Then, in one transaction, it stages each message through ITerminalOutboxEmitter.StageInTransactionAsync and calls settle_emission_relays_v1. It commits only when every code is Applied. The message identity is the emission id. WolverineTerminalOutboxEmitter sets DeduplicationId to EmissionId ("N" format) and refuses an envelope with a different value. A pass runs at only three times: (1) the post-commit wake handle (the existing flush-handle mechanism), (2) one recovery pass in TerminalMessagePreflight.StartedAsync, on a coordinator with an emitting activation, (3) a one-shot recovery timer for a claim that must end first. A stop lets the current pass finish. I added no and changed no workflow SQL function, migration or shape digest. The public API does not change. Exchanges per terminal message: before, 2 statements inside the business commit (receipt insert and envelope insert), then the Wolverine flush. After, 1 statement inside the business commit (receipt insert). After the commit: 1 claim exchange, then one relay transaction (one envelope insert for each message, 1 settle, 1 commit) for a batch of up to 32 messages, then the Wolverine flush. The idle host sends 0 statements. Startup sends 2 (claim and due read), and only on an emitting coordinator. No DR-15 count gate covers terminal messages. Verification: full build passes. Scoped tests pass: TerminalMessageRelayTests (3), the terminal emission, arrival, commit and kernel-outbox tests, and the Wolverine.Tests suite (2). Full Durable.Tests: 1095 passed, 0 failed, 66 skipped, on the second run. The first run had one allocator failure that is not related; it passed 3 times alone. Full Server.Tests: 157 passed, 1 failed. That failure is a lane test outside this change; it passed 3 times alone. The Server.Tests suite was not run again. schema-migrations exits 0. fast-gates exits 0 with BASE_SHA aa962452.

Not met:

Open points:
- 'Both emitters' has more than one possible reading. I took it as the Wolverine emitter (real process crash and kernel end-to-end test) and a custom ITerminalOutboxEmitter (relay test with a recording emitter). Both emit paths, coordinator StageAsync and kernel StageKernelAsync, now write relay_state 0 and wake the same relay, so the other reading is covered too.
- Behavior change (DR-8, U-11): a transport serializer that does not match the pinned codec no longer rolls back the winning decision, because emitter code no longer runs in the commit. I renamed the test ATransportCodecMismatchRollsBackTheWinningDecisionAndEnvelope to ATransportCodecMismatchSendsNoEnvelopeAndKeepsTheReceiptUnsent. It now asserts that the decision commits, no envelope is sent, and the receipt stays relay_state 0 with at least one attempt. The relay logs an error (EventId 1262 or 1263) and tries again when the claim ends. Please decide whether you need a pre-commit serializer check without emitter staging.
- I removed the 'terminal-envelope' fault checkpoint from the commit path, because that write is no longer in the transaction. Three cut lists in the terminal tests dropped it. WolverineTerminalOutboxEmitter.StageInContextAsync still calls it, but nothing calls that method.
- Discovery limit (U-12): the relay finds the receipts of another crashed process only at the startup of an emitting coordinator, at a later wake on the same service schema (a claim takes every free receipt), or at a recovery timer. It never polls, because an idle host must send no statement. A host that runs the whole time does not find another host's orphaned receipt until one of these events. Task 3.14 (binding of durable positions) should check this position. A kernel-only host with no coordinator role starts the relay lazily at its first wake and has no startup pass.
- The relay reads one statement that is not a function: NextEmissionRelayDueAsync, a SELECT on the partial index workflow_emission_relay_idx. It runs only in a recovery pass, to arm a wake timer for a claim of another owner. The claim function still makes the decision under its locks. Task 3.13 should list TerminalMessageRelay and SqlDeliveryAndEmissionStore as the terminal relay store owner.
- The relay passes no recovery epoch (both arguments are NULL). It does not use a claim lease shorter than the default of 30 s.
- A receipt that the codec catalog of the host cannot decode stays claimed and is tried again after each lease, without limit. Nothing escalates it to review yet.
- Two flaky tests outside this change failed once in full runs and passed 3 times alone: PostgresAllocatorTests.ShardedKeyedRelaxedFastTransitions_ZeroOpenWorkAndHistoryWrites_DrainsCountersToZero (Durable; a second full run passed) and BifrostServerTests.PreparedDirectClaimAndCompleteLanesHandleConcurrentBurstAndDeferredDispatchWithoutPendingRows (Server; the full Server suite was not run again, so it has no full green run on this tree).
- I did not run the PrAssurance and OrderExport sample --verify runs; task 3.11 owns them. PrAssurance uses terminal messages, and its delivery now goes through the relay.
- Another session deleted files in the shared scratchpad (my first env.sh and log). I restarted the test services of this checkout into scratchpad/pr3c-task39, and they are still running. I stopped no other container.

## done 85d542d643
Task 3.2 is committed as 85d542d6 on wip/pr3-c. It adds a CI gate for the v4.1.0 workflow store upgrade and a shared helper that counts PostgreSQL exchanges. I changed no workflow SQL function, no migration and no shape digest. Both full suites on PostgreSQL pass, schema-migrations exits 0, and fast-gates exits 0 with BASE_SHA set to the parent commit.

Not met:

Open points:
- The installed schema tool is an apphost and needs DOTNET_ROOT. I ran schema-migrations with DOTNET_ROOT set to the .dotnet directory in my home, because the shell had none. The first run failed with exit 131 for that reason, not because of this change.
- The workflow store is not one of the six stores that the installed schema tool manages (allocator, effects, scheduler, control, catalog, runner). The upgrade case therefore runs through SchemaMigrator in a Server test that the schema-migrations script starts. It does not go through the tool binary.
- The upgrade test installs the released store by applying workflow migrations 1 to 3 from the tree. It does not use a dump of a real v4.1.0 database. Migrations 1 to 3 are byte-identical to tag v4.1.0, but a dump fixture would be a stronger proof. No such fixture exists for the workflow store, and v4.1.0 has no pg_dump fixture of it.
- The shared helper counts commands in the Npgsql log. A batch counts as one exchange, which matches how the DR-15 counts are written. Transaction BEGIN and COMMIT did not appear to add to the count in the self-test, but I did not test them against an explicit transaction. Tasks that count a caller-owned transaction should check this.
- Only Bifrost.Server.Tests links the helper. Bifrost.Durable.Tests still has its own private CommandCounter in TerminalMessageRelayTests, which I left alone to avoid a conflict with other worktrees. A later task can move it onto the shared helper.
- The helper is a gate that tasks 3.3 to 3.6 and 3.12 must use for their DR-15 counts. This task adds no count gate on a kernel function itself, because the new functions are written by the neighbouring tasks.
- The test services are the ones that task 3.9 started in scratchpad/pr3c-task39. I started none and stopped none.

## done b024f961f3
Task 3.5 is committed as b024f961 on wip/pr3-b in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr3-b. The kernel lanes meet every clause, but the embedded host does not yet send side records, so child, arm and ledger settlement in that host still use the present store routes until task 3.6.

What changed:
- **Side records:** a transition can carry a ledger entry, a child settlement or an arm settlement (`KernelSideRecord`, `Transition.SideRecords` in `WorkflowKernel.Lanes.cs`). The slot, step and cross-pool lanes send them as the twelve side arrays of the call that applies the item. A flush without records sends the plain call.
- **Busy:** the slot and step lanes call `advance_leases_v2` and `hand_off_lease_v2` with `p_wait = false`. A held run is busy for its own item only. The lane sends that item again alone, with backoff, and never reports it as not applied.
- **Cross-pool:** a new batched lane, `EnqueueCrossPoolHandoffAsync`, calls `hand_off_cross_pool_v1`. One exchange replaces three. `EmbeddedWorkflowKernelService.TryTransferStepHandoffAsync` uses it, and the inline transfer SQL is deleted.
- **Depth test:** one atomic counter (`laneDepth`) replaces the three lane locks.
- **Tests:** new `tests/Bifrost.Durable.Tests/WorkflowKernelLaneProtocolTests.cs` with 8 cases on private databases. Three of them are broken-control runs: a store copy that counts a batch as one arm, a wait-mode copy of the hand-off, and a host that releases a place twice.

Verification on the final tree: Durable.Tests 1100 passed, 0 failed, 66 skipped; Server.Tests 158 passed; schema-migrations exit 0; fast gates exit 0. No migration, digest, PublicAPI baseline or workflow SQL function changed.

Three things for whoever owns the stack:
- Task 3.6 must set `SideRecords` on the embedded transitions and delete the old cascade. I did not do it here because the present store reads other representations and a hybrid would count arms twice.
- One existing server test (`PermitCommittingDuringSuccessQuarantinesInsteadOfAdvancing`) was adapted: its kernel-lease cases now wait for the busy result, not for a blocked statement. The end-state checks are the same.
- The new test class runs its cases one at a time (`[NotInParallel]`). Run in parallel, they made `ChildWaitSurvivesRestart` fail in each full Durable run.

The open points list the remaining deviations, the hot-path counts before and after, and the flaky tests seen under load.

Not met:

Open points:
- DEVIATION, first clause: the embedded host does not yet send side records. EmbeddedWorkflowKernelService still settles a child or arm with OnKernelChildOrForkArmSettledAsync after the finish (a second transaction, defect B-2) and still writes the ledger entry through TryEnterKernelSignalOrApprovalAsync. I did not switch these callers because the present store (EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs, task 3.6) reads other representations: it puts the ledger entry of an arm on the parent run and locks that run, the join reads arm_states JSON and would count remaining_arms a second time, first-child sets read terminal_state from the link, and the parent advance needs apply_wait_inputs_v1 of task 3.4, which is not in this tree. A hybrid would double-count. Task 3.6 must set Transition.SideRecords on EmbeddedKernelTransition (child scope gives the call id, TryParseForkArmScope gives barrier and arm index) and delete the old cascade.
- The lanes now call hand_off_lease_v2 and advance_leases_v2 with p_wait = false, on both hosts. Busy (code 7, row kind 7) is handled: the item is sent again alone with backoff (2 ms doubling to 128 ms) and its waiter gets a result only on Applied or Stale. Test HeldRunIsBusyForItsItemOnlyAndIsAppliedAfterTheRelease covers the step lane, the slot lane and the cross-pool lane, with a broken control (a wait-mode copy of hand_off_lease_v2 blocks the flush behind the holder). The carrier calls (hand_off_v2, finish_carriers_v2, LockCarriersAsync) and the continuation lane still wait for a locked run: task 3.10.
- The busy retry is a detached task that is not tied to the lifecycle of the host. If the host stops, it ends when the lease is stale (at most one lease duration). A waiter that left by cancellation can leave a hand-off that commits later; the lease then expires and is reclaimed, as after a crash. Task 3.6 (lifecycle owners, U-18) should own it. The lease of a busy item stays renewed by the host's own renewal loop; the lane does no renewal of its own.
- Changed test: ServerRecoveryAndSoakTests.PermitCommittingDuringSuccessQuarantinesInsteadOfAdvancing waited for a kernel statement blocked behind the permit writer. A kernel lane no longer blocks, so the two kernel-lease cases now wait until the lane saw the busy result (new internal ServerWorkflowRuntime.KernelLaneBusyRetryCount) and then check the same end state (ReviewRequired, no next call, intent outcome ReviewRequired). The carrier cases still wait for the blocked lock statement. All 5 cases pass.
- Files outside the task list, each a small edit: WorkflowKernel.Functions.cs (call strings without wait mode, side-array variants, cross-pool call, result constants, LockCarriersAsync takes the position of the invocation ids because side arrays can follow it), WorkflowKernel.Continuations.cs (5 lines for the depth counter), ServerWorkflowRuntime.Kernel.cs (one internal property for the test above), ServerRecoveryAndSoakTests.cs. No migration, no StoreDefinition digest, no PublicAPI baseline and no workflow SQL function changed, and I found no defect in the SQL of task 3.1 for this task.
- Kept optimizations, before and after. Same-pool hand-off: 1 exchange and 1 statement before and after; the call now returns one row with a code for each item and skips the wait-mode lock statement inside the function. Finish and start: 1 exchange, 43 parameters before and after (side arrays only when the flush has a record). Cross-pool step: 3 exchanges and 3 statements (BEGIN with pool lock, transfer, COMMIT), not batched, before; 1 exchange and 1 statement for the whole flush after. Depth test: up to 3 lock acquisitions before, 0 after. Carrier hand-off and finish, claims, park and release: unchanged. A start still reads no owner, pointer, retirement or epoch row.
- KernelSideRecord has factories for kinds 1 (ledger entry), 2 (child settled) and 3 (arm settled) only. Kinds 4 (terminal message), 5 (decision failure) and 6 (ledger entry rolled back) need a factory when tasks 3.8, 3.9 and the rollback work use them; the batch already sends all twelve arrays.
- When a cross-pool flush fails, every waiter of that flush gets the error and no row read before the failure is treated as committed. The older step lane still completes the rotations it read before a failure; I did not change that behavior.
- hand_off_cross_pool_v1 still writes no allocator intent row, so a target pool that needs a carrier is not served by the new lane (already reported by task 3.1 for task 4.1). The embedded host passes only kernel pools here, as before.
- Test interference found and handled: with the 8 new cases running in parallel (each installs the stores in a private database and drops it), WorkflowCoordinatorTests.ChildWaitSurvivesRestart failed in both full Durable runs. It passes at the parent commit, passes with the product change when the new test class is absent (1092 of 1092), and passes with the new class marked [NotInParallel] (final run, 0 failed). That test races a 10 ms margin against the wake delivery of its host; the cause of the interference (database create and drop load) is my inference, not measured.
- Flaky under load, not related to this change (the machine had a load average of 10 to 45 from other worktrees): BifrostServerTests.PreparedDirectClaimAndCompleteLanesHandleConcurrentBurstAndDeferredDispatchWithoutPendingRows failed once in the first full Server run, then passed 3 times alone and in the second full run; EvictionHonorsGracePeriod failed once at the parent commit in my baseline run.
- Process notes: for the baseline I made a temporary detached worktree of the parent commit in the session scratchpad, ran the Durable suite there and removed it again; no other worktree was touched. The commit was made with core.hooksPath=/dev/null; the repository has only a pre-push hook, so no check was skipped, and I ran fast-gates by hand. I started the test services of this checkout and removed them at the end with scripts/ci/test-services.sh down. Nothing was pushed.

## done fa4dc30f2b
Task 3.4 is committed as fa4dc30f on wip/pr3-a in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr3-a, not pushed. All nine clauses of the "Done when" line hold, each with a PostgreSQL test through the new C# commands.

**What was added**
- `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.WaitInputs.cs` (new): `RegisterWaitAsync`, `ApplyWaitInputsAsync` and `DeliverSignalAsync`, with typed identities, an expected claim, and closed results with a required `Match`.
- `WorkflowKernel.Functions.cs`: the two call constants (`RegisterWaitCallSql`, `ApplyWaitInputsCallSql`) and the kind constants.
- `tests/Bifrost.Durable.Tests/WorkflowKernelWaitInputTests.cs` (new): 21 cases. Exchange counts come from the driver log, not from the kernel.

**One correction in the SQL of task 3.1**
`sync_wait_queue_v1` deleted the sleep queue row of a waiting run that has no visit row. A signal buffered during a sleep parked by the present hosts removed the wake, so the run never woke. The fix is one predicate in migration 8, and the shape digest in `StoreDefinition.cs` changed. With the fix reverted, the "sleep with no visit" case fails.

**Verification on the committed tree**
- Solution build: 0 warnings, 0 errors.
- `Bifrost.Durable.Tests`: 1180 total, 0 failed, 66 skipped.
- `Bifrost.Server.Tests`: 158 total, 0 failed.
- `durable-validation.sh schema-migrations`: passed, after setting `DOTNET_ROOT` on this host.
- `fast-gates.sh` with `BASE_SHA` at the parent: passed.

Two existing tests each failed once in an earlier full run and passed alone and in the last run; they are named in the open points.

**Hot paths**
No present hot path changed. New paths: a registration is 1 exchange, a batch of up to 128 inputs is 1, a signal for a waiting run is 2, a buffered signal is 1.

**For whoever owns the stack**
- The hosts do not call the new commands yet (tasks 3.6 and 3.7), and there is no caller-owned transaction mode.
- A saved decision on an approval with a required grant returns Forbidden on re-apply unless the caller passes that grant. I left the function as it is.
- The new shared types (`KernelSideRecord`, the identity structs, the claims) may overlap with task 3.5 at the merge.

Not met:

Open points:
- FINDING, migration 8 changed: sync_wait_queue_v1 deleted the sleep queue row (kind 2) of a Waiting run that has no visit row. A sleep parked by park_timed_wait_v1, or written by the start path of advance_leases_v2 (sleep_queued), has no workflow_timer row, so a signal buffered through apply_wait_inputs_v1 removed the wake and the run never woke. Correction: one predicate, the DELETE now takes kind 2 only when a visit was found. The shape digest of 20261217000008_PortableWorkflows in StoreDefinition.cs changed from 71f0b6cd... to 3e3032aa.... Another worktree that changes migration 8 needs the digest computed again after the merge.
- No present hot path changed. Hand-off, finish with start, claims and park keep their callers, exchanges and statements; sync_wait_queue_v1 keeps its statement count. New paths: registration 1 exchange, batch of up to 128 inputs 1 exchange, signal for a waiting run 2, buffered signal 1, signal after three lost races 5.
- The hosts do not call the new commands yet. Tasks 3.6 and 3.7 must move them. Only owned transactions are supported: there is no caller-owned mode (savepoint batch) in ApplyWaitInputsAsync or RegisterWaitAsync.
- Deviation from the file list: the tests are in tests/Bifrost.Durable.Tests/WorkflowKernelWaitInputTests.cs (new, 21 cases), because only that project sees the internals of Bifrost.Durable. scripts/ci/lock-wait-cases.tsv and the lock-wait harness are not changed; the copies that read the clock before the lock belong to task 3.15.
- DeliverSignalAsync (the loop for lost races and Busy) is in WorkflowKernel.WaitInputs.cs and takes the decision as a delegate, because the PR 2 planner is not in this tree. The 50 ms Busy window is the static WorkflowKernel.SignalBusyStoreAfter.
- New shared types are nested in WorkflowKernel and may overlap with what task 3.5 writes: KernelSideRecord (all six side kinds), StepLeaseClaim, RecoveryEpochClaim, RunKey, RunGeneration, RunRevision, WorkId, LeaseId, VisitId, InvocationId, WakeToken, DecisionId, ChildCallId. The orchestrator must keep one copy at the merge.
- The closed results (WaitInputResult, WaitRegistrationResult) have a private nested implementation and a required Match, but the [ClosedOutcome] marker is not applied: ConventionMarkers.cs is not linked into Bifrost.Durable, and I did not touch the project file. Task 3.13 can name the types and the WaitInputCode enum in scopes.json. The base constructors are private protected, so a subclass inside the assembly is still possible; C# cannot close both construction and subclassing for an owner that is not the type itself.
- apply_wait_inputs_v1 tests the required grant before it looks at a saved decision. A recovery call that applies a saved decision on an approval with a required grant gets Forbidden unless it passes that grant (the snapshot read returns it in o_visit_name). I did not change the function. Tasks 3.6 and 3.7 must pass the grant, or the function needs a correction.
- For a decision failure on a timer, a child wake or a join, the function marks the visit (Fired, consumed, joined) before the move to review. Only a signal (stays unconsumed) and an approval (decision stays saved) are tested as kept. The link and arm outcome rows stay as evidence. Task 3.8 should check this for timer, child and arm.
- A data error of PostgreSQL (SQLSTATE class 22, or BFK02 for the byte limit) on a single item becomes Invalid with the SQLSTATE in the reason. Any other error is thrown. When items go singly, an error that is not a data error is thrown after earlier items committed; the caller sends again and the receipts answer.
- The wait functions derive the generation scope from the service schema (empty schema = prefixed scope). The commands throw InvalidOperationException for a kernel whose PrefixGenerationScope does not agree with its ServiceSchema. Task 3.6 must check that the embedded host never has an empty service schema.
- DecisionInputKind values are chosen here (0 job, 1 approval, 2 signal, 3 timer, 4 child, 5 arm); workflow_decision_failure.input_kind has no check. Task 3.8 must use the same values or change them in one place.
- Two existing tests failed one time each in a full run and are not related to this change: Durable ChildWaitSurvivesRestart (failed in run 2 of 3) and Server PreparedDirectClaimAndCompleteLanesHandleConcurrentBurstAndDeferredDispatchWithoutPendingRows (failed in run 2 of 3). Each passed 3 times alone and in the last full run. Last full runs on the committed tree: Durable.Tests 1180 total, 0 failed, 66 skipped; Server.Tests 158 total, 0 failed.
- scripts/ci/durable-validation.sh schema-migrations passed only with DOTNET_ROOT=$HOME/.dotnet on this host, because the dotnet-ef tool did not find the runtime. scripts/ci/fast-gates.sh passed with BASE_SHA at the parent commit.
- I ran scripts/ci/test-services.sh for this checkout, which replaced the services that an earlier task had started there. Those services are still up. A pattern kill of my own first full test run was refused by the permission system, so that run finished by itself.
