# Emit one application message when a durable workflow reaches a named End

**Decision for #358.** Use the coordinator's existing PostgreSQL transaction to commit the winning transition, an immutable Marten emission receipt and one typed Wolverine envelope. Accept the mechanism for PostgreSQL. Reserve public authoring and registration until the versioned compiler, activation and recovery tooling can enforce this contract. This PR ships an internal terminal-arrival seam and a reproducible probe. Applications continue to use graph format 1. [Spike](https://github.com/lvlup-sw/bifrost/issues/358) · [Runnable property syntax on #359](https://github.com/lvlup-sw/bifrost/pull/359)

## What reaches End

Keep the terminal key when the cursor consumes an explicit End node. Carry the actual final state, run revision and cause to the writer **inside the coordinator transaction**. A null successor also occurs after an unhandled outcome, while a fork arm completes, and in other control paths. A root approval can reach End with a null `TerminalOutcome`. Neither field alone identifies an emission.

| Route into the terminal | Evidence available to the projection |
| --- | --- |
| Workflow starts at End, including synchronous steps | Pinned start, run identity and revision 1 |
| Dispatch completes | Exact outcome notification with the invocation, work ID and outcome revision |
| Approval or timeout wins | Approval cursor, declared grant, winning decision or wake token, disposition, actor when present and database decision time |
| Fork joins | Merged state and the cause that allowed the join to finish. Each arm contributes to the join |
| Child or parent completes | The child run has its own identity. The parent's continuation identifies the child call. The existing child-result receipt and notification still wake the parent |

A worker completion can commit successfully before the coordinator sees it. No application message is due until the coordinator actually advances to the named End. A superseded resume or parked review produces none. For a nested repair with authority over a parent PR, the case service must also check the root PR generation.

## Proposed authoring and wire contract

Both C# declaration forms lower to the same optional `emit` descriptor on an End. In the property syntax the author supplies a pure method group. Its inputs are the final typed state and the completion receipt. The output type selects the registered application message schema and version. The fluent form supplies the same binding on its named End. The following is proposed C#.

```csharp
[Node("publication-authorized")]
public End<RepairState, PatchAuthorized> Authorized { get; } = new()
{
    Emit = AuthorizePatch,
};

[Binding("assurance.emit-patch-authorized")]
internal static PatchAuthorized AuthorizePatch(RepairState state, CompletionReceipt receipt) =>
    new(receipt.EmissionId, state.Snapshot, state.Candidate!.Artifact, receipt.Approval);
```

The complete wire example uses the actual review graph, repair graph, worker jobs and two approval gates from #359. The three added terminal descriptors project `ReviewAssessed`, `PatchAuthorized` and `RepairClosed`. For a patch, include the exact artifact digest and the reviewed tenant, repository, generation, base and head. A spend rejection and a patch rejection both close the repair. The causal receipt identifies which decision won. [Full proposed JSON](../architecture/examples/pr-assurance-terminal-v2.json)

| Version | Contract and reader |
| --- | --- |
| Graph format 1 | Both old and upgraded readers must preserve its canonical bytes, digest, normalization and role artifacts. Plain Ends carry no descriptor |
| Proposed graph format 2 | Used when a definition emits. An old importer rejects it. The coordinator's role schema 2 includes the projection signatures, codecs and the `bifrost.terminal-emission.postgresql.v1` capability |
| Dispatcher and worker artifact formats | Retain their v1 representation and role schema. Bind each to the new graph digest. Keep terminal bindings, routes and credentials out of both |
| Workflow and message versions | The application versions these independently. The runnable probe executes workflow version 7 and sends message version 1. A graph format change does not renumber either |

The authoring compiler, JSON importer and source generator must select supported graph and role versions independently. The deploy-time reader must validate the declared role format, normalization, graph digest and capabilities. A version-2 coordinator must still open a retained version-1 manifest. Keep the existing normalization rules for both unless a separate normalization change is explicitly selected. The wire test removes only the proposed additions and reproduces #359's canonical graph digest. It also checks that the current reader rejects format 2. The public version-2 reader and both authoring paths are release work.

## Transaction, identity and replay

1. Acquire the existing generation lock and check the current cursor and revision. Save the winning visit or decision and advanced run. Resolve the projection from the run's pinned activation. Pin the projection artifact, input and output schemas, codec version and route capability. Host configuration supplies physical addresses and credentials.
2. Derive the emission ID from a domain tag, the durable run key, activation ID, committed revision and terminal key. The run key includes tenant, scope, generation and workflow identity. An authorized forked rerun receives a fresh scope. Retain the full identity tuple alongside the ID to detect a collision or divergent replay.
3. Serialize the projected message with the pinned codec. Insert the receipt by unique emission ID with the winning evidence, message schema/version, immutable payload and SHA-256 digest. Stage the typed message carrying the same application ID. Save the Marten documents, acknowledge any durable incoming envelope and commit the enlisted PostgreSQL transaction. Flush the outbox after commit. [Transaction owner](../../src/Bifrost.Durable/Workflow/WorkflowTransactions.cs)
4. A projection, codec or routing failure before commit leaves the original cursor available for retry. Inform the operator which pinned activation or route to repair. If the database reply is lost, retry with the original cursor and decision or visit ID. Read the committed winner and original receipt under the generation guard. Matching evidence returns the saved result. Missing or conflicting evidence for a committed emitting occurrence requires reconciliation. Never reconstruct an old receipt by executing today's projection.
5. A flush or delivery failure after commit leaves a recoverable envelope. Wolverine may deliver more than once. The application ID survives a new transport envelope, an application retry and an archive restore.

A receipt-first relay could persist a terminal fact and defer projection and routing. That would let transitions finish while a projection is broken, but would add a second cursor, its own lease and replay rules, and a requirement to keep the original projection executable until the relay catches up. The existing transaction already carries both Marten and Wolverine writes. In-transaction projection bounds the failure to the transition that needs the missing dependency and gives the caller one commit to reconcile.

## Case consumption and external writes

The case handler consumes through a durable inbox. Within one transaction it verifies the stored receipt and payload digest, rechecks the current generation, and matches the winning grant, actor, decision and candidate. A stale delivery is acknowledged without creating a publication intent. A changed payload with a reused application ID is an invariant failure. The handler inserts an intent keyed by emission ID, updates the case and enqueues one publisher command. A concurrent or repeated delivery acquires the same generation lock and observes the original intent.

The probe stores one case record per repair run and uses Bifrost's explicit transaction owner on both sides. Its case handler reads the authoritative run and receipt in the same database. A separate case application can use Wolverine's Marten transactional middleware if its documents, inbox and outbox share that database transaction. For a separate database, define how the consumer obtains authenticated receipt and generation evidence before granting publication authority. [Probe handlers](../../tests/Bifrost.Durable.Tests/TerminalEmissionProbe.cs) · [Wolverine transaction ownership](https://wolverinefx.net/guide/durability/marten/transactional-middleware)

Only the trusted publisher holds GitHub credentials. It must verify current policy, compare the live base and head with the approved snapshot, load and hash the private candidate, and issue a conditional write against the approved head. Journal the stable effect key before sending. After a lost external acknowledgment, reconcile with GitHub before a further send. A durable publication intent can survive a consumer crash while the external effect is still pending. The probe ends at delivery of the publisher command. The existing advisory sample exercises a separate effect journal and lost-ack reconciliation for check publication. [Advisory publisher](../../samples/Bifrost.PrAssurance/AdvisoryPublication.cs)

## PostgreSQL evidence and reproduction

Run against a disposable PostgreSQL database with `CREATEDB` permission. Set `STRATEGOS_ALLOCATION_TEST_CONN` to its Npgsql connection string. The crash driver creates a private database and restores a copy with PostgreSQL's database template facility. The lost-reply test interposes a loopback TCP relay on the deciding coordinator's connection. Use a TCP PostgreSQL fixture for that test.

```sh
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/WorkflowCoordinatorTests/TerminalEmission*'
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/TerminalWireExampleTests/*'
```

| Interruption or assertion | Observed result |
| --- | --- |
| Exception after decision, receipt, envelope or Marten save | Original approval remains open |
| Coordinator process killed after those four checkpoints or immediately before commit | An independent connection sees the original run revision, no winning decision, no emission receipt and no outgoing application envelope |
| Coordinator killed after commit and before flush | One final run, winning approval, emission receipt and durable envelope survive. A new case process receives the message |
| Successful PostgreSQL commit with its reply dropped before Npgsql receives it | Bifrost reports an uncertain commit. An independent read sees revision 2 and the original decision before retry. A retry returns that winner. A corrupt retained payload digest fails reconciliation |
| Case process killed after its database commit and before handler return or outbox flush | One case, one intent and one pending publisher command exist. The durable inbox acknowledgment is part of the commit |
| Cold host starts on a database copy, then consumes two more envelopes for the same application ID | The original approved digest survives and exactly one publisher command is observed. A different candidate under that ID is rejected |
| Spend gate followed by the patch gate | A spend rejection emits a closure with the spend grant. Spend approval opens the patch gate. Only its winning apply grant authorizes a candidate |
| Rejection, timeout, approval racing supersession, delayed delivery after a generation change | The recorded winner determines the terminal. A stale generation creates zero publication intents |
| Direct entry, dispatch, parked review, implicit exit, post-join and child return | Only an explicit workflow End reaches the terminal writer. A child emission coexists with its separate parent notification |
| Missing projection, missing durable route or malformed candidate | The test host refuses the missing binding or route before starting listeners. An invalid projection rolls back the decision |

[Crash driver](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.TerminalEmission.cs) · [Lost COMMIT reply](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.TerminalCommit.cs) · [Cursor and authority regressions](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.TerminalArrivals.cs) · [Wire compatibility test](../../tests/Bifrost.Durable.Tests/TerminalWireExampleTests.cs)

## Rollout, retention and rollback

1. The Bifrost schema owner must provision the receipt mapping, unique key and supported schema contract through the migration host. The case-service owner must provision its case, publication intent and effect journal. Keep runtime listeners on schema preflight. This spike uses disposable test mappings and requires no production migration.
2. Ship and test dual graph readers, coordinator role/requirements readers and generator build settings before enabling a writer. Require graph 2, coordinator role schema 2 and the PostgreSQL capability for emitting workflows. Verify the original v1 corpus and cross-authoring parity in that release. Local execution and other stores must reject the capability until their own conformance suites pass.
3. Deploy the consumer and trusted publisher first. Register and validate each pinned projection, codec and exactly one durable route before admitting work. Keep executable artifacts for all in-flight graphs and retained messages. Enable emitting definitions on a new version or deployment with its own digest. Continue old runs on their original activation.
4. Retain terminal evidence, envelopes awaiting delivery, approval records, private artifacts, case intents and publisher effect keys through the longest operator replay, external reconciliation and recoverable backup horizon. Expiring a Wolverine inbox record does not expire the application effect key. Coordinate pruning with the recovery catalog and retain deduplication tombstones for every restore point that can replay an effect.
5. To roll back, stop new v2 starts, drain or quarantine v2 runs and outboxes, and settle pending external effects. Reconcile the consumer ledger and independent effect journal after a rewind. Restart old readers only after proving they cannot encounter a v2 activation, manifest or pending message. Retain the additive receipt data and dual-reader recovery image for existing backups.

The spike establishes the PostgreSQL commit and delivery decision. The public rollout still requires the shared compiler/importer/generator implementation, production activation and identity validation, archive inventory and migration, and a conditional patch publisher qualified against its destination.
