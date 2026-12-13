# The invoice reminder costs more to express as an async method

[Issue 547](https://github.com/lvlup-sw/bifrost/issues/547) asks if ordinary C# improves durable authoring. This first comparison uses the [plan](../../tests/bifrost-imperative-probe/Controls/Invoice.cs) and [method](../../tests/bifrost-imperative-probe/Invoice/Reminder.cs) at `2c5b3a2a`. Both use the same catalog and immutable records. Each consumer has its own assembly. The method lives in a test project and has no shipping registration.

## What survived compilation

| Source line in Reminder.cs | Portable transition | What crosses the boundary |
| --- | --- | --- |
| 14 | `grace` sleeps for three days | Original invoice. The receipt field is null. |
| 15 | `send` dispatches job send v1 with up to three attempts | Balance and recorded admission deadline. Only success writes a validated receipt. |
| 21 | `payment` waits seven days for the v1 integer signal | One message ID and payload version inside the invoice. |
| 24 | Signaled runs `invoice.paid` and ends at `settled` | Subtract payment and clear the receipt. |
| 25 | TimedOut runs `invoice.overdue` and ends at `unpaid` | Validate the saved receipt, retain its ID for collection and clear the slot. |

Dispatch failure, cancellation, supersession and operator review retain four separate reducer identities. The job uses the existing operation identity convention. Renaming the C# result variable cannot change the producer key `send`, state schema `invoice.receipt.v1`, wire member `receipt` or result schema `reminder.receipt.v1`. The compiler rejects a changed producer, old-state alias, second owner, incompatible reader, unvalidated write and either missing clear. The caller can supply invalid data to a valid program, so the reader still has to check each result.

The compiler builds a private syntax tree, binds it with Roslyn, and calls the existing service pipeline once. The consumer retains its guarded method and never sees a generated Flow property. This lets the compiler reuse Bifrost's validators, proof models, transition tables, role manifests and binding emitter. Direct calls still evaluate their arguments and can trigger type initialization. [The guard experiment](../../tests/bifrost-imperative-probe/README.md) measures the remaining IL and the tradeoff against design-only input.

On both targets, all four compiler modes (combined, Coordinator, Dispatcher, Worker) matched the control's generated sources byte for byte. The compiled service digest was `3a92f0f80b38aad22219eb2887acd9c0e594df53a0e140cb135d6ffb7b0551e4`. The 16,571-byte raw JSON capture of graph, transitions, manifests and bindings had SHA-256 `6af374d7e5c6552b9600def2ae7cdb7241031c4cc7d75e0502fb4c399b6cb8fe`. Source maps differ because each operation maps to the line that declared it. The executable hashes differ too. A graph match cannot authorize executable substitution.

## Cost to the author

Count nonblank lines and UTF-8 bytes from the two files, omitting the conditional compilation directives that separate forms. The common section ends immediately before the guard. The method file includes its own imports and namespace.

| Handwritten material | Nonblank lines | Bytes |
| --- | ---: | ---: |
| Shared records, catalog, bindings, reader and imports | 52 | 2,753 |
| Workflow class with Flow | 16 | 797 |
| Workflow class with ExecuteAsync, excluding file header | 20 | 1,217 |
| Full plan with shared section | 68 | 3,550 |
| Full method with shared section and file header | 77 | 4,104 |
| Experimental authoring support, once per library | 94 | 5,159 |

The support count includes DurableBody, WorkflowContext, WorkflowTask and Outcomes. Both forms need one service, pool, job, handler, workflow, signal, five node keys and nine binding identifiers. Both declare the same schemas and versions. The method repeats the producer and result schema in the slot attribute, names the persisted member, supplies the reducer owner and uses five nameof expressions. The developer can see the receipt in the timeout branch, but the call provides less type checking for the failure reducers. The generator must recover that checking. The private compiler also has to validate the shape of the helper methods. A logically equivalent change to a reader can fall outside this small grammar.

## Runtime experiment

The fixture sets a 512-byte receipt limit and 2,048-byte whole-state limit before measuring either form. These small UTF-8 budgets exercise boundary conditions without allocating transport-sized payloads. They apply only to this experiment. The graph and production transport limits remain unchanged.

The [size tests](../../tests/bifrost-imperative-probe/Recovery/InvoiceScenarios.cs) count compact UTF-8 before PostgreSQL rewrites JSONB. They pad a real message ID or collection ID with ASCII and repeat the limit and overflow cases with an unescaped `é`. The smallest example uses a one-character message ID, a fixed balance and deadline and an empty collection ID. These minima describe this fixture.

| Boundary | Accepted bytes | Rejected |
| --- | --- | --- |
| Worker receipt | 29, 511, 512 | Zero, 513, truncated JSON, missing or wrong version, empty message ID |
| State entering the payment wait | 131, 2,047, 2,048 | Zero, 2,049, truncated JSON, missing receipt or wrong version |

These checks protect different commits. The result reader checks the worker payload before the outcome writer commits. Truncated input can fail during JSON parsing before the writer is called. A rejected result leaves no outcome or outcome-to-effect link. After a valid result commits, the generated success reducer builds the checkpoint. A fixture serializer checks those bytes inside the continuation transaction. A rejected checkpoint retains the worker's result and exact effect link for recovery. Every rejected attempt checks the run revision, cursor, current invocation, state, visit fence, intent count and already observed effect. No test assumes rollback can undo an external action.

## Build evidence

The compiler tests ran on .NET 10 and 11 with Microsoft.CodeAnalysis.CSharp 4.14.0. Both installed SDKs (10.0.303 and 11.0.100) also compiled an external consumer from the local feed with the same invoice digest. For this extra check, copy Controls/Invoice.cs and Invoice/Reminder.cs into the enabled consumer in [the guard script](../../scripts/verify-imperative-probe.sh), define IMPERATIVE_BODY and read `Bifrost.ImperativeProbe.Billing.CompiledService.Digest`. The disabled consumer tests the guard alone.

The LevelUp.Bifrost package retained all 18 entries outside NuGet's generated package metadata directory. Comparing release builds before and after the compiler hook with System.Reflection.Metadata found identical ordered type names, method signatures and method IL in the production generator and both core DLLs. The raw DLLs and package manifest differed across checkouts. This comparison does not assert byte-identical archives.

## Faults and outcomes

The [recovery suite](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ImperativeInvoice.cs) drives real PostgreSQL 16. It terminates one workflow host after grace is committed, another after admission with no result and a third during the payment wait. A fourth host reopens the same run and expires the wait. The run ID survives all three deaths. Its recorded message ID is `message-42`, available in both the authorized snapshot and stored state before expiration. Timeout moves it to CollectionId and clears the receipt. The tests advance test cursors after checking their scheduled intervals. They do not wait ten wall-clock days or restart the database server.

| Scenario | Committed observation in both forms |
| --- | --- |
| Buffered payment | Revision 3, balance 0. SignalBuffered precedes SleepCompleted. |
| Active payment after injected failure | Revision 4, balance 0. The failed delivery rolled back. A retry consumed it once. |
| Payment wins the lock before the deadline | Revision 4, SignalConsumed. The competing expiry and its repeat see the signaled cursor. |
| Timeout wins | Revision 4, SignalTimedOut. Balance remains 50. Late delivery is ignored. |
| Cancellation during payment | Revision 4, CancellationRequested. Typed completion is cancelled. The last reminded state still contains the receipt. |
| Supervised retry | Two distinct launches share one effect identity. The failed attempt records no success and the next produces one result. |

The competing transactions overlap at a barrier under the generation lock. The tests select both orders deliberately. Identical delivery keys and bodies replay as duplicates. Changing the body under the same key produces a conflict. A foreign tenant cannot retrieve the run. Revoking access blocks snapshot, history, payment and cancellation on the existing handle without moving the revision. The checks read PostgreSQL directly only as privileged test observers. The local comparison runs uninterrupted with virtual time. A local result cannot prove restart safety.

The size suite ran nine checkpoint scenarios and thirteen rejected attempts per form per target. All 52 rejections preserved run and effect revisions. The four raw size captures were each 2,262 bytes with SHA-256 `1edb66b7116479e2edcc55bdaa352a185c91140a7ccffd632e2d56adc161d2fe`.

## Repeat the comparison

Use a disposable PostgreSQL instance with database creation rights, following the environment in [durable validation](../../scripts/ci/durable-validation.sh). Keep the recovery witness on its own instance. Run each target in a fresh evidence directory.

```bash
for tfm in net10.0 net11.0; do
  export BIFROST_PROBE_EVIDENCE="$PWD/artifacts/invoice/$tfm"
  dotnet run --project tests/Bifrost.Generators.Tests -c Release -p:BifrostMultiTarget=true -f "$tfm" -- \
    --treenode-filter '/*/*/(ImperativeBaselineTests|ImperativeInvoiceTests)/*'
  dotnet run --project tests/Bifrost.Durable.Tests -c Release -p:BifrostMultiTarget=true -f "$tfm" -- \
    --treenode-filter '/*/*/WorkflowCoordinatorTests/(ImperativeInvoice*|ImperativeSize*)'
done
```

## First decision

**Continue the experiment through branching and evolution. Keep Flow as the default.** The invoice demonstrates recovery and graph equivalence, but declaring the result slot and binding names outweighs the syntax saved. Named, typed reducer arguments would help both forms. The method needs a clear explanation of how the updated state becomes visible after a dispatch. Cancellation also requires an explicit data retention decision. Even a successful payment comparison says nothing about the separate timed approval discrepancy. Exclude that case from any adoption claim until the local runner and PostgreSQL agree.
