# Transactional EF Core producers

Use one producer store per trusted tenant mapping. The application owns each Npgsql data source. Provision the application tables and the Bifrost workflow store first. Run `ProducerStore.InstallAsync` with migration privileges before enabling writers. The producer schema stores command identities and serialized outbox deliveries. Keep both tables during rollback. Removing command rows can allow a retry to repeat business writes.

Register tenant mappings with `AddProducerTenant` and context types with `AddProducerModule<TContext>`. Select exactly one outbox owner. The host validates this at startup. Resolve the producer from the authenticated principal with `ProducerDirectory.Resolve` after validating the tenant claim at the application boundary. Never build a connection string from the request.

<!-- snippet: ef-producer -->
```csharp
var store = producers.Resolve(user);
await store.ExecuteAsync(authenticatedTenant, commandId, async session =>
{
    await using var orders = openOrders(session.Connection);
    await session.EnlistAsync(orders, cancellationToken);
    orders.Add(order);
    await orders.SaveChangesAsync(cancellationToken);
    await session.PublishAsync(orders, new ProducerEvent(
        "order-created", order.CustomerKey, "checkout", JsonSerializer.Serialize(order)), cancellationToken);
}, cancellationToken);
```

Construct contexts with `UseNpgsql(connection)` and leave the connection open. Enlist each before its first repository call. Use fresh contexts for a retry. Do not commit, dispose or replace the connection or transaction. Flush database-generated values before serializing events. Keep event order deterministic. Use a unique command ID for each logical operation and reuse it only for retries of that operation. A repeated committed ID skips the callback even if its input changed. Reads of the command table must use the authoritative primary.

With no ambient scope, the adapter owns a read-committed transaction. Use `StageWorkflowAsync` for caller-owned workflow starts and admissions. Check the result inside the callback and throw on refusal. Return the associated commit handle for delivery after commit. Use `CompleteAsync` to bind business writes to an applied lease outcome. A stale lease or a different store aborts the write. The independent recovery fence still applies. For application-owned Marten streams, use the same store and call `TryAppendAsync` before admission. Handle a version mismatch as a conflict. Let all staging failures escape the callback.

With `ExecuteAsync` inside an async `TransactionScope`, put every repository call in a single producer session. Enable Npgsql enlistment and use one resource. The adapter rejects a second producer session. The outer scope decides durability and event cleanup. EF does not expose the ambient Npgsql transaction handle, so this mode stages serialized intents only. Delivery requires a separate relay after commit. Use the single-resource option below for direct starts, stream appends and lease completions. An outbox row alone proves no downstream effect. Deduplicate at the receiver using the delivery ID.

Use nonthrowing in-memory cleanup actions. A failure during post-commit cleanup cannot undo a confirmed write. If an acknowledgment is lost, reconcile the original command identity before retrying. Avoid including credentials or sensitive application data in ordering keys, origins or occurrence identifiers.

## Producer concurrency and transaction scope

Use `SagaMapping.UseSagaVersion(entity.Property(row => row.Version))` on an application-owned EF state row with a `uint` property. PostgreSQL supplies the version through `xmin`. On `DbUpdateConcurrencyException`, abandon the transaction and reload the state before computing another transition. The application defines the state machine.

Use `ExecuteOrderedAsync` for transfers. Supply both account keys and all outbox ordering keys before touching rows. Every participating writer must use the same tenant and resource naming convention. The store locks distinct keys in database order, then invokes the callback. Unrelated locks or uncoordinated SQL can still deadlock. Keep retries bounded and put external effects in the outbox.

Use `ExecuteInScopeAsync` inside an async-flow-enabled, read-committed `TransactionScope` for a workflow start or lease completion. The adapter enlists one explicit PostgreSQL transaction as the single resource and refuses promotion. Inside the callback ambient auto-enlistment is suppressed. Use only `session.Connection` and enlist all contexts through the session. An independent connection can commit outside this scope. Let failures escape. Dispose the outer scope without calling `Complete` to roll back. A true return means staged until the outer scope commits. Use short scopes and nonthrowing post-commit callbacks. Reconcile uncertain outcomes by command ID.
