# LevelUp.Bifrost.Durable.Wolverine

Opt-in Wolverine PostgreSQL transactional outbox and durable inbox adapter for `LevelUp.Bifrost.Durable`.

`LevelUp.Bifrost.Durable` runs its workflow kernel, allocator, supervisor, and internal durable message transport directly on PostgreSQL (`Npgsql` + `LevelUp.Bifrost.Schema`) with zero Wolverine or Marten dependencies. Add `LevelUp.Bifrost.Durable.Wolverine` when a host publishes external `IWorkflowTerminalMessage` envelopes through Wolverine's PostgreSQL transactional outbox (`DatabaseEnvelopeTransaction` + `DurabilityAgent`), declares `WolverineRole` / `TerminalRoutes`, or consumes inbound Wolverine queues with PostgreSQL durable inbox deduplication.

## Host registration

<!-- snippet: durable-wolverine-host -->
```csharp
builder.UseWolverine(options =>
{
    var schemas = new DurableWorkflowSchemas
    {
        Documents = "app_docs",
        Messages = "app_messages",
        Queues = "app_queues",
    };

    options.UseBifrostDurableWorkflow(connectionString, schemas, coordinator, dispatcher, worker);
    options.AddBifrostWolverineMessaging();
    options.UseBifrostWorkflowSupervisor();
});
```

When `options.AddBifrostWolverineMessaging()` is registered, `WolverineTransactionOutbox`, `WolverineDurableInboxTransaction`, and `WolverineTerminalOutboxEmitter` replace the built-in internal SQL transport, keeping `PostgresDurableMessageTransport`'s background drain loop dormant.

### Admission polling

The Wolverine adapter checks for new admissions every 100 ms while idle. With a supervisor configured through the PostgreSQL builder, it moves due scheduled admissions and deletes expired messages on the supervisor interval, bounded to 100–500 ms. Allow for this polling delay when setting a capacity retry deadline. Registration without a polling policy retains the 100 ms maintenance interval.
