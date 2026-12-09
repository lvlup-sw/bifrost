# Bifrost.Durable.Redis

Opt-in `StackExchange.Redis` Pub/Sub advisory wake backplane for Bifrost durable worker clusters (>64–100 nodes) that outgrow PostgreSQL's single `LISTEN`/`NOTIFY` queue lock.

## Features

- Coalesces burst wake notifications per pool/partition to prevent Pub/Sub storms
- Per-pool Redis Pub/Sub channels so workers only receive wake hints for pools they service
- Graceful degradation on Redis disconnect or transient errors with automatic PostgreSQL poll fallback and catch-up pulse on reconnect

> Redis is used strictly as an ephemeral, advisory wake hint via Pub/Sub. PostgreSQL + Marten + Wolverine remain the sole system of record for workflow durability, leasing, and fencing (Invariant U-1).

## Usage

<!-- snippet: redis-wake -->
```csharp
services.AddBifrostDurableRedisWake(options =>
{
    options.ConnectionString = configuration.GetConnectionString("Redis");
    options.ChannelPrefix = "bifrost:wake:";
    options.CoalesceWindow = TimeSpan.FromMilliseconds(2);
});
```

Register Redis on the workers that consume the hints. Producers must also opt into remote pool
notifications, or a committed reservation only pulses the local process and remote workers wait for
their PostgreSQL poll:

```csharp
// Producer: opt into remote pool notifications in the durable workflow registration.
opts.UseBifrostDurableWorkflow(
    connectionString,
    new DurableWorkflowSchemas { Documents = documentSchema, Messages = messageSchema, Queues = queueSchema },
    workflow => workflow.EnableRemotePoolNotify = true,
    roles);
opts.Services.AddBifrostDurableRedisWake(options =>
{
    options.ConnectionString = configuration.GetConnectionString("Redis");
});
```

Connection precedence is `ConnectionMultiplexerFactory`, then a registered `IConnectionMultiplexer`,
then `ConnectionString`; registration fails when none is configured. `NotifyAsync` completion does not
confirm that a hint was published (Redis may be unavailable); PostgreSQL polling remains the fallback.
