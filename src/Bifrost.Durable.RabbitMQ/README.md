# Ordered RabbitMQ delivery

Install the EF producer schema before enabling writers. An API replica uses only the producer package. It needs no queue listener, publisher, or broker credentials. Writers can continue to commit while publication is paused.

Run an independent Wolverine host for publication. Use `options.UseProducerRabbitMq(brokerUri, queues)` with an explicit list of pre-provisioned, durable RabbitMQ queues. Supply the same queues to `ConfirmedPublisher` and dispose it before stopping the host. Use `DeliveryWorker.InstallAsync` with migration permissions once per producer store. Run the worker with a restricted database account.

<!-- snippet: producer-rabbit -->
```csharp
options.UseProducerRabbitMq(brokerUri, ["order-created"]);
```

Call `DispatchOneAsync` repeatedly on a worker bound to one trusted tenant and database. Back off on an idle result. Run multiple callers to service independent keys. The worker claims the oldest outstanding item per tenant and key using a database lease. The lease should exceed the normal publish timeout. Stop claims first when draining a host. The next host can reclaim an expired lease. A stale worker cannot settle its successor's lease.

The direct Wolverine sender waits for a broker acknowledgment. A missing queue, rejected send or exhausted crash budget leaves the head eligible for retry or quarantined. A quarantine blocks only that key. Correct the routing or receiver issue first. Call `ReleaseAsync` with an authenticated operator principal carrying the tenant, a name identifier and the `bifrost=delivery.release` grant. The update and audit entry commit together. Releasing a delivery preserves its ID. Leave unresolved keys quarantined during a rollback.

A lost acknowledgment may cause duplicate delivery. Deserialize `ProducerDelivery` and use `DeliveryReceiver.ApplyAsync` with deduplication enabled to commit a local effect and inbox receipt in one PostgreSQL transaction. Acknowledge the broker after success, including the already-applied result. Disabling the inbox permits repeated effects. The inbox cannot make a remote service call atomic with PostgreSQL. Pass the stable delivery ID to receivers that support idempotency.

## Integration tests

Use a disposable PostgreSQL database with create-database permission and a private disposable RabbitMQ instance. Set `BIFROST_ALLOCATION_TEST_CONN` and `BIFROST_RABBITMQ_TEST_URI`. The acknowledgment-loss test requires a loopback AMQP endpoint without TLS so its test relay can withhold a confirmation. Run `dotnet run -c Release --project tests/Bifrost.Durable.Tests -- --treenode-filter '/*/*/ProducerTests/*'`. Check the summary for skipped tests.

## Retaining confirmed payloads

Run `DeliveryWorker.InstallAsync` during store setup or upgrade to add the partial retention index. Schedule this operation outside busy periods because building the index can block writes. Existing workers continue to work. After confirming receiver recovery requirements, call `PruneDeliveredAsync(retention, batchSize)` in bounded batches. It deletes only the worker tenant's confirmed payloads, starting the interval at settlement plus the retry delay. Use a positive interval in production. Keep a separate archive if operators need historical payloads. Turning off the cleanup job preserves remaining rows. Deleted payloads require a backup to restore.

The command receipt, inbox and release audit survive cleanup. A lost broker confirmation leaves an in-flight row recoverable even during PostgreSQL vacuum and analysis. Keep the receiver inbox through the broker redelivery window.
