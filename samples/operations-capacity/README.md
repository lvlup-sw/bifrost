# Check capacity with a packaged client

Build with a directory containing one locally packed client and its matching contracts archive. The script creates a temporary .NET 10 project outside the repository and prints the client DLL path. Supply a base URL and pool, optionally followed by a fairness key. For a secured host, set `BIFROST_READ_TOKEN` from a secret store. The server derives the tenant from the authenticated principal.

```bash
export BIFROST_CAPACITY_CLIENT=$(bash samples/operations-capacity/build.sh "$feed")
dotnet "$BIFROST_CAPACITY_CLIENT" https://workflows.example.org supplier account-42
```

For the runnable [recurring import](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.RecurringImport.cs), use the repository root and disposable services. Set `BIFROST_ALLOCATION_TEST_CONN` to an Npgsql connection string for a PostgreSQL role that can create databases. Set `BIFROST_RECOVERY_CONTROL_TEST_CONN` to a separate PostgreSQL cluster. Set `BIFROST_RABBITMQ_TEST_URI` to a disposable loopback AMQP broker without TLS. The lost-confirmation fixture intercepts a broker frame and terminates a worker process. Never use production services.

```bash
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/*/(ClientCountsMatchLedger|RecurringImportSurvivesLostConfirmation)' --report-trx
```

Expect three passing cases. The capacity test invokes the packaged client at three checkpoints against a loopback test host. Without the environment variable it uses the project reference instead. The import runs twice, with optimized starts enabled and disabled. Each tenant schedules a purchase through EF. Only red stages an audit event. The test holds both calendar jobs active, drops the publisher confirmation, restarts the journal and verifies the next tick is skipped for each tenant. Two deliveries yield one inbox write. Two supervised claims then use the purchase IDs to contend for one supplier permit. Alternating HTTP replicas reconcile each tenant's occurrence and active count before and after settlement.

The sample controls the clock and hands the order IDs to the supervised workers in the fixture. It exercises real PostgreSQL, RabbitMQ and HTTP interfaces. Production hosts must supply their own dispatch loops, authenticated principals and broker topology. See the [deployment guide](../../docs/operations/p0-workflow-rollout.md).
