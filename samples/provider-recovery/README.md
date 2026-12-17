# Recover an ordered batch after a lost provider response

[Run the scenario](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Combined.cs) with two Bifrost hosts and a real HTTP receiver. Use a disposable PostgreSQL cluster and a login that can create databases. Set `BIFROST_ALLOCATION_TEST_CONN` to its Npgsql connection string. Run from the repository root.

```sh
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/WorkflowCoordinatorTests/TwoTenantsRecoverOrderedBatchesDuringDrain' \
  --report-trx
```

The two tenants each submit two ordered batches. The receiver refuses the second position before the first and discards a duplicate. A durable sleep delays a child. Both tenants share a provider budget of five attempts and one concurrent send. The provider returns HTTP 429 with one second of cooldown. After the retry commits at the provider, the worker drains and loses the response. The other host must find the original provider receipt before releasing capacity.

The test checks four terminal results, four unique provider writes in order, five charged attempts and no late launch. A foreign tenant cannot resolve the review. A lookup with no evidence leaves the command in review. A stale resolution cannot apply twice.

## What to replace in an application

- The fixture supplies authenticated principals and a shared database. Provision the authority once and pin it in configuration. Keep the same command ID when switching workers. Supply a trusted lookup that checks tenant, destination, provider identity and the exact key.
- The test drives the receiver directly with ordered envelopes and uses a controlled HTTP provider. For broker transport run `SubmissionOrderSurvivesDelay` with a disposable `BIFROST_RABBITMQ_TEST_URI`. It uses a real RabbitMQ publisher, a delayed head and a receiver transaction. The [P0 sample](../operations-capacity/README.md) covers a lost publisher confirmation.
- A production adapter must persist independent effect authorization before sending. Use a receiver that supports the chosen key or an authoritative lookup. Without that contract, preserve uncertainty for an operator. The [external commit test](../../tests/Bifrost.Durable.Tests/WorkflowEffectJournalTests.Receiver.cs) kills a separate sender process under both receiver contracts.
- Read the [upgrade and recovery guide](../../docs/operations/p1-workflow-rollout.md) before enabling the options on existing workers.
