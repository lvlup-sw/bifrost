# SQLite outbox producer

The producer stores an already-issued Bifrost job request and its Wolverine envelope in one SQLite transaction. Run it against a Bifrost service that has issued the visit and authorized the producer. Set `BIFROST_SAMPLE_BEARER_TOKEN` in the environment of both commands when the service uses bearer authentication.

```bash
dotnet run --project samples/Strategos.Wolverine -- enqueue producer.sqlite http://localhost:5000 issued-request.json
dotnet run --project samples/Strategos.Wolverine -- run producer.sqlite http://localhost:5000
```

Use the complete `JobRequestV1` JSON for the issued visit. The producer keeps the original operation key, deadline, tenant, and input together in the SQLite business row and outgoing message. It records a work ID only after the client reads a matching receipt. Use the same database on restart to resume outstanding deliveries. To keep the producer running after a new enqueue, add `--foreground`.

The service remains responsible for workflow ingress, visit identity, and authorization. This sample covers the standalone preview producer and admission recovery.

## Approved invoice tracking

An approved workflow can issue a version 1 `send-invoice` visit. Save its original `JobRequestV1` and give it to the producer.

```bash
dotnet run --project samples/Strategos.Wolverine -- approve-invoice producer.sqlite http://localhost:5000 issued-invoice.json --foreground
```

The producer commits the invoice tracking row and delivery envelope together. An exact replay of the issued visit keeps the same row and operation. An altered request for that visit is refused.

The producer records the original work ID, then reads its authorized, retained status with a durable Wolverine message. A restart resumes the same status checks. When an operator resolves work under review, the producer can record the new revision on the same work ID. If the service no longer returns the original receipt, the producer records review and stops polling that invoice. Reconciliation reads status for the original invoice only.

Use the regular `run` command to reopen the database. The coordinator still owns approval and issuance. A distinct rerun needs a service-issued and verifiable parent and root work reference.
