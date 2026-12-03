# SQLite outbox producer

The producer stores an already-issued Bifrost job request and its Wolverine envelope in one SQLite transaction. Run it against a Bifrost service that has issued the visit and authorized the producer. Set `BIFROST_SAMPLE_BEARER_TOKEN` in the environment of both commands when the service uses bearer authentication.

```bash
dotnet run --project samples/Strategos.Wolverine -- enqueue producer.sqlite http://localhost:5000 issued-request.json
dotnet run --project samples/Strategos.Wolverine -- run producer.sqlite http://localhost:5000
```

Use the complete `JobRequestV1` JSON for the issued visit. The producer keeps the original operation key, deadline, tenant, and input together in the SQLite business row and outgoing message. It records a work ID only after the client reads a matching receipt. Use the same database on restart to resume outstanding deliveries. To keep the producer running after a new enqueue, add `--foreground`.

The service remains responsible for workflow ingress, visit identity, and authorization. This sample covers the standalone preview producer and admission recovery.
