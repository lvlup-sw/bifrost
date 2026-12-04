# SQLite outbox producer

The producer stores an already-issued Bifrost job request and its Wolverine envelope in one SQLite transaction. Run it against a Bifrost service that has issued the visit and authorized the producer. Set `BIFROST_SAMPLE_BEARER_TOKEN` in the environment of both commands when the service uses bearer authentication.

```bash
dotnet run --project samples/Strategos.Wolverine -- enqueue producer.sqlite http://localhost:5000 issued-request.json
dotnet run --project samples/Strategos.Wolverine -- run producer.sqlite http://localhost:5000
```

Use the complete `JobRequestV1` JSON for the issued visit. The producer keeps the original operation key, deadline, tenant, and input together in the SQLite business row and outgoing message. It records a work ID only after the client reads a matching receipt. Use the same database on restart to resume outstanding deliveries. To keep the producer running after a new enqueue, add `--foreground`.

## Start a compiled workflow

Use `originate` when the application exposes an authenticated start route that returns an issued job.

```bash
dotnet run --project samples/Strategos.Wolverine -- originate producer.sqlite http://localhost:5000 /workflows/start workflow-input.json --foreground
```

The application defines the request format, verifies permission for the tenant, workflow, scope and generation, and binds its start route to `IssueBifrostWorkflowJobAsync` and the coordinator's `IssueWorkflowJobAsync`. Use a stable workflow identity and activation inputs for retries. If the start reply is lost or the producer exits before committing to SQLite, repeat the same start with the same authenticated actor and input. The coordinator replays the original issued visit, and the producer commits it to the outbox.

## Approved invoice tracking

An approved workflow can issue a version 1 `send-invoice` visit. Save its original `JobRequestV1` and give it to the producer.

```bash
dotnet run --project samples/Strategos.Wolverine -- approve-invoice producer.sqlite http://localhost:5000 issued-invoice.json --foreground
```

The producer commits the invoice tracking row and delivery envelope together. An exact replay of the issued visit keeps the same row and operation. An altered request for that visit is refused.

The producer records the original work ID, then reads its authorized, retained status with a durable Wolverine message. A restart resumes the same status checks. When an operator resolves work under review, the producer can record the new revision on the same work ID. If the service no longer returns the tracked receipt, the producer records review and stops polling that invoice.

Use `adopt-rerun` when the remote application has already issued a replacement and granted the producer access to its lineage.

```bash
dotnet run --project samples/Strategos.Wolverine -- adopt-rerun producer.sqlite http://localhost:5000 <invoice-invocation-id> <child-work-id>
```

The command verifies that the child continues the work currently under review and shares the original root. It saves the original and replacement receipts and switches the poll in one SQLite outbox transaction. The command only reads the remote service. Resume checks with `run` or pass `--foreground` to keep this process running. The application owns replacement issuance and any evidence needed to continue an external effect.
