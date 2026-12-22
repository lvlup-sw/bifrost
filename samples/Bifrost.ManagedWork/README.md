# Recover document indexing after a process crash

Bifrost owns the workflow. The sample compiles the portable `index` graph and runs its coordinator, dispatcher and worker against PostgreSQL. The worker uses an offline echo agent and stores the indexing result in SQLite. No cloud account or model credentials are needed.

## Run the checks

Set `BIFROST_MANAGED_WORK_POSTGRES` to a dedicated, disposable PostgreSQL database. The sample installs Bifrost storage on startup. The repository test services create and export this database for you.

```sh
eval "$(scripts/ci/test-services.sh)"
dotnet build -c Release samples/Bifrost.ManagedWork
dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Bifrost.ManagedWork.dll verify-replay
```

Use `--runtime native` for the workflow checks alone. Use `--boundary before` or `--boundary after` to select one crash point. The verifier prints the directory containing each SQLite store, saved run ID and process logs.

## What recovery proves

The submitter saves the admitted Bifrost run ID and exits abruptly inside the worker. The verifier checks SQLite at each crash point.

| Crash point | Effect rows at exit | Effect rows after recovery |
| --- | --- | --- |
| Before the worker writes | 0 | 1 |
| After the write commits and before the worker returns | 1 | 1 |

A fresh host reopens the same run by ID. Once the abandoned claim expires, Bifrost issues a new attempt with the original effect ID. The verifier checks the original input and operation ID, then reads the run history to confirm one start, one dispatch and one terminal success. The worker can run twice. SQLite enforces one effect per operation ID, and the handler rejects reuse with different input. This is why the job declares idempotent recovery.

## Transactional outbox

The separate `--runtime wolverine` check uses SQLite alone. It saves a document and an outgoing message in one EF Core transaction. The local queue delivers to a typed Bifrost job. The verifier checks redelivery across both crash points, acknowledgement of the original envelope, and rollback of both the document and the message on a failed transaction.
