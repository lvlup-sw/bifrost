# PR Assurance

The PR Assurance sample accepts trusted pull request generations, dispatches a typed static review, and verifies the worker's private content-addressed report. A separate publisher checks the active generation and live pull request head and base before writing a neutral GitHub check. It verifies the check and live revision again after publication.

## Verify locally

Set `STRATEGOS_ALLOCATION_TEST_CONN` to a PostgreSQL test server and an account with permission to create databases. The fixture creates and removes its own database and evidence directory. It uses an in-process worker runner and a controlled GitHub HTTP endpoint.

```sh
dotnet build samples/Strategos.PrAssurance/Strategos.PrAssurance.csproj -c Release
dotnet samples/Strategos.PrAssurance/bin/Release/net10.0/Strategos.PrAssurance.dll --check-definition
dotnet samples/Strategos.PrAssurance/bin/Release/net10.0/Strategos.PrAssurance.dll --verify
```

The definition check compares the fluent C# declaration, the portable JSON declaration, and the generated coordinator manifest. The fixture covers intake replay, isolated launch response loss, new generations under saturation, admission and publication pauses, stale head and base, and one neutral advisory check after a lost publication response.

## Run the roles

| Command | Purpose |
| --- | --- |
| `--migrate` | Provisions workflow, supervisor, and advisory storage. |
| `--ingest EVENT.json` | Accepts a normalized trusted event containing repository, pull number, head, base, policy, generation, summary, original UTC receive time, and admission deadline. Preserve it on redelivery. |
| `--coordinator` | Receives durable outcomes and selects the verified report for the matching generation. |
| `--dispatcher` | Admits pending visits, claims linked work, and polls the trusted supervisor. |
| `--worker ASSIGNMENT.json` | Runs a pinned assignment and emits its observation. |
| `--publish SNAPSHOT.json` | Reconciles a neutral advisory check using the snapshot emitted by ingress. |

Set `STRATEGOS_ASSURANCE_POSTGRES` for roles that use the database. Ingress and publisher receive their approved scope through `STRATEGOS_ASSURANCE_TENANT`, `STRATEGOS_ASSURANCE_INSTALLATION`, and `STRATEGOS_ASSURANCE_REPOSITORY`. `STRATEGOS_ASSURANCE_CAPACITY` defaults to 16.

Set `STRATEGOS_ASSURANCE_EVIDENCE` on worker, dispatcher, and publisher. The worker writes immutable objects. The dispatcher and publisher read them. The dispatcher also uses `STRATEGOS_ASSURANCE_LAUNCHER_URL`, `STRATEGOS_ASSURANCE_LAUNCHER_TOKEN`, `STRATEGOS_ASSURANCE_BUDGET`, `STRATEGOS_ASSURANCE_SPEND`, and `STRATEGOS_ASSURANCE_SPEND_PER_LAUNCH`. Its private HTTPS runner must implement launch authority verification, idempotent lookup and start, and retirement tombstones. Deploy the worker binary pinned by the dispatcher activation. Only the publisher receives `STRATEGOS_ASSURANCE_GITHUB_INSTALLATION_TOKEN` and `STRATEGOS_ASSURANCE_GITHUB_APP_ID`. Configure its GitHub App with pull request read and checks write access for the authorized repository.

Set `STRATEGOS_ASSURANCE_PAUSE_ADMISSION=1` on dispatchers or `STRATEGOS_ASSURANCE_PAUSE_PUBLICATION=1` on publishers. The host reads each control at startup. The shared effect journal records the send authorization against the exact successful workflow revision before the publisher calls GitHub. The publisher reconciles a lost response using the original slot, reviewed head, check ID, and fingerprint. An empty lookup leaves the send unresolved. A later generation waits for exact evidence of the earlier send before it can write to the same destination.
