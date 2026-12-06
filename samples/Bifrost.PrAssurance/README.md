# PR Assurance

The ingress validates the installation and repository grant, normalizes the contribution, and starts `AssuranceDefinition.Workflows.ReviewGenerationV1` through the scoped `IWorkflowClient`. The stable delivery key includes the trusted installation, repository, pull request and review generation. A redelivery after a newer generation returns the original receipt while the newer review keeps publication authority.

The PR Assurance sample accepts trusted pull request generations, dispatches a typed static review, and verifies the worker's private content-addressed report. A separate publisher checks the active generation and live pull request head and base before writing a neutral GitHub check. It verifies the check and live revision again after publication.

The review route in [ReviewGeneration.cs](ReviewGeneration.cs) uses named node properties. The definition check compares the compiled graph with its original fluent declaration and portable JSON.

## Verify locally

Set `STRATEGOS_ALLOCATION_TEST_CONN` to a PostgreSQL test server and an account with permission to create databases. The fixture creates and removes its own database and evidence directory. It uses an in-process worker runner and a controlled GitHub HTTP endpoint.

```sh
dotnet build samples/Bifrost.PrAssurance/Strategos.PrAssurance.csproj -c Release
dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Strategos.PrAssurance.dll --check-definition
dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Strategos.PrAssurance.dll --verify
```

The definition check compares the fluent C# declaration, the portable JSON declaration, and the generated coordinator manifest. The fixture covers intake replay, isolated launch response loss, new generations under saturation, admission and publication pauses, stale head and base, and one neutral advisory check after a lost publication response.

The terminal emission spike exercises a winning approval, a durable case handler and a publisher command across process crashes. Its decision record includes the proposed review and repair graphs and the commands to reproduce the proof. [Durable terminal emission](../../docs/adrs/2026-12-06-durable-terminal-emission.md)

## Run the roles

| Command | Purpose |
| --- | --- |
| `--migrate` | Provisions workflow, supervisor, and advisory storage. |
| `--ingest EVENT.json` | Accepts a normalized trusted event containing repository, pull number, head, base, policy, generation, summary, original UTC receive time, and admission deadline. Preserve it on redelivery. |
| `--coordinator` | Receives durable outcomes and selects the verified report for the matching generation. |
| `--ingress` | Runs the coordinator with a direct HTTPS intake for authenticated review deliveries. |
| `--dispatcher` | Admits pending visits, claims linked work, and polls the trusted supervisor. |
| `--worker ASSIGNMENT.json` | Runs a pinned assignment and emits its observation. |
| `--publish SNAPSHOT.json` | Reconciles a neutral advisory check using the snapshot emitted by ingress. |

Set `STRATEGOS_ASSURANCE_POSTGRES` for roles that use the database. Ingress and publisher receive their approved scope through `STRATEGOS_ASSURANCE_TENANT`, `STRATEGOS_ASSURANCE_INSTALLATION`, and `STRATEGOS_ASSURANCE_REPOSITORY`. `STRATEGOS_ASSURANCE_CAPACITY` defaults to 16.

Set `STRATEGOS_ASSURANCE_EVIDENCE` on worker, dispatcher, and publisher. The worker writes immutable objects. The dispatcher and publisher read them. The dispatcher also uses `STRATEGOS_ASSURANCE_LAUNCHER_URL`, `STRATEGOS_ASSURANCE_LAUNCHER_TOKEN`, `STRATEGOS_ASSURANCE_BUDGET`, `STRATEGOS_ASSURANCE_SPEND`, and `STRATEGOS_ASSURANCE_SPEND_PER_LAUNCH`. Its private HTTPS runner must implement launch authority verification, idempotent lookup and start, and retirement tombstones. Deploy the worker binary pinned by the dispatcher activation. Only the publisher receives `STRATEGOS_ASSURANCE_GITHUB_INSTALLATION_TOKEN` and `STRATEGOS_ASSURANCE_GITHUB_APP_ID`. Configure its GitHub App with pull request read and checks write access for the authorized repository.

Set `STRATEGOS_ASSURANCE_PAUSE_ADMISSION=1` on dispatchers or `STRATEGOS_ASSURANCE_PAUSE_PUBLICATION=1` on publishers. The host reads each control at startup. The shared effect journal records the send authorization against the exact successful workflow revision before the publisher calls GitHub. The publisher reconciles a lost response using the original slot, reviewed head, check ID, and fingerprint. An empty lookup leaves the send unresolved. A later generation waits for exact evidence of the earlier send before it can write to the same destination.


### Authenticated review intake

The `--ingress` role accepts the existing normalized review event as JSON at `POST /assurance/v1/reviews`. A delivery identifies the repository, pull request, head and base SHAs, policy, generation, summary, and the original intake time and deadline. The listener terminates mutual TLS itself. Configure the trusted sender using `STRATEGOS_ASSURANCE_CLIENT_CERTIFICATE_SHA256`, `STRATEGOS_ASSURANCE_INGRESS_ACTOR` and the existing tenant, installation and repository settings. The request body supplies no actor, tenant or installation authority.

Set `STRATEGOS_ASSURANCE_LISTEN_ADDRESS`, `STRATEGOS_ASSURANCE_LISTEN_PORT` and `STRATEGOS_ASSURANCE_SERVER_CERTIFICATE` to the private listener and its PKCS#12 server certificate. Supply its password through the host's secret configuration under `STRATEGOS_ASSURANCE_SERVER_CERTIFICATE_PASSWORD` when required.

The route responds with HTTP 202 and the durable invocation ID after the workflow start commits. An exact redelivery receives the original ID. A conflicting or unseen older generation returns HTTP 409. The existing file ingress continues to serve trusted local use. The upstream classifier also needs its own versioned event, sending identity and repository-to-installation mapping before it can use a production receiver contract.
