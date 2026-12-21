# PR Assurance

The host loads the generated format 4 program. Ingress derives the review and repair operation keys from the authenticated snapshot. The start policy verifies the keys and rejects an initial state carrying evidence or a candidate. The terminal message decoder checks each artifact and winning decision before the kernel commits a receipt. Use a fresh sample database for the new state shapes.

The ingress validates the installation and repository grant, normalizes the contribution, and starts `AssuranceDefinition.Workflows.ReviewGenerationV1` through the scoped `IWorkflowClient`. The stable delivery key includes the trusted installation, repository, pull request and review generation. A redelivery after a newer generation returns the original receipt while the newer review keeps publication authority.

The PR Assurance sample accepts trusted pull request generations, dispatches a typed static review, and verifies the worker's private content-addressed report. A separate publisher checks the active generation and live pull request head and base before writing a neutral GitHub check. It verifies the check and live revision again after publication.

The [review](ReviewGeneration.cs) and [repair](RepairFinding.cs) workflows share the same PR generation fence. The sample supports one repair finding per generation: tabs in the reviewed summary. Spend approval releases the scoped worker registered as `jobs.For(AssuranceDefinition.Jobs.PreparePatchV1).Use<PreparePatchWorker>()`. It writes a private candidate with the reviewed head, the original summary digest, and a proposed summary with spaces. The dispatcher verifies the artifact and the coordinator attaches it to the repair state before opening patch approval. Both approval gates expire after 24 hours.

Review completion emits `ReviewAssessed` with the verified evidence. Patch approval emits `PatchAuthorized` with the approved artifact and its winning apply decision. Rejection or expiry at either gate emits `RepairClosed`. All three travel through the durable PostgreSQL queue to the Wolverine case handler. It records one case update per emission ID. Only an approved patch creates a publication intent. The existing advisory publisher owns the GitHub check. [Messages and case handler](AssuranceTerminalMessages.cs)

## Verify locally

Set `BIFROST_ALLOCATION_TEST_CONN` to a PostgreSQL test server and an account with permission to create databases. The fixture creates and removes its own database and evidence directory. Its local runner starts the actual `--worker` process for each issued assignment. It uses a controlled GitHub HTTP endpoint.

```sh
dotnet build samples/Bifrost.PrAssurance/Bifrost.PrAssurance.csproj -c Release
dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Bifrost.PrAssurance.dll --check-definition
dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Bifrost.PrAssurance.dll --verify
```

The definition check compares the property declarations for both workflows with the portable JSON and generated coordinator manifest. It also checks the original review-only graph against its saved definition. The fixture covers intake replay, isolated launch response loss, new generations under saturation, admission and publication pauses, stale head and base, and one neutral advisory check after a lost publication response.

The verification waits for the case handler to commit, then checks the delivered message, original receipt, winning decision and publication intent.

| Spend decision | Patch decision | Observed result |
| --- | --- | --- |
| Approve | Approve | One worker launch. `PatchAuthorized` records one intent for the approved candidate. |
| Reject | — | Zero worker launches. `RepairClosed` identifies the spend decision. |
| Approve | Reject | One worker launch. `RepairClosed` identifies the apply decision. |

The verification also retries each decision with the same ID, tries each gate with the other gate’s grant, and supersedes a review while its spend gate is open.

The public terminal regression suite exercises a winning approval, a durable case handler and a publisher command across process crashes. Its decision record includes the versioned review and repair graphs and the commands to reproduce the proof. [Durable terminal emission](../../docs/adrs/2026-12-06-durable-terminal-emission.md)

## Open a run in Aspire

Use a **dedicated local PostgreSQL database**. The interactive demo migrates that database and runs the coordinator, dispatcher and an isolated worker. It writes real review, approval and emission records. The terminal projection records a publication intent; the demonstration does not publish to GitHub.

Set these environment variables in both terminals.

| Setting | Example or purpose |
| --- | --- |
| `BIFROST_ASSURANCE_POSTGRES` | Connection string for the sample database |
| `BIFROST_ASSURANCE_TENANT` | `fixture-team` |
| `BIFROST_ASSURANCE_INSTALLATION` | `107` |
| `BIFROST_ASSURANCE_REPOSITORY` | `fixture/notes` |
| `BIFROST_ASSURANCE_VIEWER_PASSWORD` | A locally generated password for the read-only viewer |

Start the AppHost in one terminal and the interactive demonstration in the other.

```sh
dotnet run --project samples/Bifrost.PrAssurance.AppHost

dotnet run --project samples/Bifrost.PrAssurance -c Release -- --viewer-demo
```

From the Aspire dashboard open **pr-assurance-viewer → Workflow history**. Sign in as `viewer` with the configured password. The demo prints the pull number and generation in its two run paths. Open **Repair finding** while the terminal is waiting at `authorize-repair`. Enter `approve` at that gate to see the isolated worker attempt and the next gate, `approve-patch`. Enter `approve` again to see the terminal message committed. A `reject` at either prompt closes the repair. **Review generation** shows the preceding review worker and assessment emission for the same pull and generation.

Bookmark the run or save its pull number and generation. Restart the AppHost with the same settings and open that run again. The viewer reads its ordered history from PostgreSQL; it reconnects live streams after the last received sequence. A committed terminal emission records the outbox transaction. The case handler separately verifies and processes delivery. The graph is rendered from compiled transitions when the run's stored digest matches the available definition. Runs created before history capture can have incomplete histories.

The viewer also runs without Aspire via `dotnet run --project samples/Bifrost.PrAssurance -- --viewer`. It listens only on loopback and defaults to port 5088. `BIFROST_ASSURANCE_VIEWER_PORT` overrides the port. Grant a deployed viewer's database account read access to the sample's workflow tables. Each viewer instance serves one configured tenant, installation and repository. The executable `--verify` fixture checks live events as the gates advance, restarts the viewer process and compares its persisted entries to the live stream.

## Run the roles

| Command | Purpose |
| --- | --- |
| `--migrate` | Provisions workflow, supervisor, and advisory storage. |
| `--ingest EVENT.json` | Accepts a normalized trusted event containing repository, pull number, head, base, policy, generation, summary, original UTC receive time, and admission deadline. Preserve it on redelivery. |
| `--coordinator` | Receives durable outcomes and selects the verified report for the matching generation. |
| `--ingress` | Runs the coordinator with a direct HTTPS intake for authenticated review deliveries. |
| `--dispatcher` | Admits pending visits, claims linked work, and polls the trusted supervisor. |
| `--worker ASSIGNMENT.json` | Runs a pinned review or repair assignment through its scoped worker binding and returns its observation. |
| `--repair SNAPSHOT.json` | Starts or recovers repair of the tab finding from the current completed review. Returns the current node and cursor. |
| `--repair-status SNAPSHOT.json` | Reads the node, cursor and candidate artifact reference. |
| `--decide-repair SNAPSHOT.json CURSOR_ID DECISION_ID approve\|reject` | Records a decision for that exact gate and returns the winning receipt. |
| `--publish SNAPSHOT.json` | Reconciles a neutral advisory check using the snapshot emitted by ingress. |

Set `BIFROST_ASSURANCE_POSTGRES` for roles that use the database. Ingress and publisher receive their approved scope through `BIFROST_ASSURANCE_TENANT`, `BIFROST_ASSURANCE_INSTALLATION`, and `BIFROST_ASSURANCE_REPOSITORY`. `BIFROST_ASSURANCE_CAPACITY` defaults to 16.

Set `BIFROST_ASSURANCE_EVIDENCE` on worker, dispatcher, and publisher. The worker writes immutable objects. The dispatcher and publisher read them. The dispatcher also uses `BIFROST_ASSURANCE_LAUNCHER_URL`, `BIFROST_ASSURANCE_LAUNCHER_TOKEN`, `BIFROST_ASSURANCE_BUDGET`, `BIFROST_ASSURANCE_SPEND`, and `BIFROST_ASSURANCE_SPEND_PER_LAUNCH`. Its private HTTPS runner must implement launch authority verification, idempotent lookup and start, and retirement tombstones. Deploy the worker binary pinned by the dispatcher activation. Only the publisher receives `BIFROST_ASSURANCE_GITHUB_INSTALLATION_TOKEN` and `BIFROST_ASSURANCE_GITHUB_APP_ID`. Configure its GitHub App with pull request read and checks write access for the authorized repository.

Set `BIFROST_ASSURANCE_PAUSE_ADMISSION=1` on dispatchers or `BIFROST_ASSURANCE_PAUSE_PUBLICATION=1` on publishers. The host reads each control at startup. The shared effect journal records the send authorization against the exact successful workflow revision before the publisher calls GitHub. The publisher reconciles a lost response using the original slot, reviewed head, check ID, and fingerprint. An empty lookup leaves the send unresolved. A later generation waits for exact evidence of the earlier send before it can write to the same destination.


### Step through repair

Use the trusted local operator commands with the tenant, installation and repository settings described above. The operator deployment supplies `BIFROST_ASSURANCE_OPERATOR` and the deciding operator’s `BIFROST_ASSURANCE_OPERATOR_GRANT`. Keep the coordinator and dispatcher running. Use the snapshot produced by `--ingest` for a completed review whose summary contains a tab.

1. Run `--repair SNAPSHOT.json` and save the `authorize-repair` cursor ID. The repair admission deadline is fixed at 48 hours after the original review intake.
2. With the `assurance.repair.spend` grant, run `--decide-repair SNAPSHOT.json SPEND_CURSOR DECISION_ID approve`. Use a fresh UUID for each decision and reuse it when retrying that decision.
3. Run `--repair-status SNAPSHOT.json` until `approve-patch` appears. Inspect the private JSON file named by `candidate.artifact.sha256` under `BIFROST_ASSURANCE_EVIDENCE`. Verify its snapshot, original digest and proposed text.
4. With the `assurance.repair.apply` grant, run `--decide-repair SNAPSHOT.json PATCH_CURSOR NEW_DECISION_ID approve` or use `reject`. The receipt identifies the actor, winning decision and outcome. A closed workflow has a null next node.

The combined service has a new graph digest. Use fresh sample storage for the demo. Deployments with existing runs need their original graph, binaries and activation readers until those runs drain.

### Authenticated review intake

The `--ingress` role accepts the existing normalized review event as JSON at `POST /assurance/v1/reviews`. A delivery identifies the repository, pull request, head and base SHAs, policy, generation, summary, and the original intake time and deadline. The listener terminates mutual TLS itself. Configure the trusted sender using `BIFROST_ASSURANCE_CLIENT_CERTIFICATE_SHA256`, `BIFROST_ASSURANCE_INGRESS_ACTOR` and the existing tenant, installation and repository settings. The request body supplies no actor, tenant or installation authority.

Set `BIFROST_ASSURANCE_LISTEN_ADDRESS`, `BIFROST_ASSURANCE_LISTEN_PORT` and `BIFROST_ASSURANCE_SERVER_CERTIFICATE` to the private listener and its PKCS#12 server certificate. Supply its password through the host's secret configuration under `BIFROST_ASSURANCE_SERVER_CERTIFICATE_PASSWORD` when required.

The route responds with HTTP 202 and the durable invocation ID after the workflow start commits. An exact redelivery receives the original ID. A conflicting or unseen older generation returns HTTP 409. The existing file ingress continues to serve trusted local use. The upstream classifier also needs its own versioned event, sending identity and repository-to-installation mapping before it can use a production receiver contract.
