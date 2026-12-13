# A `bifrost-pr-delivery` template for pull request workflows

- **Date:** 2026-12-10
- **Status:** Proposed. Tracks [#505](https://github.com/lvlup-sw/bifrost/issues/505), part of lvlup-sw/.github#347.
- **Source:** issue #505; the "Why Bifrost", "Hosting" and "Who owns what" sections of `docs/designs/2026-12-09-autonomous-pr-delivery.md` in lvlup-sw/.github PR 345; `samples/Bifrost.PrAssurance`; and the #504 design `docs/designs/2026-12-10-bifrost-installation-docker-isolation.md`.
- **Base:** builds on #504 (`AddBifrostInstallation`, `LevelUp.Bifrost.WorkerRunner.Docker`, `LevelUp.Bifrost.WorkerRunner.Testing`, `WorkerIsolationProtocol`), PR 509.

## Design & Rationale

### Problem Statement

`samples/Bifrost.PrAssurance` shows the parts of a pull request workflow on Bifrost: intake keyed by the pull request, an isolated worker that returns a patch, a publisher, and a fence on the pull request head. It is a sample of 3,200 lines. It mixes those parts with a review ontology, two approval gates, a viewer, a GitHub check publisher and a long verification fixture. A user cannot start a new PR workflow from it without removing most of it, and it predates the #504 packages, so it wires the runner by hand.

The issue asks for a `dotnet new bifrost-pr-delivery` template: the quick start for PR workflows on Bifrost. It stays generic. It names no lvlup-sw service, App, repository or CI system.

### Chosen Approach

A second template in `LevelUp.Bifrost.Templates`, next to `bifrost-aspire`. It keeps the four parts of the sample and drops the rest. It uses the #504 packages for the installation, the runner and the Docker backend, so the generated solution runs end to end on a developer machine with Docker and no credentials.

The generated solution (`sourceName` `PrDelivery`) holds six projects:

| Project | Role |
|---|---|
| `PrDelivery.Catalog` | `[Service("pr-delivery")]` catalog: the `fixers` pool, the `prepare-patch` job and the `deliver-pull-request` workflow, and the shared records. |
| `PrDelivery.Coordinator` | Intake endpoint, durable coordinator and dispatcher roles, and the patch publisher. |
| `PrDelivery.Runner` | Trusted worker runner host on `MapBifrostTrustedWorkerRunner` with the Docker backend. |
| `PrDelivery.Worker` | The worker image: reads the request file, runs the patch handler, writes the result file. It has a `Dockerfile`. |
| `PrDelivery.AppHost` | `AddBifrostInstallation("delivery", …)` with the coordinator and runner. |
| `PrDelivery.Tests` | Tests for the head fence, the worker, the catalog, and the Docker backend conformance. |

### DR-1: The template instantiates a buildable solution

`dotnet new bifrost-pr-delivery -n Acme.Delivery` writes the six projects, a solution, central package versions and a README.

**Acceptance criteria:**
- `.template.config/template.json` has `identity` `LevelUp.Bifrost.Templates.PrDelivery`, `shortName` `bifrost-pr-delivery`, `sourceName` `PrDelivery`, and a `BifrostVersion` parameter that sets every `LevelUp.Bifrost*` package version.
- The instantiated solution builds with warnings as errors against the packed Bifrost packages from this commit.
- The template content names no lvlup-sw service, App, repository, CI system or credential.

### DR-2: Intake keys a run by repository, pull request and head

`POST /deliveries` takes a `PullRequestRevision` (repository `owner/name`, number, head SHA, base SHA) and the files to work on (path and content, bounded), and starts `deliver-pull-request`.

**Acceptance criteria:**
- The run scope is the repository and pull request number. The delivery key is the repository, number and head SHA. A redelivery of the same revision returns the first receipt and starts no second run.
- A new head SHA for the same pull request starts a new run.
- A request with a malformed repository, a non-positive number, a head or base that is not a 40-character lowercase hex SHA, no files, a file path that is absolute or has `..`, or content over the bound is refused with 400 and starts nothing.

### DR-3: An isolated worker returns a patch

The `prepare-patch` job runs in the worker image through the runner and the Docker backend. The template's handler is a placeholder that a user replaces with an agent: it removes trailing whitespace from each file.

**Acceptance criteria:**
- The worker reads `WorkerIsolationProtocol.RequestPath`, runs the handler through `AddBifrostDurableWorker`, and writes `WorkerIsolationProtocol.ResultPath`. It exits 0 only when it writes a result.
- The patch is a list of file edits. Each edit holds the path, the SHA-256 of the original content at the head, and the new content. A file the handler does not change has no edit.
- The worker refuses a request whose revision does not match the request address.
- The Docker backend that the runner uses passes every case of the #504 conformance kit in `PrDelivery.Tests`.

### DR-4: The publisher applies a patch only to the head it was built on

When the run ends, the terminal message `PatchReady` carries the revision and the patch. The publisher applies it through `IPullRequestHost`. The template ships `LocalGitPullRequestHost`, which treats branch `pr/<number>` of a local Git repository as the pull request.

**Acceptance criteria:**
- The publisher writes one commit on the pull request branch only when the live head equals the revision head and each edited file's content at that head has the recorded SHA-256. The branch moves with a compare-and-swap from the revision head (`git update-ref <ref> <new> <old>`).
- If the head moved, the publisher writes nothing and reports `Stale`.
- If an original digest differs, it writes nothing and reports `Conflict`.
- A repeated delivery of the same terminal message reports `AlreadyApplied` and writes no second commit. The commit carries the emission ID in a `Bifrost-Emission` trailer.
- An empty patch reports `NoChange` and writes nothing.

### DR-5: The AppHost composes the installation

**Acceptance criteria:**
- `PrDelivery.AppHost` calls `AddBifrostInstallation("delivery", new BifrostInstallationProjects(coordinator, runner))` and adds nothing that the installation already adds.
- The coordinator reaches the runner over the runner's HTTPS endpoint, and the runner reads its worker deployment manifest from a pinned path and SHA-256.

### DR-6: The repository checks the template

**Acceptance criteria:**
- A new test project, `tests/Bifrost.Templates.Tests`, links the template's sources and its tests and runs them against the repository projects in `dotnet test --solution bifrost.slnx`. It also checks the template metadata, each project file, the package version parameter, and that the content names no lvlup-sw service or credential.
- `scripts/verify-pr-delivery-template.sh` packs the Bifrost packages and the template to a local feed, installs the template, instantiates it, builds the result, and runs `PrDelivery.Tests`.
- `LevelUp.Bifrost.Templates` lists `bifrost-pr-delivery` in its README.

### DR-7: The templates package ships with the product release

Reed chose to publish `LevelUp.Bifrost.Templates` (decision D-1).

**Acceptance criteria:**
- `LevelUp.Bifrost.Templates` is a `nuget` row of the `product` profile in `eng/release/roster.json`, and `dotnet pack bifrost.slnx` produces it at the release version.
- It carries the repository URL and commit and the Apache-2.0 expression, as the other Apache packages do. A template package has no build output, so it has no symbols row.
- Each template's `BifrostVersion` parameter defaults to the version of the package that carries it.
- The release verifier, its verification fixture and the license check accept the packed archive set.

### Technical Design

**Catalog.** `DeliverPullRequest : WorkflowDefinition<DeliveryState>` is `StartWith(PreparePatch).FinishWith(PatchReady)`. `PreparePatch` is a `Dispatch<DeliveryState, PatchRequest, Patch>` on `prepare-patch` with an idempotent recovery, an operation key from the revision digest and an admission deadline from intake. `PatchReady` is an `End` that emits `PatchReady(EmissionId, Revision, Patch)` through the durable terminal route, as the sample's `PatchAuthorized` does. The graph has no approval gate: the source design puts no person after the PR opens, and a user adds `Approval` where they need one.

**Coordinator.** One process runs the coordinator and dispatcher roles on Wolverine, Marten and PostgreSQL from `BIFROST_WORKLOAD_CONNECTION`, the intake endpoint, and the `PatchReady` handler. The dispatcher calls the runner through `HttpIsolatedWorkerLauncher` at `BIFROST_WORKER_RUNNER` with a bearer token, and verifies results with `FileWorkerArtifactVerifier`. Intake starts runs through the scoped `IWorkflowClient`.

**Runner.** `TrustedWorkerRunner` over the workload and runner ledger databases, `AddBifrostDockerWorkerIsolation`, and the pinned deployment manifest. A bearer token policy guards the endpoints. The README shows how to build the worker image and write the manifest.

**Worker.** A console app. The image runs as a non-root user with no network, as the Docker backend requires.

**Head fence.** The fence is at the write, not only at the read. A check of the live head before the write still races a push. `git update-ref` with the old value makes the write fail when the head moved between the check and the write. A hosted Git service gives the same guarantee with its own precondition, for example a non-forced ref update.

**Verification.** The template's own projects stay outside `bifrost.slnx`, as `bifrost-aspire` does, because a user builds them against packages. `tests/Bifrost.Templates.Tests` compiles the template's source files by link with project references, so every repository build checks the code and runs its tests. The script is the packed-artifact probe for the package build, as `verify-basileus-smoke.sh` is for basileus.

### Integration Points

- Hierophant's `levelup-bifrost` template and the lvlup-sw delivery service start from this template and replace `LocalGitPullRequestHost` and the handler.
- `samples/Bifrost.PrAssurance` stays as it is. It remains the full sample.

### Non-goals

- Reviewers with `Fork` and `Join`, `AwaitSignal`, approval, merge and CI steps. The source design owns them in the delivery service.
- A GitHub host. It needs App credentials, which the generic template does not hold.

### Alternatives considered

- **Move the sample into the template.** The sample's ontology, viewer and gates are not part of a quick start, and the template would carry 3,000 lines that each user deletes.
- **Build the template content inside `bifrost.slnx` by project reference.** It would test a different build from the one a user runs, and the template would need two package modes.
- **A unified diff as the patch.** Applying a diff needs `git apply` and fuzz rules. Whole-file edits with an original digest give an exact conflict check and need no tool in the worker.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4",
    "DR-5",
    "DR-6",
    "DR-7"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Add the template skeleton, catalog and worker",
      "implements": [
        "DR-1",
        "DR-3"
      ],
      "blockedBy": [],
      "files": [
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/.template.config/template.json",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.slnx",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/Directory.Build.props",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/Directory.Packages.props",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Catalog/PrDelivery.Catalog.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Catalog/DeliveryCatalog.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Catalog/DeliverPullRequest.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Catalog/PullRequestRevision.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Worker/PrDelivery.Worker.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Worker/Program.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Worker/TrimTrailingWhitespaceHandler.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Worker/Dockerfile",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Tests/PrDelivery.Tests.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Tests/WorkerTests.cs",
        "tests/Bifrost.Templates.Tests/Bifrost.Templates.Tests.csproj",
        "bifrost.slnx"
      ],
      "testFiles": [
        "tests/Bifrost.Templates.Tests/PrDeliveryCatalogTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "unit",
      "acceptance": [
        "The catalog compiles through the Bifrost generator into one service with the prepare-patch job and the deliver-pull-request workflow.",
        "The worker reads the request file, writes a result file with one edit for each changed file and exits 0, and refuses a request whose revision does not match its address.",
        "template.json has the identity, short name, source name and BifrostVersion parameter that DR-1 names."
      ],
      "instructions": "Follow the bifrost-aspire template layout. Run the worker in tests with request and result paths in a temporary directory. tests/Bifrost.Templates.Tests links the template's catalog, worker and coordinator sources and its test files, so dotnet test --solution bifrost.slnx runs them against the repository projects.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Add intake, the coordinator host and the fenced publisher",
      "implements": [
        "DR-2",
        "DR-4"
      ],
      "blockedBy": [
        "T-01",
        "T-05"
      ],
      "files": [
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/PrDelivery.Coordinator.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/Program.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/DeliveryHost.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/DeliveryIntake.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/PatchPublisher.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/IPullRequestHost.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/LocalGitPullRequestHost.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Tests/HeadFenceTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Templates.Tests/PrDeliveryFenceTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Intake refuses each malformed input that DR-2 lists with 400, and a redelivery of the same revision returns the first delivery key.",
        "Against a real local Git repository the publisher reports Applied, Stale, Conflict, AlreadyApplied and NoChange as DR-4 states, and writes a commit only for Applied.",
        "A head push between the publisher's check and its write makes the write fail and leaves the pushed head in place."
      ],
      "instructions": "Test the fence with a real git repository in a temporary directory. Simulate the race by moving the branch after the read and before update-ref through a test hook.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Add the runner host and the AppHost",
      "implements": [
        "DR-3",
        "DR-5"
      ],
      "blockedBy": [
        "T-01",
        "T-02"
      ],
      "files": [
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Runner/PrDelivery.Runner.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Runner/Program.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.AppHost/PrDelivery.AppHost.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.AppHost/Program.cs",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Tests/DockerConformanceTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Templates.Tests/PrDeliveryHostTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The AppHost calls AddBifrostInstallation with the coordinator and runner projects.",
        "The runner maps MapBifrostTrustedWorkerRunner behind a bearer policy with the Docker backend and a pinned deployment manifest.",
        "The Docker backend passes every conformance case against a real Engine."
      ],
      "instructions": "Reuse the conformance target shape from the #504 getting-started scenario.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Check and document the template",
      "implements": [
        "DR-1",
        "DR-6"
      ],
      "blockedBy": [
        "T-02",
        "T-03"
      ],
      "files": [
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/README.md",
        "templates/Bifrost.Templates/README.md",
        "scripts/verify-pr-delivery-template.sh",
        "CHANGELOG.md"
      ],
      "testFiles": [
        "tests/Bifrost.Templates.Tests/PrDeliveryTemplateTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "The script packs the packages and the template, instantiates bifrost-pr-delivery, builds it with warnings as errors and passes PrDelivery.Tests.",
        "The repository test checks the template metadata and each project file.",
        "A search of the template content finds no lvlup-sw name, no repository of the organization and no credential."
      ],
      "instructions": "Model the script on verify-basileus-smoke.sh and pack-to-local-feed.sh.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Publish LevelUp.Bifrost.Templates with the product release",
      "implements": [
        "DR-7"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "eng/release/roster.json",
        "templates/Bifrost.Templates/Bifrost.Templates.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire/.template.config/template.json",
        "eng/Bifrost.Release/Program.cs",
        "tests/Bifrost.Release.Verification/Program.cs",
        "scripts/check-licenses.py"
      ],
      "testFiles": [
        "tests/Bifrost.Architecture.Tests/ReleaseRosterTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "dotnet pack bifrost.slnx with MinVerVersionOverride produces LevelUp.Bifrost.Templates at that version, with the repository URL and commit, under Apache-2.0, and with no symbols package.",
        "In the packed templates, each BifrostVersion parameter defaults to the package's own version.",
        "The roster test passes with the template package as a nuget row with no symbols row, and the release verifier and license check accept the packed archive set."
      ],
      "instructions": "Allow a symbols-free row only for a package of type Template. Run eng/Bifrost.Release against a pack directory to prove the archive set.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Publish LevelUp.Bifrost.Templates to nuget.org with the next release, so dotnet new install works without a clone?",
      "default": "Yes: add it to eng/release/roster.json.",
      "status": "answered",
      "tier": "fork",
      "answer": "Yes. Add LevelUp.Bifrost.Templates to eng/release/roster.json so it publishes with the next release.",
      "contrast": {
        "input": {
          "command": "dotnet new install LevelUp.Bifrost.Templates"
        },
        "optionA": "Installs bifrost-aspire and bifrost-pr-delivery from nuget.org.",
        "optionB": "Fails: users install from a clone with dotnet new install ./content/bifrost-pr-delivery.",
        "frame": "The template content is the same."
      },
      "appliesTo": [
        "DR-7"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Which pull request host does the template ship?",
      "default": "Only LocalGitPullRequestHost: credential-free and runnable end to end. Users write their own GitHub host on IPullRequestHost.",
      "status": "answered",
      "tier": "fork",
      "answer": "Local Git host only. Users write a GitHub host on IPullRequestHost.",
      "contrast": {
        "input": {
          "PatchReady": "revision at head H with one edit"
        },
        "optionA": "The template applies it to branch pr/N of a local Git repository with a compare-and-swap on H.",
        "optionB": "The template also ships a GitHub REST host that commits through the Git Data API with a non-forced ref update, and needs App credentials.",
        "frame": "Intake, worker and the IPullRequestHost seam are the same."
      },
      "appliesTo": [
        "DR-4"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Does the generated workflow have an approval gate before publication?",
      "default": "No gate: dispatch then end. The source design puts no person after a PR opens.",
      "status": "approved",
      "tier": "recommended",
      "appliesTo": [
        "DR-4"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "What form does the worker's patch take?",
      "default": "Whole-file edits, each with the original content SHA-256, not a unified diff.",
      "status": "approved",
      "tier": "recommended",
      "appliesTo": [
        "DR-3",
        "DR-4"
      ],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "What does the placeholder handler do?",
      "default": "Removes trailing whitespace from each file.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-01"
      ],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "How does intake authenticate a caller?",
      "default": "A bearer token from configuration, compared in constant time.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-02"
      ],
      "round": 1
    },
    {
      "id": "D-7",
      "question": "What package version does a generated solution reference by default?",
      "default": "The pack writes the template package's own version into each BifrostVersion default, so the template and the packages it references ship together.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-05"
      ],
      "round": 1
    }
  ]
}
```
