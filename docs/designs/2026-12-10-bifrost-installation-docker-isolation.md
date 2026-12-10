# Bifrost installation resource and local Docker worker isolation

- **Date:** 2026-12-10
- **Status:** Proposed. Tracks [#504](https://github.com/lvlup-sw/bifrost/issues/504), part of lvlup-sw/.github#347.
- **Source:** issue #504, and the "Hosting" and "Who owns what" sections of `docs/designs/2026-12-09-autonomous-pr-delivery.md` in lvlup-sw/.github PR 345.

## Design & Rationale

### Problem Statement

A durable Bifrost installation with isolated workers has four parts: a coordinator host, a trusted worker runner host, a workload PostgreSQL database and a separate runner ledger database. Today an AppHost wires each part by hand, and no `IWorkerIsolationBackend` ships with Bifrost. Every user must write a container adapter before a supervised job can run outside the process. The interface contract (launch-ID idempotency, durable stop tombstones, acceptance checks) is written only in XML comments, so no adapter can show that it meets it.

The first user is the lvlup-sw PR delivery service. It runs locally under Aspire with a Docker backend and in production with a Cloudflare Sandbox backend. Both backends must meet the same contract.

### Chosen Approach

Three additions, each in the package that owns its layer:

1. `AddBifrostInstallation` in `Bifrost.Aspire` composes the two hosts and their PostgreSQL resources with the existing Inspector, telemetry and operator-command extensions.
2. A new package, `LevelUp.Bifrost.WorkerRunner.Docker`, implements `IWorkerIsolationBackend` over the Docker Engine API for local runs.
3. A backend conformance kit states the contract as executable cases that any backend runs from any test framework.

`LevelUp.Bifrost.WorkerRunner.Hosting` joins the release roster, because the hierophant paved road needs `MapBifrostTrustedWorkerRunner` from nuget.org.

### DR-1: One call composes a local installation

`AddBifrostInstallation(name, new BifrostInstallationProjects(coordinatorPath, runnerPath))` adds a coordinator project, a runner project, a workload PostgreSQL database and a runner ledger database, and returns a `BifrostInstallation` that exposes each resource builder.

**Acceptance criteria:**
- Given an AppHost that calls `AddBifrostInstallation("delivery", new BifrostInstallationProjects(coordinatorPath, runnerPath))`
  When the application model is built
  Then it holds the projects `delivery-coordinator` and `delivery-runner` and the databases `delivery-workload` and `delivery-runner-ledger`
- The coordinator references the workload database and the runner's HTTPS endpoint, and waits for its database.
- The runner references both databases and waits for both.
- Both projects carry `BIFROST_INSTALLATION`, `BIFROST_ROLE` (`coordinator` or `runner`) and the Bifrost telemetry variables. The coordinator carries the Inspector annotation and the two operator commands.
- A null builder, or a null or blank name or project path, throws before any resource is added.
- By default the two databases are on two PostgreSQL servers. `SharePostgresServer` puts both on one server.

### DR-2: Docker backend launches each launch ID once

`DockerWorkerIsolationBackend` names each container from the launch ID and treats the Engine's name conflict as the idempotency key.

**Acceptance criteria:**
- Given two `StartAsync` calls with the same launch ID, including from two backend instances, Then the Engine holds one container for that launch and both calls report the same launch.
- `StartAsync` creates the container, calls the supplied acceptance check, and starts the container only when the check returns true. On false it removes the created container and returns `Unknown`.
- A start at or after the request's `ExecutionDeadline` runs nothing.
- The container receives the request payload as a file and no other input. It runs with no network, no added capabilities, `no-new-privileges` and a read-only root file system, under the image and worker identity of the pinned deployment.
- A container that exits 0 with a result file reports `Succeeded` with the result, a content-addressed artifact, the activation ID and the executable digest. Any other exit reports `Failed`. An unreachable Engine reports `Unknown`.

### DR-3: Docker backend keeps durable stop tombstones

**Acceptance criteria:**
- `StopAsync` calls the acceptance check, kills and removes the launch's container, writes a tombstone to durable storage, and only then returns `Stopped` with the actual spend.
- A stop of a launch that never started writes the tombstone and returns `Stopped`.
- After a stop, a later `StartAsync` for that launch ID runs nothing and returns the tombstone, also from a new backend instance that reads the same storage.
- A repeated stop returns the first tombstone.
- `EnforcesRecoveryEpoch` is false, so `TrustedWorkerRunner` refuses the backend for protected recovery.

### DR-4: A conformance kit states the backend contract

**Acceptance criteria:**
- The kit exposes its cases as named data so that a TUnit, xUnit or NUnit test can enumerate them.
- A target supplies a backend factory, where each call is a new instance over the same storage (a restart), and a deployment for each worker behavior: succeed, fail and wait.
- The cases cover: lookup of an unknown launch, duplicate start, refused acceptance, success with provenance, failure, stop of a running launch, stop before start, start after stop across a restart, repeated stop, refused stop, and expired deadline.
- A reference in-memory backend passes every case. A backend with one contract defect, such as a start that ignores the tombstone, fails the matching case.
- The Docker backend passes every case against a real Engine.

### DR-5: The worker runner host is published

`LevelUp.Bifrost.WorkerRunner.Hosting` and `LevelUp.Bifrost.WorkerRunner.Docker` are in `eng/release/roster.json`, with complete PublicAPI baselines, and the release dry run packs them.

### Technical Design

**Installation.** `Bifrost.Aspire` adds `Aspire.Hosting.PostgreSQL` and `Aspire.Hosting.Dotnet`. Aspire 17 marks the generic `AddProject<TProject>` obsolete, so the call takes the two project paths in `BifrostInstallationProjects` and uses `AddDotnetProject`, as the `bifrost-aspire` template does. `BifrostInstallation` is a plain sealed class with `Name`, `Coordinator`, `Runner`, `WorkloadDatabase`, `RunnerDatabase` and the PostgreSQL server builders. `BifrostInstallationOptions` sets the Inspector path, data volumes and the PostgreSQL topology. Environment names are public constants on `BifrostInstallationVariables`, so host packages such as hierophant's `LevelUp.ServiceDefaults.Bifrost` read the same names without a reference to Aspire.

**Docker backend.** The worker paths and the request JSON are public on `WorkerIsolationProtocol` in `Bifrost.Durable`, so a third-party backend, such as a Cloudflare Sandbox launcher, writes the same bytes and one worker image runs on both. The backend speaks the Engine HTTP API over the local socket (`unix:///var/run/docker.sock`, or the named pipe on Windows) through `HttpClient`. It needs create, start, inspect, wait, kill, remove and the archive endpoints. Before start it copies `/bifrost/request.json` into the container with the archive API. After exit it copies `/bifrost/out/result.json` out. The archive API needs no shared file system, so a remote Engine also works. The backend stores result artifacts by SHA-256 under a configured directory. `FileWorkerArtifactVerifier` reads that directory on the dispatcher side. An image reference `name@sha256:<d>` resolves to a local image with that repository digest or that image ID, and the backend pulls it only when neither exists. This lets a test image built locally be pinned. Per-launch work runs under an in-process lock. The tombstone is a file written and flushed before `StopAsync` returns.

**Conformance kit.** `WorkerIsolationConformance.Cases` is a list of `WorkerIsolationConformanceCase` records, each with a `Name` and a `RunAsync(WorkerIsolationConformanceTarget, CancellationToken)`. A failed case throws `WorkerIsolationConformanceException` with the case name and the observed state. The target is an abstract class with `CreateBackend()`, `Deployment(WorkerConformanceBehavior, IsolatedWorkerRequest)` and `Timeout`. The kit builds each request with a fresh launch ID and puts the behavior into the request input.

### Integration Points

- `TrustedWorkerRunner` calls the backend unchanged. The backend never sees runner, dispatcher or database credentials.
- `Bifrost.Inspector.Tests` holds the AppHost model tests, as it does for the other Aspire extensions.
- The hierophant thread builds `LevelUp.Hosting.Bifrost` on `AddBifrostInstallation` and the Cloudflare Sandbox backend on the conformance kit.

### Alternatives considered

- **Docker.DotNet.** It covers far more than the eight endpoints needed and adds a dependency with an irregular release history. The raw API keeps the package dependency-free.
- **Bind mounts for request and result.** They need the runner and the Engine to share a file system. The archive API does not.
- **Tombstones as Docker objects.** A held container name fences a create, but a stop before start has no image to create a placeholder from. A file is simpler and survives a restart.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4",
    "DR-5"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Add AddBifrostInstallation to Bifrost.Aspire",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Aspire/BifrostInstallation.cs",
        "src/Bifrost.Aspire/Bifrost.Aspire.csproj",
        "src/Bifrost.Aspire/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Aspire/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Aspire/README.md",
        "Directory.Packages.props",
        "tests/Bifrost.Architecture.Tests/DeterministicChecksTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Inspector.Tests/BifrostInstallationTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "unit",
      "acceptance": [
        "The built application model holds the two projects and two databases with the references, waits, variables, annotations and commands that DR-1 names.",
        "Null or blank arguments throw before any resource is added.",
        "The architecture API checks pass with IDistributedApplicationBuilder as a designated extension receiver."
      ],
      "instructions": "Build a DistributedApplication model with two test IProjectMetadata types and assert on the resources and their annotations.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Add the backend conformance kit",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.WorkerRunner.Testing/Bifrost.WorkerRunner.Testing.csproj",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net10.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net11.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformance.cs",
        "src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformanceTarget.cs",
        "tests/Bifrost.WorkerRunner.Testing.Tests/Bifrost.WorkerRunner.Testing.Tests.csproj",
        "tests/Bifrost.WorkerRunner.Testing.Tests/ReferenceBackend.cs"
      ],
      "testFiles": [
        "tests/Bifrost.WorkerRunner.Testing.Tests/WorkerIsolationConformanceTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Every case passes for the reference in-memory backend.",
        "A backend that ignores its tombstone, a backend that starts twice, and a backend that ignores a refused acceptance each fail the matching case."
      ],
      "instructions": "Write the reference backend and three defective variants in the test project. Enumerate the cases with a TUnit MethodDataSource.",
      "parallelizable": true
    },
    {
      "id": "T-03",
      "title": "Add the Docker isolation backend",
      "implements": [
        "DR-2",
        "DR-3"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "src/Bifrost.WorkerRunner.Docker/Bifrost.WorkerRunner.Docker.csproj",
        "src/Bifrost.WorkerRunner.Docker/DockerEngineClient.cs",
        "src/Bifrost.WorkerRunner.Docker/DockerWorkerIsolationBackend.cs",
        "src/Bifrost.WorkerRunner.Docker/DockerWorkerIsolationOptions.cs",
        "src/Bifrost.WorkerRunner.Docker/DockerWorkerIsolationServiceCollectionExtensions.cs",
        "src/Bifrost.WorkerRunner.Docker/FileWorkerArtifactVerifier.cs",
        "src/Bifrost.WorkerRunner.Docker/LaunchStateStore.cs",
        "src/Bifrost.WorkerRunner.Docker/PublicAPI/net10.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Docker/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Docker/PublicAPI/net11.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Docker/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/WorkerIsolationProtocol.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.WorkerRunner.Docker.Tests/Bifrost.WorkerRunner.Docker.Tests.csproj",
        "tests/Bifrost.WorkerRunner.Docker.Tests/ConformanceWorker/Dockerfile",
        "tests/Bifrost.WorkerRunner.Docker.Tests/ConformanceWorker/worker.sh",
        "tests/Bifrost.WorkerRunner.Docker.Tests/DockerFixture.cs"
      ],
      "testFiles": [
        "tests/Bifrost.WorkerRunner.Docker.Tests/DockerConformanceTests.cs",
        "tests/Bifrost.WorkerRunner.Docker.Tests/DockerWorkerIsolationBackendTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The Docker backend passes every conformance case against a real Engine.",
        "The worker container has no network, no added capabilities, no-new-privileges and a read-only root file system."
      ],
      "instructions": "Build a busybox-based conformance worker image in the test fixture and pin it by image ID. Skip the Engine tests when no Engine answers, as the PostgreSQL tests skip without their connection variable.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Publish the worker runner packages",
      "implements": [
        "DR-5"
      ],
      "blockedBy": [
        "T-02",
        "T-03"
      ],
      "files": [
        "eng/release/roster.json",
        "bifrost.slnx",
        "src/Bifrost.WorkerRunner.Hosting/Bifrost.WorkerRunner.Hosting.csproj",
        "src/Bifrost.WorkerRunner.Hosting/PublicAPI/net10.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Hosting/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Hosting/PublicAPI/net11.0/PublicAPI.Shipped.txt",
        "src/Bifrost.WorkerRunner.Hosting/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Hosting/README.md",
        "src/Bifrost.WorkerRunner.Testing/README.md",
        "src/Bifrost.WorkerRunner.Docker/README.md",
        "tests/Bifrost.Scenarios/Bifrost.Scenarios.csproj",
        "tests/Bifrost.Scenarios/GettingStarted/WorkerRunner.cs",
        "CHANGELOG.md",
        "LICENSE"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "scripts/ci/release-dry-run.sh packs LevelUp.Bifrost.WorkerRunner.Hosting, LevelUp.Bifrost.WorkerRunner.Docker and LevelUp.Bifrost.WorkerRunner.Testing, passes the license gate, and the release control rehearsal and offline handoff verification pass.",
        "ReleaseRosterTests passes.",
        "Each new package README quotes a compiled scenario from tests/Bifrost.Scenarios, and ReadmeSnippetTests passes."
      ],
      "instructions": "Add PublicAPI baselines where a project has none, name the new packages in the LICENSE Licensed Work, and run the release dry run.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Docker backend: talk to the Engine through Docker.DotNet or through its HTTP API directly?",
      "default": "The HTTP API directly through HttpClient.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-03"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Docker backend: pass the request and result through the archive API or through bind mounts?",
      "default": "The archive API.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-03"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Docker backend: what actual spend does a local launch report?",
      "default": "Zero, with an optional meter callback in the options.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "DR-3"
      ],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "AddBifrostInstallation: start two PostgreSQL servers or one server with two databases?",
      "default": "Two servers, with an option to share one.",
      "status": "answered",
      "answer": "Two servers by default, with an option to share one server.",
      "tier": "fork",
      "contrast": {
        "input": {
          "installation": "delivery"
        },
        "optionA": "delivery-postgres holds delivery-workload and delivery-runner-postgres holds delivery-runner-ledger.",
        "optionB": "delivery-postgres holds both databases.",
        "frame": "The coordinator and runner references are the same."
      },
      "appliesTo": [
        "DR-1"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Docker backend: how does a worker identity map to the container?",
      "default": "A uid or uid:gid identity sets the container user. Any other identity is a label only, and the container runs as the image user.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "DR-2"
      ],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "Where should the isolation backend conformance kit ship?",
      "default": "A new LevelUp.Bifrost.WorkerRunner.Testing package.",
      "status": "answered",
      "answer": "New WorkerRunner.Testing package: LevelUp.Bifrost.WorkerRunner.Testing, so Bifrost.Testing stays free of Durable, Marten and Wolverine.",
      "tier": "fork",
      "contrast": {
        "input": {
          "consumer": "a local-runner test that uses ExecutionHarness"
        },
        "optionA": "The consumer references Bifrost.Testing with no durable dependencies.",
        "optionB": "The consumer references Bifrost.Testing and receives Marten, Wolverine and Npgsql."
      },
      "appliesTo": [
        "DR-4"
      ],
      "round": 1
    }
  ]
}
```
