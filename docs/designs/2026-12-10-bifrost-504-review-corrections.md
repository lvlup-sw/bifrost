# Review corrections to the installation resource and Docker isolation

- **Date:** 2026-12-10
- **Status:** Proposed. Corrects the settled workflow `bifrost-504-installation-docker-isolation` (#504) after the full CodeRabbit review of PR 509.
- **Source:** the CodeRabbit review of PR 509 at `809da1b7`, and `docs/designs/2026-12-10-bifrost-installation-docker-isolation.md`.

## Design & Rationale

### Problem Statement

The review found defects in the settled #504 work. The installation can leave the runner without an HTTPS endpoint. Engine calls and clean-up can wait forever. A start deferral does not reach the supervisor. The verifier does not bind an artifact to its launch. Two public constructors take two strings that a caller can swap. This design corrects those defects. It changes no settled decision (D-1 to D-6).

### DR-1: The installation always gives the runner an HTTPS endpoint

`AddBifrostInstallation` adds an HTTPS endpoint named `https` to a host that has no HTTPS endpoint, also when its launch profile has an HTTP endpoint. `HttpIsolatedWorkerLauncher` refuses an HTTP base address. `BifrostInstallationProjects` takes `CoordinatorProjectPath` and `RunnerProjectPath` as required named properties, so a caller cannot swap the two roles by position. The README installation example is quoted from a compiled scenario.

### DR-2: The conformance kit bounds every backend call

Each wait and each stop has a budget of `Target.Timeout`, and a case has eight times that budget. A backend call past its budget fails the case with a named timeout. Clean-up stops every launch of the case with its own budget, then disposes every backend. A launch that clean-up cannot stop fails a case that otherwise passed. The kit owns its cases, so the case constructor is internal.

### DR-3: The Docker backend bounds Engine calls and fails closed

- Each Engine call, its response body included, has a time limit. A transport, decoding or time-limit failure is an Engine failure and gives Unknown. A cancellation by the caller stays a cancellation.
- The clean-up after a refused acceptance is bounded.
- A kill that finds the worker already stopped inspects the container again and applies the result rules.
- A stop state that cannot be read gives Unknown, and a start then asks for no acceptance.
- The result path must be one regular file with the requested name.
- A failed named-pipe connection disposes the pipe.
- The container prefix is fixed at construction.
- Options validation refuses an endpoint that the Engine client cannot use.
- Each artifact has a binding file from its launch ID. The verifier accepts an artifact only for the launch that wrote it. A read I/O failure throws `WorkerLaunchUncertainException`, so the supervisor waits and tries again.

### DR-4: A start deferral reaches the supervisor

`TrustedWorkerRunner` returns a `Deferred` start observation with a retry time when the backend asked for no acceptance. No provider state changed, so the supervisor defers the launch until the retry time. A start that asked for acceptance keeps the existing rules.

### DR-5: The local-CI parity guard reads the pipeline file

The guard compares the keys of the executable steps in `.buildkite/pipeline.yml` with the planned steps. The planner drops a step that has no command, so a check of planned steps alone cannot find it.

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
      "title": "Correct the installation resource",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Aspire/BifrostInstallation.cs",
        "src/Bifrost.Aspire/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Aspire/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Aspire/README.md",
        "tests/Bifrost.Scenarios/GettingStarted/AppHost.cs",
        "CHANGELOG.md"
      ],
      "testFiles": [
        "tests/Bifrost.Inspector.Tests/BifrostInstallationTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "unit",
      "acceptance": [
        "A host whose launch profile has only an HTTP endpoint also gets an HTTPS endpoint.",
        "BifrostInstallationProjects has required named path properties and no positional constructor.",
        "The README installation example is a snippet that ReadmeSnippetTests checks."
      ],
      "instructions": "Test the HTTP-only case with a temporary project directory and launch profile.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Bound the conformance kit",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformance.cs",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.WorkerRunner.Testing/PublicAPI/net11.0/PublicAPI.Unshipped.txt"
      ],
      "testFiles": [
        "tests/Bifrost.WorkerRunner.Testing.Tests/WorkerIsolationConformanceTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Every conformance case still passes for the reference backend and fails for each defective variant.",
        "A backend call past its budget fails the case with a named timeout, and clean-up disposes every backend."
      ],
      "instructions": "Keep the existing conformance tests as the regression check.",
      "parallelizable": true
    },
    {
      "id": "T-03",
      "title": "Correct the Docker backend and the start deferral",
      "implements": [
        "DR-3",
        "DR-4"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "src/Bifrost.WorkerRunner.Docker/DockerEngineClient.cs",
        "src/Bifrost.WorkerRunner.Docker/DockerWorkerIsolationBackend.cs",
        "src/Bifrost.WorkerRunner.Docker/DockerWorkerIsolationOptions.cs",
        "src/Bifrost.WorkerRunner.Docker/FileWorkerArtifactVerifier.cs",
        "src/Bifrost.WorkerRunner.Docker/LaunchStateStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerRunner.cs",
        "tests/Bifrost.WorkerRunner.Docker.Tests/DockerFixture.cs"
      ],
      "testFiles": [
        "tests/Bifrost.WorkerRunner.Docker.Tests/DockerWorkerIsolationBackendTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Runner.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The Docker backend passes every conformance case against a real Engine.",
        "The verifier refuses an artifact for a launch that did not write it.",
        "An unreadable stop state gives Unknown and asks for no acceptance.",
        "An unsupported endpoint fails construction and options validation.",
        "The trusted runner returns a start deferral that asked for no acceptance, and the runner tests pass on two PostgreSQL servers."
      ],
      "instructions": "Run the Docker tests with BIFROST_DOCKER_TESTS=required, and the runner tests with BIFROST_ALLOCATION_TEST_CONN and BIFROST_RECOVERY_CONTROL_TEST_CONN.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Compare source and planned pipeline steps",
      "implements": [
        "DR-5"
      ],
      "blockedBy": [],
      "files": [
        "scripts/ci/local_pipeline.py",
        "scripts/ci/test_local_pipeline.py",
        "docs/designs/2026-12-10-bifrost-504-review-corrections.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "python3 -I scripts/ci/test_local_pipeline.py passes, and its new test compares the source step keys with the planned keys."
      ],
      "instructions": "Read the pipeline file with the same YAML loader as the fallback parser.",
      "parallelizable": true
    }
  ],
  "decisions": [
    {
      "id": "D-7",
      "question": "BifrostInstallationProjects: positional constructor or required named properties?",
      "default": "Required named properties, so the two paths cannot be swapped by position.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-01"
      ],
      "round": 1
    },
    {
      "id": "D-8",
      "question": "Conformance kit: how long may one case run?",
      "default": "Eight times Target.Timeout, with one Target.Timeout for each wait, stop and clean-up stop.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-02"
      ],
      "round": 1
    },
    {
      "id": "D-9",
      "question": "Docker backend: how long may one Engine call run?",
      "default": "60 seconds, and 10 minutes for an image pull.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-03"
      ],
      "round": 1
    }
  ]
}
```
