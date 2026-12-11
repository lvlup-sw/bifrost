# PrDelivery

A pull request workflow on Bifrost. Intake receives a pull request revision. An isolated worker builds a patch for that revision. A publisher writes the patch only to the head that the patch was built on.

| Project | What it does |
| --- | --- |
| `PrDelivery.Catalog` | The `pr-delivery` service: the `fixers` pool, the `prepare-patch` job and the `deliver-pull-request` workflow. |
| `PrDelivery.Coordinator` | `POST /deliveries`, the durable coordinator and dispatcher, and the patch publisher. |
| `PrDelivery.Runner` | The trusted worker runner. It starts each worker in a Docker container. |
| `PrDelivery.Worker` | The worker image. It reads `/bifrost/request.json` and writes `/bifrost/out/result.json`. |
| `PrDelivery.AppHost` | The Aspire AppHost. `AddBifrostInstallation` adds both hosts and their PostgreSQL databases. |
| `PrDelivery.Tests` | Tests for the worker, the head fence and the Docker backend. |

## How a delivery runs

1. A caller sends `POST /deliveries` with the repository, the pull request number, the head and base SHAs, and the files to work on. Intake gives each new head of a pull request the next generation. The same head again returns the first receipt and starts no second run.
2. The run dispatches `prepare-patch`. The runner starts the worker image with no network, no added capabilities and a read-only root file system. The worker returns whole-file edits. Each edit holds the SHA-256 of the original file.
3. The run ends with `PatchReady`. The publisher applies it through `IPullRequestHost`.

The publisher writes a commit only when the pull request head is still the revision head and each file still has its original content. `LocalGitPullRequestHost` moves the branch with `git update-ref` and the revision head as the old value. A push between the check and the write makes the write fail. A repeated delivery of the same message writes nothing, because the commit carries its emission ID.

| Case | Result | Write |
| --- | --- | --- |
| Head unchanged | `Applied` | One commit on the revision head |
| Head moved | `Stale` | None |
| File content changed | `Conflict` | None |
| Same message again | `AlreadyApplied` | None |
| No edits | `NoChange` | None |

## Run it

You need the .NET 10 SDK, Docker, Git and a trusted development certificate (`dotnet dev-certs https --trust`).

1. Build the worker image and pin it. The runner starts only an image that its manifest pins by digest.

   ```sh
   docker build -f PrDelivery.Worker/Dockerfile -t pr-delivery-worker .
   image="pr-delivery-worker@$(docker image inspect --format '{{.Id}}' pr-delivery-worker)"
   mkdir -p .delivery
   sha=$(dotnet run --project PrDelivery.Runner -- pin "$image" .delivery/deployments.json)
   dotnet user-secrets --project PrDelivery.AppHost set Delivery:DeploymentsSha256 "$sha"
   dotnet user-secrets --project PrDelivery.AppHost set Parameters:intake-token "$(openssl rand -hex 32)"
   ```

2. Make a repository for the local pull request host. Repository `acme/widgets` is the directory `.delivery/repositories/acme/widgets`. Pull request 1 is its branch `pr/1`.

3. Start the AppHost: `dotnet run --project PrDelivery.AppHost`.

4. Send a delivery to the coordinator's HTTPS endpoint from the Aspire dashboard.

   ```sh
   curl -X POST "$COORDINATOR/deliveries" -H "Authorization: Bearer $INTAKE_TOKEN" -H "Content-Type: application/json" \
     -d '{"repository":"acme/widgets","number":1,"head":"<head sha>","base":"<base sha>","files":[{"path":"README.md","content":"text  \n"}]}'
   ```

   Branch `pr/1` gets one commit that removes the trailing spaces.

A change to the catalog changes the activation. Build and pin the worker image again after each change. Raise `DeliveryCatalog.WorkerRevision` when only the handler changes.

## Make it yours

- **The handler.** Replace `TrimTrailingWhitespaceHandler` with your agent. It gets the files and returns edits. It has no network and no credentials. Give it only what the job needs.
- **The pull request host.** Implement `IPullRequestHost` for your Git service. Create the commit on the revision head and move the branch with the service's own precondition, for example a ref update that is not forced. Keep the emission ID in the commit so that a repeated message writes nothing.
- **The isolation backend.** The Docker backend is for local runs. A backend for another sandbox implements `IWorkerIsolationBackend`. Check it with the cases of `LevelUp.Bifrost.WorkerRunner.Testing`, as `DockerConformanceTests` does.
- **More steps.** Add review, approval or CI steps to `DeliverPullRequest` between the dispatch and the end.

## Test it

```sh
dotnet run --project PrDelivery.Tests
```

The Docker conformance cases skip when no Docker Engine answers. Set `DELIVERY_DOCKER_TESTS=required` to make them fail instead.
