# Bifrost Docker worker isolation

`LevelUp.Bifrost.WorkerRunner.Docker` runs each isolated worker launch of the trusted worker runner as one local Docker container. Use it for local runs and tests. It does not verify a recovery epoch, so `TrustedWorkerRunner` refuses it for protected recovery.

<!-- snippet: worker-runner-docker -->
```csharp
builder.Services.AddBifrostDockerWorkerIsolation(options =>
{
    options.StateDirectory = Path.Combine(dataRoot, "runner-state");
    options.ArtifactDirectory = Path.Combine(dataRoot, "artifacts");
});
```

Register `FileWorkerArtifactVerifier` with the same artifact directory on the dispatcher host.

## Contract

- **One container per launch.** The container name is `bifrost-launch-<launch ID>`. The Engine refuses a second container with that name, so a repeated start does not run the worker again.
- **Acceptance.** The backend creates the container, copies the request in, and calls the runner's acceptance check. It starts the container only when the check passes. Otherwise it removes the container.
- **Worker protocol.** The worker reads `/bifrost/request.json` and writes `/bifrost/out/result.json`, as `WorkerIsolationProtocol` in `LevelUp.Bifrost.Durable` states. Exit code 0 with a result file is a success. On a nonzero exit, the worker may write a structured `IsolatedWorkerOutcome` to `/bifrost/out/outcome.json` (`BIFROST_OUTCOME`) to report a `deferred` outcome (with `retryAt` and optional `reason`, preserving attempts and omitting `ExternalReference` so the supervisor accepts the deferral) or a `finalFailure` (with optional `reason`, skipping retries). Any other nonzero exit is a retryable failure. The result is stored by SHA-256 in the artifact directory.
- **Restrictions.** No network (`NetworkMode` is `none` by default), all capabilities dropped, `no-new-privileges`, a read-only root file system and a small `/tmp`. A worker identity of the form `uid` or `uid:gid` sets the container user. Any other identity is a label only.
- **Deadlines.** A start at or after the request's execution deadline runs nothing. A running container past its deadline is killed and reports `Failed`.
- **Stop tombstones.** A stop writes a stop marker, removes the container, then writes a tombstone. Both are flushed files in the state directory. A start after a stop runs nothing, also after a runner restart. Use one runner process for each state directory.
- **Images.** A pinned reference `name@sha256:<digest>` resolves to a local image with that repository digest or image ID. The backend pulls a missing image when `PullMissingImages` is true. While it cannot get the image, a start is deferred.

The backend passes every case of the `LevelUp.Bifrost.WorkerRunner.Testing` conformance kit against a real Engine.
