using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>Runs each isolated worker launch as one local Docker container named by its launch ID.</summary>
/// <remarks>
/// <para>The container name is the idempotency key: the Engine refuses a second container with the same name. The worker
/// reads and writes the files of <see cref="WorkerIsolationProtocol"/>. Exit code 0
/// with a result file is a success, and any other exit is a failure. The container has no network by default, no added
/// capabilities, <c>no-new-privileges</c> and a read-only root file system.</para>
/// <para>A stop writes a stop marker before it kills the container and a tombstone after. Both are flushed files in
/// <see cref="DockerWorkerIsolationOptions.StateDirectory"/>, so a start after a stop runs nothing, also after a restart.
/// The backend does not verify a recovery epoch, so it is for local and unprotected installations only.</para>
/// </remarks>
public sealed class DockerWorkerIsolationBackend : IWorkerIsolationBackend, IDisposable
{
    /// <summary>The container label that carries the launch ID.</summary>
    public const string LaunchLabel = "dev.bifrost.launch-id";

    private const string ActivationLabel = "dev.bifrost.activation-id";
    private const string DigestLabel = "dev.bifrost.executable-digest";
    private const string DeadlineLabel = "dev.bifrost.execution-deadline";

    private readonly DockerWorkerIsolationOptions options;
    private readonly DockerEngineClient engine;
    private readonly LaunchStateStore state;
    private readonly FileWorkerArtifactStore artifacts;
    private readonly TimeProvider time;
    private readonly string containerPrefix;
    private readonly KeyedAsyncMutex<Guid> gates = new();

    /// <summary>Creates a backend over the configured Engine and state directory.</summary>
    /// <param name="options">The backend configuration.</param>
    /// <param name="timeProvider">The clock for deadlines, or null for the system clock.</param>
    public DockerWorkerIsolationBackend(DockerWorkerIsolationOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        this.options = options;
        this.containerPrefix = options.ContainerPrefix;
        this.time = timeProvider ?? TimeProvider.System;
        this.engine = new DockerEngineClient(options.Endpoint);
        this.state = new LaunchStateStore(options.StateDirectory);
        this.artifacts = new FileWorkerArtifactStore(options.ArtifactDirectory);
    }

    /// <inheritdoc/>
    public bool EnforcesRecoveryEpoch => false;

    /// <summary>Returns the container name for a launch.</summary>
    /// <param name="launchId">The launch ID.</param>
    /// <returns>The deterministic container name.</returns>
    public string ContainerName(Guid launchId) => this.containerPrefix + launchId.ToString("N");

    /// <inheritdoc/>
    public void Dispose()
    {
        this.engine.Dispose();
        this.gates.Dispose();
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        using var lease = await this.gates.AcquireAsync(launchId, cancellationToken);
        return await this.ObserveAsync(launchId, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StartAsync(WorkerIsolationLaunch launch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(authorizeAcceptance);
        var request = launch.Request;
        ArgumentOutOfRangeException.ThrowIfEqual(request.LaunchId, Guid.Empty);
        using var lease = await this.gates.AcquireAsync(request.LaunchId, cancellationToken);

        var prior = await this.ObserveAsync(request.LaunchId, cancellationToken);
        if (prior.State != IsolatedWorkerState.Missing)
        {
            return prior;
        }

        if (this.time.GetUtcNow() >= request.ExecutionDeadline)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Missing);
        }

        return await this.StartContainerForLaunchAsync(launch, authorizeAcceptance, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, RecoveryEpoch? epoch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(authorizeAcceptance);
        using var lease = await this.gates.AcquireAsync(launchId, cancellationToken);

        if (epoch is not null)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        IsolatedWorkerObservation? prior;
        try
        {
            prior = await this.state.ReadTombstoneAsync(launchId, cancellationToken);
        }
        catch (LaunchStateException)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        if (prior is { State: not IsolatedWorkerState.Deferred })
        {
            return prior;
        }

        if (!await authorizeAcceptance(cancellationToken))
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        this.state.MarkStopping(launchId);
        if (!await this.TryRemoveStoppedContainerAsync(launchId, cancellationToken))
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }

        var tombstone = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, ActualSpend: 0);
        this.state.WriteTombstone(launchId, tombstone);
        return tombstone;
    }

    private async Task<IsolatedWorkerObservation> StartContainerForLaunchAsync(
        WorkerIsolationLaunch launch,
        Func<CancellationToken, ValueTask<bool>> authorizeAcceptance,
        CancellationToken cancellationToken)
    {
        var request = launch.Request;
        string name = this.ContainerName(request.LaunchId);
        try
        {
            var (existing, deferred) = await this.EnsureContainerCreatedAsync(name, launch, cancellationToken);
            if (deferred is not null)
            {
                return deferred;
            }

            if (existing is not null && existing.Status != "created")
            {
                return await this.ObserveAsync(request.LaunchId, cancellationToken);
            }

            await this.engine.PutFilesAsync(name, WorkerIsolationProtocol.WorkDirectory,
                new Dictionary<string, byte[]>
                {
                    ["request.json"] = JsonSerializer.SerializeToUtf8Bytes(request, WorkerIsolationProtocol.Request),
                },
                ["out"], cancellationToken);

            if (!await authorizeAcceptance(cancellationToken) || this.state.IsStopping(request.LaunchId))
            {
                await this.RemoveRefusedContainerAsync(name);
                return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
            }

            await this.engine.StartContainerAsync(name, cancellationToken);
            return new IsolatedWorkerObservation(IsolatedWorkerState.Running);
        }
        catch (Exception error) when (error is DockerEngineException or LaunchStateException)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }
    }

    private async Task RemoveRefusedContainerAsync(string name)
    {
        using var cleanup = DeadlineScope.Start(CancellationToken.None, DockerEngineClient.RequestTimeout);
        try
        {
            await this.engine.RemoveContainerAsync(name, cleanup.Token);
        }
        catch (OperationCanceledException error) when (cleanup.IsTimeout(error))
        {
            throw cleanup.Translate(error, () => new DockerEngineException("Removing the refused container timed out.", error));
        }
    }

    private async Task<(DockerContainerState? Existing, IsolatedWorkerObservation? Deferred)> EnsureContainerCreatedAsync(
        string name,
        WorkerIsolationLaunch launch,
        CancellationToken cancellationToken)
    {
        var existing = await this.engine.InspectContainerAsync(name, cancellationToken);
        if (existing is not null)
        {
            return (existing, null);
        }

        string? image = await this.ResolveImageAsync(launch.Deployment.Image, cancellationToken);
        if (image is null)
        {
            return (null, IsolatedWorkerObservation.Deferred(
                this.time.GetUtcNow() + this.options.ImageRetryDelay,
                "The Docker Engine cannot get the worker image."));
        }

        if (!await this.engine.CreateContainerAsync(name, this.Specification(launch, image), cancellationToken))
        {
            existing = await this.engine.InspectContainerAsync(name, cancellationToken);
        }

        return (existing, null);
    }

    private async Task<bool> TryRemoveStoppedContainerAsync(Guid launchId, CancellationToken cancellationToken)
    {
        string containerName = this.ContainerName(launchId);
        try
        {
            await this.engine.RemoveContainerAsync(containerName, cancellationToken);
            return await this.engine.InspectContainerAsync(containerName, cancellationToken) is null;
        }
        catch (DockerEngineException)
        {
            return false;
        }
    }

    private async Task<IsolatedWorkerObservation> ObserveAsync(Guid launchId, CancellationToken cancellationToken,
        bool afterKill = false)
    {
        string name = this.ContainerName(launchId);
        try
        {
            if (await this.state.ReadTombstoneAsync(launchId, cancellationToken) is { } tombstone)
            {
                return tombstone;
            }

            if (this.state.IsStopping(launchId))
            {
                return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
            }

            var container = await this.engine.InspectContainerAsync(name, cancellationToken);
            if (container is null || container.Status == "created")
            {
                return new IsolatedWorkerObservation(IsolatedWorkerState.Missing);
            }

            if (container.Status is "running" or "restarting" or "paused")
            {
                return await this.ObserveRunningContainerAsync(launchId, name, container, afterKill, cancellationToken);
            }

            if (container.Status is not ("exited" or "dead"))
            {
                return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
            }

            if (container.ExitCode != 0)
            {
                return await this.ObserveNonZeroExitAsync(launchId, name, cancellationToken);
            }

            return await this.ObserveZeroExitResultAsync(launchId, name, container, cancellationToken);
        }
        catch (Exception error) when (error is DockerEngineException or LaunchStateException)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Unknown);
        }
    }

    private async Task<IsolatedWorkerObservation> ObserveRunningContainerAsync(
        Guid launchId,
        string name,
        DockerContainerState container,
        bool afterKill,
        CancellationToken cancellationToken)
    {
        if (!container.Labels.TryGetValue(DeadlineLabel, out string? deadlineText)
            || !DateTimeOffset.TryParse(deadlineText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline)
            || this.time.GetUtcNow() < deadline)
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Running);
        }

        if (await this.engine.KillContainerAsync(name, cancellationToken))
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Failed, ActualSpend: 0) { ExternalReference = name };
        }

        return afterKill
            ? new IsolatedWorkerObservation(IsolatedWorkerState.Unknown)
            : await this.ObserveAsync(launchId, cancellationToken, afterKill: true);
    }

    private async Task<IsolatedWorkerObservation> ObserveZeroExitResultAsync(
        Guid launchId,
        string name,
        DockerContainerState container,
        CancellationToken cancellationToken)
    {
        byte[]? bytes = await this.engine.GetFileAsync(name, WorkerIsolationProtocol.ResultPath, this.options.MaxResultBytes, cancellationToken);
        if (bytes is null || !TryDeserializeResult(bytes, out JsonElement result))
        {
            return new IsolatedWorkerObservation(IsolatedWorkerState.Failed, ActualSpend: 0) { ExternalReference = name };
        }

        var artifact = await this.artifacts.WriteAsync(launchId, bytes, cancellationToken);
        return new IsolatedWorkerObservation(IsolatedWorkerState.Succeeded, 0, artifact, result,
            container.Labels.GetValueOrDefault(ActivationLabel), container.Labels.GetValueOrDefault(DigestLabel))
        {
            ExternalReference = name,
        };
    }

    [ExpectedTransientException(Reason = "Malformed worker result JSON maps deterministically to Failed observation.")]
    private static bool TryDeserializeResult(byte[] bytes, out JsonElement result)
    {
        try
        {
            result = JsonSerializer.Deserialize<JsonElement>(bytes);
            return true;
        }
        catch (JsonException)
        {
            result = default;
            return false;
        }
    }

    private async Task<IsolatedWorkerObservation> ObserveNonZeroExitAsync(Guid launchId, string containerName, CancellationToken cancellationToken)
    {
        const long MaxOutcomeBytes = 16 * 1024;
        byte[]? outcomeBytes = await this.engine.GetFileAsync(containerName, WorkerIsolationProtocol.OutcomePath, MaxOutcomeBytes, cancellationToken);
        var outcome = TryDeserializeOutcome(outcomeBytes);
        if (outcome is { Kind: IsolatedWorkerOutcomeKind.Deferred, RetryAt: { } retryAt })
        {
            var deferred = IsolatedWorkerObservation.Deferred(retryAt, outcome.Reason);
            this.state.WriteTombstone(launchId, deferred);
            await this.TryRemoveDeferredContainerAsync(containerName, cancellationToken);
            return deferred;
        }

        if (outcome is { Kind: IsolatedWorkerOutcomeKind.FinalFailure })
        {
            return IsolatedWorkerObservation.FinalFailure(outcome.Reason, actualSpend: 0) with { ExternalReference = containerName };
        }

        return new IsolatedWorkerObservation(IsolatedWorkerState.Failed, ActualSpend: 0) { ExternalReference = containerName };
    }

    [ExpectedTransientException(Reason = "Malformed worker outcome JSON falls back to generic Failed observation.")]
    private static IsolatedWorkerOutcome? TryDeserializeOutcome(byte[]? outcomeBytes)
    {
        if (outcomeBytes is null)
        {
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize(outcomeBytes, WorkerIsolationProtocol.Outcome);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    [ExpectedTransientException(Reason = "Best-effort container cleanup after durable deferred tombstone persistence.")]
    private async Task TryRemoveDeferredContainerAsync(string containerName, CancellationToken cancellationToken)
    {
        try
        {
            await this.engine.RemoveContainerAsync(containerName, cancellationToken);
        }
        catch (DockerEngineException)
        {
        }
    }

    private async Task<string?> ResolveImageAsync(string reference, CancellationToken cancellationToken)
    {
        if (await this.engine.InspectImageAsync(reference, cancellationToken) is { } byReference)
        {
            return byReference;
        }

        int separator = reference.IndexOf("@sha256:", StringComparison.Ordinal);
        if (separator > 0 && await this.engine.InspectImageAsync(reference[(separator + 1)..], cancellationToken) is { } byId)
        {
            return byId;
        }

        if (!this.options.PullMissingImages || !await this.engine.PullImageAsync(reference, cancellationToken))
        {
            return null;
        }

        return await this.engine.InspectImageAsync(reference, cancellationToken);
    }

    private JsonObject Specification(WorkerIsolationLaunch launch, string image)
    {
        var request = launch.Request;
        var host = new JsonObject
        {
            ["NetworkMode"] = this.options.NetworkMode,
            ["ReadonlyRootfs"] = true,
            ["CapDrop"] = new JsonArray("ALL"),
            ["SecurityOpt"] = new JsonArray("no-new-privileges"),
            ["Tmpfs"] = new JsonObject { ["/tmp"] = "rw,noexec,nosuid,size=64m" },
        };
        if (this.options.MemoryBytes > 0)
        {
            host["Memory"] = this.options.MemoryBytes;
        }

        if (this.options.NanoCpus > 0)
        {
            host["NanoCpus"] = this.options.NanoCpus;
        }

        var specification = new JsonObject
        {
            ["Image"] = image,
            ["Labels"] = new JsonObject
            {
                [LaunchLabel] = request.LaunchId.ToString("D"),
                [ActivationLabel] = request.ActivationId,
                [DigestLabel] = request.Executable.ArtifactDigest,
                [DeadlineLabel] = request.ExecutionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                ["dev.bifrost.worker-identity"] = launch.Deployment.WorkerIdentity,
            },
            ["Env"] = new JsonArray($"{WorkerIsolationProtocol.RequestVariable}={WorkerIsolationProtocol.RequestPath}",
                $"{WorkerIsolationProtocol.ResultVariable}={WorkerIsolationProtocol.ResultPath}",
                $"{WorkerIsolationProtocol.OutcomeVariable}={WorkerIsolationProtocol.OutcomePath}"),
            ["Volumes"] = new JsonObject { [WorkerIsolationProtocol.WorkDirectory] = new JsonObject() },
            ["NetworkDisabled"] = this.options.NetworkMode == "none",
            ["HostConfig"] = host,
        };
        if (IsNumericUser(launch.Deployment.WorkerIdentity))
        {
            specification["User"] = launch.Deployment.WorkerIdentity;
        }

        return specification;
    }

    private static bool IsNumericUser(string identity)
    {
        string[] parts = identity.Split(':');
        return parts.Length is 1 or 2 && parts.All(part => part.Length is > 0 and <= 10 && part.All(char.IsAsciiDigit));
    }
}

/// <summary>Writes result artifacts by SHA-256 to a directory, with a binding file from each launch to its artifact.</summary>
internal sealed class FileWorkerArtifactStore(string directory)
{
    internal const string MediaType = "application/json";

    internal string Directory { get; } = System.IO.Directory.CreateDirectory(Path.GetFullPath(directory)).FullName;

    internal static string Location(string sha256) => "bifrost-artifact:sha256:" + sha256;

    internal string PathFor(string sha256) => Path.Combine(this.Directory, sha256 + ".json");

    internal string BindingFor(Guid launchId) => Path.Combine(this.Directory, launchId.ToString("N") + ".launch");

    internal async Task<WorkerResultArtifact> WriteAsync(Guid launchId, byte[] bytes, CancellationToken cancellationToken)
    {
        string sha256 = Convert.ToHexStringLower(SHA256.HashData(bytes));
        string path = this.PathFor(sha256);
        if (!File.Exists(path))
        {
            await WriteFileAsync(path, bytes, cancellationToken);
        }

        await WriteFileAsync(this.BindingFor(launchId), System.Text.Encoding.ASCII.GetBytes(sha256), cancellationToken);

        return new WorkerResultArtifact(new ArtifactRefV1(1, Location(sha256), sha256, MediaType, bytes.Length), sha256);
    }

    private static async Task WriteFileAsync(string path, byte[] bytes, CancellationToken cancellationToken)
    {
        string temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        await File.WriteAllBytesAsync(temporary, bytes, cancellationToken);
        File.Move(temporary, path, overwrite: true);
    }
}
