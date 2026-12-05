using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Samples.OrderExport;

internal sealed class LocalExportWorker(string artifacts, ActivationManifest activation, ExportGenerationFence fence)
    : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler
{
    private readonly ConcurrentDictionary<Guid, LaunchSlot> launches = new();
    private int starts;
    private int dropNextStart;

    public bool EnforcesLaunchAuthority => true;

    internal bool DropNextStart { set => Interlocked.Exchange(ref this.dropNextStart, value ? 1 : 0); }

    internal Func<Guid, CancellationToken, Task>? BeforeCandidateCommit { get; set; }

    internal int Starts => Volatile.Read(ref this.starts);

    internal AttemptSupervisor Supervisor { get; set; } = null!;

    public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
        ValueTask.FromResult(this.launches.TryGetValue(launchId, out var slot) && slot.Current is { } launch
            ? launch.Observation : new IsolatedWorkerObservation(IsolatedWorkerState.Missing));

    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        if (request.Address != authority.Address || request.ActivationId != activation.Identity || request.Executable != activation.Workers.Single() ||
            request.InputSchema != OrderExportDefinition.InputSchema || request.ResultSchema != OrderExportDefinition.ResultSchema)
        {
            throw new InvalidOperationException("The runner rejected a launch outside its claimed visit or activation.");
        }

        await this.RequireLaunchAuthorityAsync(request.LaunchId, authority, cancellationToken);
        var slot = this.launches.GetOrAdd(request.LaunchId, static _ => new LaunchSlot());
        if (slot.Current is { } prior)
        {
            return prior.Observation;
        }

        var input = request.Input.Deserialize(ExportJson.Default.ExportRequest) ?? throw new JsonException("Missing export input.");
        if (!ExportSourceSnapshot.Matches(input.Source, input.Rows))
        {
            throw new InvalidOperationException("Order rows must match the pinned source snapshot.");
        }

        var csv = new StringBuilder("order,quantity\n");
        foreach (var order in input.Rows.OrderBy(row => row.Order, StringComparer.Ordinal))
        {
            csv.Append(new OperationKey(order.Order).Value).Append(',')
                .Append(order.Quantity.ToString(System.Globalization.CultureInfo.InvariantCulture)).Append('\n');
        }

        byte[] bytes = Encoding.UTF8.GetBytes(csv.ToString());
        string location = Location(request);
        string path = FilePath(artifacts, location);
        var artifact = new ArtifactRefV1(1, location, Digest(bytes), "text/csv", bytes.LongLength);
        var running = new IsolatedWorkerObservation(IsolatedWorkerState.Running);
        var launch = new Launch(request, running, new(artifact, request.EffectId, input.Rows.Length, input.Source));
        return await WithStagedFileAsync(path, bytes, async (temporary, token) =>
        {
            if (this.BeforeCandidateCommit is { } beforeCommit)
            {
                await beforeCommit(request.LaunchId, token);
            }

            return await fence.ExecuteAsync(request.Address.Tenant, request.Address.Scope, async (_, guardedToken) =>
            {
                await slot.Gate.WaitAsync(guardedToken);
                try
                {
                    await this.RequireLaunchAuthorityAsync(request.LaunchId, authority, guardedToken);
                    if (slot.Current is { } accepted)
                    {
                        return accepted.Observation;
                    }

                    guardedToken.ThrowIfCancellationRequested();
                    await CommitImmutableAsync(temporary, path, bytes, guardedToken);
                    slot.Current = launch;
                    Interlocked.Increment(ref this.starts);
                    if (Interlocked.Exchange(ref this.dropNextStart, 0) != 0)
                    {
                        throw new WorkerLaunchUncertainException("The controlled runner lost its response after storing the launch.");
                    }

                    return running;
                }
                finally
                {
                    slot.Gate.Release();
                }
            }, token);
        }, cancellationToken);
    }

    public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken) =>
        await this.Supervisor.VerifyStopAuthorityAsync(authority, launchId, cancellationToken)
            ? await this.RecordStopAsync(launchId, cancellationToken) : new(IsolatedWorkerState.Unknown);

    public async ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken) =>
        await this.Supervisor.VerifyRetirementAuthorityAsync(launchId, cancellationToken)
            ? await this.RecordStopAsync(launchId, cancellationToken) : new(IsolatedWorkerState.Unknown);

    public async ValueTask<bool> VerifyAsync(
        IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result, CancellationToken cancellationToken)
    {
        if (result.Deserialize(ExportJson.Default.ExportResult) is not { } output || output.Artifact != artifact.Reference ||
            output.EffectId != request.EffectId || artifact.ObjectVersion != request.LaunchId.ToString("N") ||
            request.Input.Deserialize(ExportJson.Default.ExportRequest) is not { } pinned || output.Source != pinned.Source ||
            output.Rows != pinned.Rows.Length || !ExportSourceSnapshot.Matches(pinned.Source, pinned.Rows) ||
            artifact.Reference.Location != Location(request) || artifact.Reference.MediaType != "text/csv")
        {
            return false;
        }

        byte[] bytes = await File.ReadAllBytesAsync(FilePath(artifacts, artifact.Reference.Location), cancellationToken);
        return bytes.LongLength == artifact.Reference.Length && Digest(bytes) == artifact.Reference.Sha256;
    }

    // Only the publisher can write to the final destination. The fixture has no uncertain worker-side external effect.
    public ValueTask<WorkerEffectDecision> ReconcileAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);

    internal async Task CompleteAsync(Guid id, CancellationToken cancellationToken)
    {
        var slot = this.launches[id];
        await slot.Gate.WaitAsync(cancellationToken);
        try
        {
            if (slot.Current is { Observation.State: IsolatedWorkerState.Stopped })
            {
                return;
            }

            if (slot.Current is not { Request: { } request, Candidate: { } output, Observation.State: IsolatedWorkerState.Running } launch)
            {
                throw new InvalidOperationException("The launch has no running CSV candidate.");
            }

            slot.Current = launch with
            {
                Observation = new(IsolatedWorkerState.Succeeded, 1, new(output.Artifact, id.ToString("N")),
                    JsonSerializer.SerializeToElement(output, ExportJson.Default.ExportResult), request.ActivationId,
                    request.Executable.ArtifactDigest),
            };
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    internal static string Digest(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    internal static string FilePath(string root, string relative)
    {
        string absoluteRoot = Path.GetFullPath(root);
        string absolutePath = Path.GetFullPath(relative, absoluteRoot);
        if (Path.IsPathRooted(relative) || !absolutePath.StartsWith(absoluteRoot + Path.DirectorySeparatorChar, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("The artifact must stay within its private storage root.");
        }

        return absolutePath;
    }

    internal static Task<bool> StoreImmutableAsync(string path, byte[] bytes, CancellationToken cancellationToken) =>
        WithStagedFileAsync(path, bytes, (temporary, token) => CommitImmutableAsync(temporary, path, bytes, token), cancellationToken);

    private static async Task<T> WithStagedFileAsync<T>(
        string path, byte[] bytes, Func<string, CancellationToken, Task<T>> commit, CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        string temporary = path + $".{Guid.NewGuid():N}.tmp";
        try
        {
            await File.WriteAllBytesAsync(temporary, bytes, cancellationToken);
            return await commit(temporary, cancellationToken);
        }
        finally
        {
            File.Delete(temporary);
        }
    }

    private static async Task<bool> CommitImmutableAsync(string temporary, string path, byte[] bytes, CancellationToken cancellationToken)
    {
        try
        {
            File.Move(temporary, path, overwrite: false);
            return true;
        }
        catch (IOException) when (File.Exists(path))
        {
            byte[] existing = await File.ReadAllBytesAsync(path, cancellationToken);
            if (!existing.AsSpan().SequenceEqual(bytes))
            {
                throw new ExportDestinationConflictException();
            }

            return false;
        }
    }

    private async Task RequireLaunchAuthorityAsync(Guid launchId, SupervisedClaim authority, CancellationToken ct)
    {
        if (!await this.Supervisor.VerifyLaunchAuthorityAsync(authority, launchId, ct))
        {
            throw new WorkerLaunchUncertainException("The controlled runner lost launch authority before candidate acceptance.");
        }
    }

    private static string Location(IsolatedWorkerRequest request) =>
        $"{new OperationKey(request.Address.Tenant).Value}/{request.LaunchId:N}.csv";

    private async ValueTask<IsolatedWorkerObservation> RecordStopAsync(Guid id, CancellationToken cancellationToken)
    {
        var slot = this.launches.GetOrAdd(id, static _ => new LaunchSlot());
        await slot.Gate.WaitAsync(cancellationToken);
        try
        {
            var prior = slot.Current;
            var stopped = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, prior?.Observation.ActualSpend ?? 0L);
            slot.Current = new(prior?.Request, stopped, prior?.Candidate);
            return stopped;
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    private sealed class LaunchSlot
    {
        internal readonly SemaphoreSlim Gate = new(1, 1);
        internal volatile Launch? Current;
    }

    private sealed record Launch(IsolatedWorkerRequest? Request, IsolatedWorkerObservation Observation, ExportResult? Candidate);
}

internal sealed class ExportDestinationConflictException()
    : InvalidOperationException("The immutable destination has different bytes for the same identity.");
