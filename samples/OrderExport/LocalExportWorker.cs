using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Samples.OrderExport;

internal sealed class LocalExportWorker(string artifacts, ActivationManifest activation)
    : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler
{
    private readonly Dictionary<Guid, Launch> launches = [];

    public bool EnforcesLaunchAuthority => true;

    internal bool DropNextStart { get; set; }

    internal int Starts { get; private set; }

    internal AttemptSupervisor Supervisor { get; set; } = null!;

    public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
        ValueTask.FromResult(this.launches.TryGetValue(launchId, out var launch)
            ? launch.Observation : new IsolatedWorkerObservation(IsolatedWorkerState.Missing));

    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        if (request.ActivationId != activation.Identity || request.Executable != activation.Workers.Single() ||
            request.InputSchema != OrderExportDefinition.InputSchema || request.ResultSchema != OrderExportDefinition.ResultSchema ||
            !await this.Supervisor.VerifyLaunchAuthorityAsync(authority, request.LaunchId, cancellationToken))
        {
            throw new InvalidOperationException("The runner rejected a launch outside its current activation and lease.");
        }

        if (this.launches.TryGetValue(request.LaunchId, out var prior))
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
        await StoreImmutableAsync(FilePath(artifacts, location), bytes, cancellationToken);
        var artifact = new ArtifactRefV1(1, location, Digest(bytes), "text/csv", bytes.LongLength);
        var running = new IsolatedWorkerObservation(IsolatedWorkerState.Running);
        this.launches.Add(request.LaunchId, new(request, running, new(artifact, request.EffectId, input.Rows.Length, input.Source)));
        this.Starts++;
        if (this.DropNextStart)
        {
            this.DropNextStart = false;
            throw new WorkerLaunchUncertainException("The controlled runner lost its response after storing the launch.");
        }

        return running;
    }

    public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken) =>
        await this.Supervisor.VerifyStopAuthorityAsync(authority, launchId, cancellationToken)
            ? this.Stop(launchId) : new(IsolatedWorkerState.Unknown);

    public async ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken) =>
        await this.Supervisor.VerifyRetirementAuthorityAsync(launchId, cancellationToken)
            ? this.Stop(launchId) : new(IsolatedWorkerState.Unknown);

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

    public ValueTask<WorkerEffectDecision> ReconcileAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
        // Only the publisher can write to the final destination. The fixture has no uncertain worker-side external effect.
        ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);

    internal void Complete(Guid id)
    {
        var launch = this.launches[id];
        if (launch is not { Request: { } request, Candidate: { } output, Observation.State: IsolatedWorkerState.Running })
        {
            throw new InvalidOperationException("The launch has no running CSV candidate.");
        }

        this.launches[id] = launch with
        {
            Observation = new(IsolatedWorkerState.Succeeded, 1, new(output.Artifact, id.ToString("N")),
                JsonSerializer.SerializeToElement(output, ExportJson.Default.ExportResult), request.ActivationId,
                request.Executable.ArtifactDigest),
        };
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

    internal static async Task<bool> StoreImmutableAsync(string path, byte[] bytes, CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        string temporary = path + $".{Guid.NewGuid():N}.tmp";
        try
        {
            await File.WriteAllBytesAsync(temporary, bytes, cancellationToken);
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
        finally
        {
            File.Delete(temporary);
        }
    }

    private static string Location(IsolatedWorkerRequest request) =>
        $"{new OperationKey(request.Address.Tenant).Value}/{request.LaunchId:N}.csv";

    private IsolatedWorkerObservation Stop(Guid id)
    {
        var prior = this.launches.GetValueOrDefault(id);
        var stopped = new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, prior?.Observation.ActualSpend ?? 0L);
        this.launches[id] = new(prior?.Request, stopped, prior?.Candidate);
        return stopped;
    }

    private sealed record Launch(IsolatedWorkerRequest? Request, IsolatedWorkerObservation Observation, ExportResult? Candidate);
}

internal sealed class ExportDestinationConflictException()
    : InvalidOperationException("The immutable destination has different bytes for the same identity.");
