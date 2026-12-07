using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Execution;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;

namespace Strategos.PrAssurance;

internal sealed class AssuranceWorker : IAsyncDisposable
{
    private readonly ServiceProvider provider;
    private readonly DurableWorkerHandlers handlers;

    internal AssuranceWorker(PrivateEvidence evidence)
    {
        var service = AssuranceDefinition.CompiledService;
        var activation = AssuranceDefinition.Activation(service, new()).Current.Manifest;
        var services = new ServiceCollection();
        services.AddSingleton(evidence);
        services.AddScoped<StaticReviewWorker>();
        services.AddScoped<PreparePatchWorker>();
        var jobs = services.AddBifrostDurableWorker(service.Worker, activation, activation.Workers, AssuranceJson.Options);
        jobs.For(AssuranceDefinition.Jobs.StaticReviewV1).Use<StaticReviewWorker>();
        jobs.For(AssuranceDefinition.Jobs.PreparePatchV1).Use<PreparePatchWorker>();
        this.provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        this.handlers = this.provider.GetRequiredService<DurableWorkerHandlers>();
    }

    internal async Task<IsolatedWorkerObservation> RunAsync(IsolatedWorkerRequest assignment, CancellationToken cancellationToken = default)
    {
        try
        {
            var snapshot = assignment.InputSchema switch
            {
                AssuranceDefinition.InputSchema => AssuranceJson.Read<ReviewRequest>(assignment.Input).Snapshot,
                RepairFinding.InputSchema => AssuranceJson.Read<RepairRequest>(assignment.Input).Snapshot,
                _ => null,
            };
            if (snapshot is null || snapshot.Tenant != assignment.Address.Tenant || snapshot.Generation != assignment.Address.Generation ||
                snapshot.Scope != assignment.Address.Scope)
            {
                return new(IsolatedWorkerState.Failed, 0);
            }

            var result = await this.handlers.InvokeAsync(assignment, cancellationToken).ConfigureAwait(false);
            var artifact = assignment.ResultSchema == RepairFinding.ResultSchema
                ? AssuranceJson.Read<Patch>(result).Artifact : AssuranceJson.Read<ArtifactRefV1>(result);
            return new(IsolatedWorkerState.Succeeded, 0, new WorkerResultArtifact(artifact, artifact.Sha256),
                result, assignment.ActivationId, assignment.Executable.ArtifactDigest);
        }
        catch (Exception error) when (error is InvalidOperationException or JsonException or ArgumentException)
        {
            return new(IsolatedWorkerState.Failed, 0);
        }
    }

    public ValueTask DisposeAsync() => this.provider.DisposeAsync();
}

internal sealed class StaticReviewWorker(PrivateEvidence evidence) : IJobHandler<ReviewRequest, ArtifactRefV1>
{
    public async ValueTask<ArtifactRefV1> HandleAsync(ReviewRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        if (request.Summary is not { Length: <= 8192 })
        {
            throw new ArgumentException("Expected a bounded PR summary.", nameof(request));
        }

        var notes = ImmutableArray.CreateBuilder<string>();
        if (request.Summary.Trim().Length < 12)
        {
            notes.Add("Describe the intent of the change in the pull request summary.");
        }

        if (request.Summary.Any(character => character == '\t'))
        {
            notes.Add("Use spaces for readable formatting in the pull request summary.");
        }

        if (notes.Count == 0)
        {
            notes.Add("The submitted summary passed the sample's static readability checks.");
        }

        return await evidence.WriteAsync(new ReviewEvidence(request.Snapshot, notes.ToImmutable()), cancellationToken).ConfigureAwait(false);
    }
}

internal sealed class PreparePatchWorker(PrivateEvidence evidence) : IJobHandler<RepairRequest, Patch>
{
    public async ValueTask<Patch> HandleAsync(RepairRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        var candidate = request.BuildCandidate();
        var artifact = await evidence.WriteAsync(candidate, cancellationToken).ConfigureAwait(false);
        return new(artifact);
    }
}

internal sealed class PrivateEvidence
{
    internal const string MediaType = "application/json";
    private readonly string directory;

    internal PrivateEvidence(string directory)
    {
        this.directory = Path.GetFullPath(directory);
        Directory.CreateDirectory(this.directory);
    }

    internal async Task<ArtifactRefV1> WriteAsync<T>(T report, CancellationToken cancellationToken)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(report, AssuranceJson.Options);
        var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
        var artifact = new ArtifactRefV1(1, "sha256:" + digest, digest, MediaType, bytes.Length);
        var target = Path.Combine(this.directory, digest);
        var staged = Path.Combine(this.directory, $".{Guid.NewGuid():N}.tmp");
        try
        {
            await File.WriteAllBytesAsync(staged, bytes, cancellationToken).ConfigureAwait(false);
            try
            {
                File.Move(staged, target, overwrite: false);
            }
            catch (IOException) when (File.Exists(target))
            {
                _ = await this.ReadAsync<T>(artifact, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            File.Delete(staged);
        }

        return artifact;
    }

    internal Task<ReviewEvidence> ReadAsync(ArtifactRefV1 artifact, CancellationToken cancellationToken) =>
        this.ReadAsync<ReviewEvidence>(artifact, cancellationToken);

    internal async Task<T> ReadAsync<T>(ArtifactRefV1 artifact, CancellationToken cancellationToken)
    {
        _ = WireJson.Serialize(artifact);
        if (artifact.Length is < 1 or > 65_536 || artifact.MediaType != MediaType || artifact.Location != "sha256:" + artifact.Sha256)
        {
            throw new InvalidDataException("Expected a private content-addressed review artifact.");
        }

        var path = Path.Combine(this.directory, artifact.Sha256);
        await using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 4096, useAsync: true);
        if (file.Length != artifact.Length)
        {
            throw new InvalidDataException("The review artifact length differs from its receipt.");
        }

        var bytes = new byte[(int)artifact.Length];
        await file.ReadExactlyAsync(bytes, cancellationToken).ConfigureAwait(false);
        if (file.ReadByte() != -1 || Convert.ToHexStringLower(SHA256.HashData(bytes)) != artifact.Sha256)
        {
            throw new InvalidDataException("The review artifact digest differs from its receipt.");
        }

        return JsonSerializer.Deserialize<T>(bytes, AssuranceJson.Options) ??
            throw new InvalidDataException("An immutable artifact is required.");
    }
}

internal sealed class AssuranceArtifactVerifier(PrivateEvidence evidence) : IWorkerArtifactVerifier
{
    public async ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result, CancellationToken cancellationToken)
    {
        try
        {
            if (request.ResultSchema == RepairFinding.ResultSchema)
            {
                var patch = AssuranceJson.Read<Patch>(result);
                return patch.Artifact == artifact.Reference && artifact.ObjectVersion == artifact.Reference.Sha256 &&
                    await evidence.ReadAsync<PatchCandidate>(artifact.Reference, cancellationToken).ConfigureAwait(false) ==
                    AssuranceJson.Read<RepairRequest>(request.Input).BuildCandidate();
            }

            return request.ResultSchema == AssuranceDefinition.ResultSchema && AssuranceJson.Read<ArtifactRefV1>(result) == artifact.Reference && artifact.ObjectVersion == artifact.Reference.Sha256 &&
                (await evidence.ReadAsync(artifact.Reference, cancellationToken).ConfigureAwait(false)).Snapshot ==
                AssuranceJson.Read<ReviewRequest>(request.Input).Snapshot;
        }
        catch (Exception error) when (error is IOException or JsonException or ArgumentException)
        {
            return false;
        }
    }
}

internal sealed class ReadOnlyReviewEffects : IWorkerEffectReconciler
{
    public ValueTask<WorkerEffectDecision> ReconcileAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
}
