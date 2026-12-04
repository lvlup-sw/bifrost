using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;

namespace Strategos.PrAssurance;

internal sealed class AssuranceWorker(PrivateEvidence evidence)
{
    internal async Task<IsolatedWorkerObservation> RunAsync(IsolatedWorkerRequest assignment, CancellationToken cancellationToken = default)
    {
        if (assignment.Executable.Job.Name != AssuranceDefinition.Job || assignment.Executable.Job.Version != 1 ||
            assignment.Executable.ArtifactDigest != AssuranceDefinition.ImageDigest ||
            assignment.InputSchema != AssuranceDefinition.InputSchema || assignment.ResultSchema != AssuranceDefinition.ResultSchema)
        {
            return new(IsolatedWorkerState.Failed, 0);
        }

        var request = AssuranceJson.Read<ReviewRequest>(assignment.Input);
        if (request.Snapshot.Tenant != assignment.Address.Tenant || request.Snapshot.Generation != assignment.Address.Generation ||
            request.Snapshot.Scope != assignment.Address.Scope || request.Summary.Length > 8192)
        {
            return new(IsolatedWorkerState.Failed, 0);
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

        var artifact = await evidence.WriteAsync(new ReviewEvidence(request.Snapshot, notes.ToImmutable()), cancellationToken).ConfigureAwait(false);
        return new(IsolatedWorkerState.Succeeded, 0, new WorkerResultArtifact(artifact, artifact.Sha256),
            AssuranceJson.Element(artifact), assignment.ActivationId, assignment.Executable.ArtifactDigest);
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

    internal async Task<ArtifactRefV1> WriteAsync(ReviewEvidence report, CancellationToken cancellationToken)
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
                _ = await this.ReadAsync(artifact, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            File.Delete(staged);
        }

        return artifact;
    }

    internal async Task<ReviewEvidence> ReadAsync(ArtifactRefV1 artifact, CancellationToken cancellationToken)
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

        return JsonSerializer.Deserialize<ReviewEvidence>(bytes, AssuranceJson.Options) ??
            throw new InvalidDataException("An immutable review report is required.");
    }
}

internal sealed class AssuranceArtifactVerifier(PrivateEvidence evidence) : IWorkerArtifactVerifier
{
    public async ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result, CancellationToken cancellationToken)
    {
        try
        {
            return AssuranceJson.Read<ArtifactRefV1>(result) == artifact.Reference && artifact.ObjectVersion == artifact.Reference.Sha256 &&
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
