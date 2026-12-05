using System.Security.Cryptography;
using System.Text.Json;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>Opens the exact version of a private result artifact within the runner's authorized object namespace.</summary>
public interface IIsolatedInferenceArtifactStore
{
    /// <summary>Returns the bytes at the immutable object version, or null if the reference cannot be established.</summary>
    ValueTask<Stream?> OpenAsync(
        IsolatedWorkerRequest request, WorkerResultArtifact artifact, CancellationToken cancellationToken);
}

// Reuse the worker artifact namespace and immutable version authority used by recovery.
internal sealed class VersionedInferenceArtifactStore(
    IWorkerRecoveryArtifactSource source, IRecoveryArtifactReader reader) : IIsolatedInferenceArtifactStore
{
    public async ValueTask<Stream?> OpenAsync(
        IsolatedWorkerRequest request, WorkerResultArtifact artifact, CancellationToken cancellationToken)
    {
        var retained = await source.FindAsync(request, artifact, cancellationToken).ConfigureAwait(false);
        if (retained?.Reference is not { } reference ||
            !RecoveryWorkerArtifactRegistrar.Matches(request.Address, artifact, reference))
        {
            return null;
        }

        var opened = await reader.OpenVerifiedVersionAsync(reference, cancellationToken).ConfigureAwait(false);
        return opened is RecoveryArtifactRead.Available available ? available.Content : null;
    }
}

internal sealed class IsolatedInferenceArtifactReader(IIsolatedInferenceArtifactStore store)
{
    private const int MaximumArtifactBytes = 1_048_576;

    internal async ValueTask<WorkerInferenceCandidate?> ReadAsync(
        IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement typedOutput, CancellationToken ct)
    {
        var reference = artifact.Reference;
        if (request.IngressActor is null || reference.Length is < 1 or > MaximumArtifactBytes ||
            !string.Equals(reference.MediaType, "application/json", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        try
        {
            await using var stream = await store.OpenAsync(request, artifact, ct).ConfigureAwait(false);
            if (stream is null)
            {
                return null;
            }

            var bytes = new byte[(int)reference.Length + 1];
            var length = await stream.ReadAtLeastAsync(bytes, bytes.Length, false, ct)
                .ConfigureAwait(false);
            if (length != reference.Length ||
                Convert.ToHexStringLower(SHA256.HashData(bytes.AsSpan(0, length))) != reference.Sha256)
            {
                return null;
            }

            using var json = JsonDocument.Parse(bytes.AsMemory(0, length), new JsonDocumentOptions { AllowDuplicateProperties = false });
            var candidate = json.RootElement.Deserialize<WorkerInferenceCandidate>(JsonSerializerOptions.Web);
            return candidate is not null && candidate.Tenant == request.Address.Tenant && candidate.Actor == request.IngressActor &&
                candidate.InvocationId == request.Address.InvocationId && candidate.Generation == request.Address.Generation &&
                candidate.AttemptId == request.LaunchId && candidate.Output.ValueKind != JsonValueKind.Undefined &&
                candidate.Output.GetRawText() == typedOutput.GetRawText()
                ? candidate
                : null;
        }
        catch (Exception error) when (error is IOException or JsonException or NotSupportedException)
        {
            return null;
        }
    }
}
