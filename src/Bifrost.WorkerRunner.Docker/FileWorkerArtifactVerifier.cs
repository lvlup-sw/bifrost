using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>Verifies a result artifact that <see cref="DockerWorkerIsolationBackend"/> wrote to a shared directory.</summary>
/// <remarks>
/// The verifier checks that the backend bound the artifact to the requested launch. Then it reads the bytes again, checks
/// their SHA-256, length and location, and compares them with the result. An I/O failure throws
/// <see cref="WorkerLaunchUncertainException"/>, so the supervisor tries again later. An access failure fails the verification.
/// </remarks>
public sealed class FileWorkerArtifactVerifier : IWorkerArtifactVerifier
{
    private readonly FileWorkerArtifactStore store;

    /// <summary>Creates a verifier for the artifact directory of the backend.</summary>
    /// <param name="artifactDirectory">The directory set in <see cref="DockerWorkerIsolationOptions.ArtifactDirectory"/>.</param>
    public FileWorkerArtifactVerifier(string artifactDirectory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(artifactDirectory);
        this.store = new FileWorkerArtifactStore(artifactDirectory);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(artifact);
        var reference = artifact.Reference;
        if (reference.SchemaVersion != 1 || reference.MediaType != FileWorkerArtifactStore.MediaType ||
            reference.Sha256.Length != 64 || !reference.Sha256.All(char.IsAsciiHexDigitLower) ||
            reference.Location != FileWorkerArtifactStore.Location(reference.Sha256) || artifact.ObjectVersion != reference.Sha256)
        {
            return false;
        }

        byte[] bytes;
        try
        {
            string binding = this.store.BindingFor(request.LaunchId);
            string path = this.store.PathFor(reference.Sha256);
            if (!File.Exists(binding) || !File.Exists(path) ||
                await File.ReadAllTextAsync(binding, cancellationToken) != reference.Sha256)
            {
                return false;
            }

            bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
        catch (IOException error)
        {
            throw new WorkerLaunchUncertainException("The result artifact cannot be read now.", error);
        }

        if (bytes.Length != reference.Length || Convert.ToHexStringLower(SHA256.HashData(bytes)) != reference.Sha256)
        {
            return false;
        }

        try
        {
            return JsonElement.DeepEquals(JsonSerializer.Deserialize<JsonElement>(bytes), result);
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
