using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>Verifies a result artifact that <see cref="DockerWorkerIsolationBackend"/> wrote to a shared directory.</summary>
/// <remarks>The verifier reads the bytes again, checks their SHA-256, length and location, and compares them with the result.</remarks>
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

        string path = this.store.PathFor(reference.Sha256);
        if (!File.Exists(path))
        {
            return false;
        }

        byte[] bytes = await File.ReadAllBytesAsync(path, cancellationToken);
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
