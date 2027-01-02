using System.Collections.Frozen;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Buffers;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>Resolves worker images and identities from an exact operator-approved deployment manifest.</summary>
public sealed class PinnedWorkerIsolationDeployments : IWorkerIsolationDeployments
{
    private const string Contract = "bifrost-worker-deployments/v1";
    private const int MaximumManifestBytes = 4 * 1024 * 1024;
    private readonly FrozenDictionary<(string Tenant, string ActivationId, VersionedKey Job), WorkerDeploymentBinding> bindings;

    private PinnedWorkerIsolationDeployments(WorkerDeploymentManifest manifest)
    {
        if (manifest.Contract != Contract || manifest.Bindings.Length == 0)
        {
            throw new InvalidDataException("The worker deployment manifest has an unsupported contract or no bindings.");
        }

        var entries = new Dictionary<(string Tenant, string ActivationId, VersionedKey Job), WorkerDeploymentBinding>();
        foreach (var entry in manifest.Bindings)
        {
            if (entry is null || !entry.IsValid())
            {
                throw new InvalidDataException("A worker deployment binding has invalid identity or digests.");
            }

            if (!entries.TryAdd((entry.Tenant, entry.ActivationId, entry.Executable.Job), entry))
            {
                throw new InvalidDataException("The worker deployment manifest repeats a tenant, activation, and job.");
            }
        }

        this.bindings = entries.ToFrozenDictionary();
    }

    /// <summary>Loads the exact manifest bytes pinned by the deployment's trusted configuration.</summary>
    /// <remarks>Use the immutable path and an independently configured SHA-256. The file contains identities rather than credentials.</remarks>
    public static async Task<PinnedWorkerIsolationDeployments> LoadAsync(string path, string expectedSha256,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(expectedSha256);
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (!Path.IsPathFullyQualified(path))
        {
            throw new ArgumentException("Use the full path of the approved worker deployment manifest.", nameof(path));
        }

        if (!RecoveryReference.IsSha256(expectedSha256))
        {
            throw new ArgumentException("Use a lowercase SHA-256 digest of the approved manifest bytes.", nameof(expectedSha256));
        }

        await using var input = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 8192, useAsync: true);
        if (input.Length > MaximumManifestBytes)
        {
            throw new InvalidDataException("The worker deployment manifest exceeds its size limit.");
        }

        using var output = await BoundedStreamReader.ReadToPooledWriterAsync(input, MaximumManifestBytes, cancellationToken);

        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(output.WrittenSpan, digest);
        if (Convert.ToHexStringLower(digest) != expectedSha256)
        {
            throw new InvalidDataException("The worker deployment manifest bytes do not match the approved digest.");
        }

        try
        {
            var manifest = JsonSerializer.Deserialize(output.WrittenSpan, WorkerDeploymentManifestJson.Default.WorkerDeploymentManifest)
                ?? throw new InvalidDataException("The worker deployment manifest is empty.");
            return new(manifest);
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            throw new InvalidDataException("The worker deployment manifest is malformed.");
        }
    }

    internal bool Matches(string tenant, string activation, ActivatedJobExecutable executable, string identity)
    {
        foreach (var key in this.bindings.Keys)
        {
            if (key.ActivationId == activation && key.Job == executable.Job && key.Tenant != tenant)
            {
                return false;
            }
        }

        return this.bindings.TryGetValue((tenant, activation, executable.Job), out var binding) &&
            binding.Executable == executable && binding.WorkerIdentity == identity;
    }

    /// <inheritdoc/>
    public WorkerIsolationDeployment? Resolve(IsolatedWorkerRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.bindings.TryGetValue((request.Address.Tenant, request.ActivationId, request.Executable.Job), out var binding)
            && binding.Executable == request.Executable
            ? new(binding.Executable.ArtifactDigest, binding.Image, binding.WorkerIdentity)
            : null;
    }
}

internal sealed record WorkerDeploymentManifest(string Contract, WorkerDeploymentBinding[] Bindings);

internal sealed record WorkerDeploymentBinding(string Tenant, string ActivationId, ActivatedJobExecutable Executable, string Image, string WorkerIdentity)
{
    internal bool IsValid() =>
        !string.IsNullOrWhiteSpace(this.Tenant) && RecoveryReference.IsSha256(this.ActivationId)
        && !string.IsNullOrWhiteSpace(this.Executable.Job.Name) && this.Executable.Job.Version > 0
        && !string.IsNullOrWhiteSpace(this.Executable.Handler) && RecoveryReference.IsSha256(this.Executable.ArtifactDigest)
        && RecoveryReference.IsSha256(this.Executable.HandlerDigest) && RecoveryReference.IsSha256(this.Executable.InputReaderDigest)
        && RecoveryReference.IsSha256(this.Executable.ResultReaderDigest)
        && new WorkerIsolationDeployment(this.Executable.ArtifactDigest, this.Image, this.WorkerIdentity).IsPinnedTo(this.Executable.ArtifactDigest);
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, AllowDuplicateProperties = false,
    RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true)]
[JsonSerializable(typeof(WorkerDeploymentManifest))]
internal sealed partial class WorkerDeploymentManifestJson : JsonSerializerContext;
