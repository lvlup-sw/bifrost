// =============================================================================
// <copyright file="IProgramArtifactCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// Optional distributed cache seam for published Format-4 program bytes, schema adapter bytes
/// (Class C content-addressed immutable payloads), and workflow/service activation pointers
/// (Class D.1 post-commit invalidated pointers). Implemented in <c>Bifrost.Server</c> over
/// <c>HybridCache</c> when registered in DI.
/// </summary>
internal interface IProgramArtifactCache
{
    /// <summary>Probes the shared cache for verified canonical UTF-8 bytes of a published program.</summary>
    ValueTask<byte[]?> TryGetProgramBytesAsync(string tenant, string graphDigest, CancellationToken cancellationToken);

    /// <summary>Stores verified canonical UTF-8 bytes of a published program after commit or database load.</summary>
    ValueTask SetProgramBytesAsync(string tenant, string graphDigest, byte[] utf8Bytes, CancellationToken cancellationToken);

    /// <summary>Probes the shared cache for verified canonical UTF-8 bytes of a schema adapter.</summary>
    ValueTask<byte[]?> TryGetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        CancellationToken cancellationToken);

    /// <summary>Stores verified canonical UTF-8 bytes of a schema adapter after commit or database load.</summary>
    ValueTask SetAdapterBytesAsync(
        string tenant,
        string sourceSchemaDigest,
        string targetSchemaDigest,
        byte[] utf8Bytes,
        CancellationToken cancellationToken);

    /// <summary>Probes the monotonic tenant catalog epoch stored in the shared cache (0 when absent).</summary>
    ValueTask<long> TryGetTenantEpochAsync(string tenant, CancellationToken cancellationToken);

    /// <summary>Probes the shared pointer cache for the service owning a tenant workflow name.</summary>
    ValueTask<(bool Found, ProgramService? Owner)> TryGetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        CancellationToken cancellationToken);

    /// <summary>Stores the service owning a tenant workflow name in the shared pointer cache, fenced by the read epoch.</summary>
    ValueTask SetWorkflowOwnerAsync(
        string tenant,
        string workflowName,
        ProgramService? owner,
        long epoch,
        CancellationToken cancellationToken);

    /// <summary>
    /// Advances the tenant catalog epoch and evicts cached workflow owner pointers and service activation pointer
    /// post-commit so peer replicas reject any in-flight stale fill and receive backplane invalidation immediately.
    /// </summary>
    ValueTask InvalidateActivationPointersAsync(
        string tenant,
        ProgramService service,
        ReadOnlyMemory<string> workflowNames,
        long epoch,
        CancellationToken cancellationToken);

    /// <summary>Probes the shared pointer cache for the active start view of a tenant service.</summary>
    ValueTask<CachedServicePointer?> TryGetServicePointerAsync(
        string tenant,
        ProgramService service,
        CancellationToken cancellationToken);

    /// <summary>Stores the active start view of a tenant service in the shared pointer cache.</summary>
    ValueTask SetServicePointerAsync(
        string tenant,
        ProgramService service,
        CachedServicePointer pointer,
        CancellationToken cancellationToken);

    /// <summary>Advances the tenant catalog epoch and evicts a retired program's cached retirement pointer post-commit.</summary>
    ValueTask InvalidateProgramRetirementAsync(
        string tenant,
        string graphDigest,
        long epoch,
        CancellationToken cancellationToken);
}

/// <summary>Serializable Class D.1 active pointer view for a tenant service, fenced by catalog epoch.</summary>
internal sealed record CachedServicePointer(string? Digest, string? ActivationId, bool Retired, long Epoch);
