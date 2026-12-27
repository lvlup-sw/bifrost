// =============================================================================
// <copyright file="BifrostServerSharedDatabaseAdmission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Stages atomic standalone job and workflow-start admissions into <c>Bifrost.Server</c> inside a caller-owned
/// <see cref="NpgsqlTransaction"/> via the versioned <c>bifrost_allocation.admit_remote_v1</c> stored procedure,
/// performing a major/minor contract handshake and emitting <c>pg_notify</c> inside the caller's transaction.
/// </summary>
/// <remarks>
/// <c>admit_remote_v1</c> locks the row of the target pool in <c>bifrost_allocation.pool</c> <c>FOR NO KEY UPDATE</c>, and
/// PostgreSQL holds this lock until the caller's transaction ends. Admissions to one pool therefore run one at a time, and a
/// grant from <c>grant_workflow_batch</c>, which takes the same lock, waits for them. Keep the transaction short after an
/// admission. In return, concurrent admissions cannot exceed the pending capacity of the pool, and <c>Bifrost.Server</c>
/// must already have provisioned the pool.
/// </remarks>
public sealed class BifrostServerSharedDatabaseAdmission
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    private static readonly string EmptyGraphDigest = new('0', 64);

    private readonly PostgresAllocator allocator = new();
    private readonly string defaultPool;
    private readonly RemoteAdmissionContractVersion clientVersion;

    /// <summary>Initializes a new instance of the <see cref="BifrostServerSharedDatabaseAdmission"/> class.</summary>
    /// <param name="defaultPool">Default <c>Bifrost.Server</c> pool name (defaults to <c>default</c>).</param>
    /// <param name="clientVersion">Client contract version sent during the <c>admit_remote_v1</c> handshake.</param>
    public BifrostServerSharedDatabaseAdmission(
        string defaultPool = "default",
        RemoteAdmissionContractVersion? clientVersion = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultPool);
        this.defaultPool = defaultPool;
        this.clientVersion = clientVersion ?? RemoteAdmissionContractVersion.V1;
    }

    /// <summary>Gets the client contract version used by this admission client.</summary>
    public RemoteAdmissionContractVersion ClientVersion => this.clientVersion;

    /// <summary>
    /// Stages a standalone <c>Bifrost.Server</c> job inside <paramref name="transaction"/> via <c>bifrost_allocation.admit_remote_v1</c>.
    /// </summary>
    /// <param name="transaction">The caller's active read-committed or repeatable-read PostgreSQL transaction.</param>
    /// <param name="tenant">The authorized tenant identifier.</param>
    /// <param name="request">The standalone job start request.</param>
    /// <param name="pool">Optional target pool override.</param>
    /// <param name="deadline">Optional admission deadline (defaults to 1 hour from UTC now).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The staged <see cref="RemoteAdmissionReceipt"/>.</returns>
    public async ValueTask<RemoteAdmissionReceipt> AdmitJobAsync(
        NpgsqlTransaction transaction,
        string tenant,
        ServerJobStartRequest request,
        string? pool = null,
        DateTimeOffset? deadline = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.JobName);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.OperationKey);

        string targetPool = string.IsNullOrWhiteSpace(pool) ? this.defaultPool : pool;
        string jobScope = $"job:{request.OperationKey}";
        Guid invocationId = DeriveDeterministicGuid($"{tenant}\0{targetPool}\0job\0{request.JobName}@{request.JobVersion}\0{request.OperationKey}");
        JsonElement inputJson = SerializeToElement(request.Input);

        string payloadJson = JsonSerializer.Serialize(
            new
            {
                kind = "job",
                deploymentId = request.DeploymentId,
                graphDigest = EmptyGraphDigest,
                workflowScope = jobScope,
                jobName = request.JobName,
                jobVersion = request.JobVersion,
                operationKey = request.OperationKey,
                effectScope = invocationId.ToString("N"),
                input = inputJson,
            },
            WireOptions);

        var allocation = new AllocationRequest(
            Tenant: tenant,
            Scope: jobScope,
            Generation: 1,
            InvocationId: invocationId,
            Pool: targetPool,
            OperationKey: request.OperationKey,
            Payload: payloadJson,
            Deadline: deadline ?? DateTimeOffset.UtcNow.AddHours(1))
        {
            FairnessKey = request.FairnessKey,
        };

        return await this.allocator.AdmitRemoteV1Async(
            transaction,
            allocation,
            this.clientVersion,
            priority: 0,
            cancellationToken);
    }

    /// <summary>
    /// Stages an atomic <c>Bifrost.Server</c> workflow start inside <paramref name="transaction"/> via
    /// <c>bifrost_allocation.admit_remote_v1</c> so the workflow starts if and only if the caller's domain writes commit.
    /// </summary>
    /// <param name="transaction">The caller's active read-committed or repeatable-read PostgreSQL transaction.</param>
    /// <param name="tenant">The authorized tenant identifier.</param>
    /// <param name="request">The workflow start request.</param>
    /// <param name="pool">Optional target pool override.</param>
    /// <param name="deadline">Optional admission deadline (defaults to 1 hour from UTC now).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The staged <see cref="RemoteAdmissionReceipt"/>.</returns>
    public async ValueTask<RemoteAdmissionReceipt> AdmitWorkflowStartAsync(
        NpgsqlTransaction transaction,
        string tenant,
        ServerWorkflowStartRequest request,
        string? pool = null,
        DateTimeOffset? deadline = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.WorkflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Scope);
        ArgumentNullException.ThrowIfNull(request.InitialState);

        string targetPool = string.IsNullOrWhiteSpace(pool) ? this.defaultPool : pool;
        string opKey = !string.IsNullOrWhiteSpace(request.OperationKey)
            ? request.OperationKey
            : $"workflow-start:{request.WorkflowName}:{request.WorkflowVersion}:{request.Scope}";
        string startScope = $"workflow-start:{request.WorkflowName}:{request.WorkflowVersion}:{request.Scope}";
        Guid invocationId = DeriveDeterministicGuid($"{tenant}\0{targetPool}\0wf-start\0{startScope}\0{opKey}");

        string payloadJson = JsonSerializer.Serialize(
            new
            {
                kind = "workflow-start",
                deploymentId = request.DeploymentId,
                graphDigest = EmptyGraphDigest,
                workflowName = request.WorkflowName,
                workflowVersion = request.WorkflowVersion,
                workflowScope = request.Scope,
                jobName = "__workflow_start__",
                jobVersion = 1,
                operationKey = opKey,
                effectScope = invocationId.ToString("N"),
                input = JsonSerializer.SerializeToElement(new { request.Scope }, WireOptions),
                workflowStart = request,
            },
            WireOptions);

        var allocation = new AllocationRequest(
            Tenant: tenant,
            Scope: startScope,
            Generation: 1,
            InvocationId: invocationId,
            Pool: targetPool,
            OperationKey: opKey,
            Payload: payloadJson,
            Deadline: deadline ?? DateTimeOffset.UtcNow.AddHours(1));

        return await this.allocator.AdmitRemoteV1Async(
            transaction,
            allocation,
            this.clientVersion,
            priority: 0,
            cancellationToken);
    }

    private static Guid DeriveDeterministicGuid(string identity)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(identity), hash);
        Span<byte> uuid = stackalloc byte[16];
        hash[..16].CopyTo(uuid);
        uuid[6] = (byte)((uuid[6] & 0x0F) | 0x50);
        uuid[8] = (byte)((uuid[8] & 0x3F) | 0x80);
        return new Guid(uuid, bigEndian: true);
    }

    private static JsonElement SerializeToElement(object? value)
    {
        if (value is JsonElement element)
        {
            return element.Clone();
        }

        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        using var doc = JsonDocument.Parse(bytes);
        return doc.RootElement.Clone();
    }
}
