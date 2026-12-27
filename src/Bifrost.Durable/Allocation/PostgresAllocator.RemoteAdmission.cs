// =============================================================================
// <copyright file="PostgresAllocator.RemoteAdmission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>Identifies the major and minor schema-contract version for <c>bifrost_allocation.admit_remote_v1</c>.</summary>
/// <param name="Major">The breaking contract major version.</param>
/// <param name="Minor">The additive contract minor version.</param>
public readonly record struct RemoteAdmissionContractVersion(int Major, int Minor)
{
    /// <summary>Gets the baseline <c>1.0</c> shared-database remote admission contract version.</summary>
    public static RemoteAdmissionContractVersion V1 { get; } = new(1, 0);

    /// <inheritdoc />
    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"{this.Major}.{this.Minor}");
}

/// <summary>
/// Thrown when a client calls <c>bifrost_allocation.admit_remote_v1</c> with a contract major version that does not
/// match the server schema or a client minor version newer than the installed server migration.
/// </summary>
public sealed class IncompatibleRemoteAdmissionContractException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="IncompatibleRemoteAdmissionContractException"/> class.</summary>
    /// <param name="clientVersion">The contract version requested by the client.</param>
    /// <param name="serverVersion">The contract version installed on the PostgreSQL server.</param>
    /// <param name="message">Diagnostic incompatibility message.</param>
    /// <param name="innerException">Optional underlying PostgreSQL exception.</param>
    public IncompatibleRemoteAdmissionContractException(
        RemoteAdmissionContractVersion clientVersion,
        RemoteAdmissionContractVersion serverVersion,
        string message,
        Exception? innerException = null)
        : base(message, innerException)
    {
        this.ClientVersion = clientVersion;
        this.ServerVersion = serverVersion;
    }

    /// <summary>Gets the contract version requested by the client.</summary>
    public RemoteAdmissionContractVersion ClientVersion { get; }

    /// <summary>Gets the contract version installed on the PostgreSQL server.</summary>
    public RemoteAdmissionContractVersion ServerVersion { get; }
}

/// <summary>Result returned by <c>bifrost_allocation.admit_remote_v1</c> inside a caller-owned PostgreSQL transaction.</summary>
/// <param name="Status">The staged intent and pending-slot disposition.</param>
/// <param name="InvocationId">The canonical invocation identifier.</param>
/// <param name="WorkId">The existing allocated work identifier when <paramref name="Status"/> is <see cref="IntentStatus.Duplicate"/> and already granted.</param>
/// <param name="AdmittedAt">The grant timestamp when <paramref name="WorkId"/> is present.</param>
/// <param name="ServerVersion">The negotiated server contract version.</param>
public sealed record RemoteAdmissionReceipt(
    IntentStatus Status,
    Guid InvocationId,
    Guid? WorkId,
    DateTimeOffset? AdmittedAt,
    RemoteAdmissionContractVersion ServerVersion);

public sealed partial class PostgresAllocator
{
    private const string AdmitRemoteV1Sql = """
        SELECT status, invocation_id, work_id, admitted_at, server_major, server_minor
        FROM bifrost_allocation.admit_remote_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
        """;

    /// <summary>
    /// Admits a job or workflow start inside the caller's PostgreSQL transaction via the versioned
    /// <c>bifrost_allocation.admit_remote_v1</c> stored procedure, performing a major/minor contract handshake and
    /// staging <c>pg_notify</c> inside <paramref name="transaction"/>.
    /// </summary>
    /// <remarks>
    /// <c>admit_remote_v1</c> locks the row of the target pool in <c>bifrost_allocation.pool</c> <c>FOR NO KEY UPDATE</c>, and
    /// PostgreSQL holds this lock until <paramref name="transaction"/> ends. Admissions to one pool therefore run one at a
    /// time, and a grant from <c>grant_workflow_batch</c>, which takes the same lock, waits for them. Keep the transaction
    /// short after an admission. In return, concurrent admissions cannot exceed the pending capacity of the pool.
    /// </remarks>
    /// <param name="transaction">The caller's active read-committed or repeatable-read transaction.</param>
    /// <param name="request">The immutable allocation request to stage.</param>
    /// <param name="clientVersion">Optional client contract version (defaults to <see cref="RemoteAdmissionContractVersion.V1"/>).</param>
    /// <param name="priority">Optional integer priority within a turn.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The staged <see cref="RemoteAdmissionReceipt"/>.</returns>
    public async Task<RemoteAdmissionReceipt> AdmitRemoteV1Async(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        RemoteAdmissionContractVersion? clientVersion = null,
        int priority = 0,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(request);
        if (transaction.IsolationLevel is not (IsolationLevel.ReadCommitted or IsolationLevel.RepeatableRead))
        {
            throw new InvalidOperationException("Shared-database admission requires a read-committed or repeatable-read transaction.");
        }

        var version = clientVersion ?? RemoteAdmissionContractVersion.V1;
        byte[] fingerprint = Fingerprint(request);

        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        await using var command = new NpgsqlCommand(AdmitRemoteV1Sql, connection, transaction);
        AddIntParam(command, version.Major);
        AddIntParam(command, version.Minor);
        AddTextParam(command, request.Tenant);
        AddTextParam(command, request.Scope);
        AddLongParam(command, request.Generation);
        AddGuidParam(command, request.InvocationId);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.OperationKey);
        AddByteaParam(command, fingerprint);
        AddTextParam(command, request.Payload);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddNullableTimestampParam(command, request.FirstGrantAfter);
        AddIntParam(command, priority);

        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException("admit_remote_v1 returned no admission row.");
            }

            string rawStatus = reader.GetString(0);
            Guid invocationId = reader.GetGuid(1);
            Guid? workId = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetGuid(2);
            DateTimeOffset? admittedAt = await reader.IsDBNullAsync(3, cancellationToken)
                ? null
                : await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
            var serverVersion = new RemoteAdmissionContractVersion(reader.GetInt32(4), reader.GetInt32(5));
            IntentStatus status = rawStatus switch
            {
                "Recorded" => IntentStatus.Recorded,
                "Duplicate" => IntentStatus.Duplicate,
                "Conflict" => IntentStatus.Conflict,
                "Superseded" => IntentStatus.Superseded,
                "UnknownGeneration" => IntentStatus.UnknownGeneration,
                "PendingOverloaded" => IntentStatus.PendingOverloaded,
                _ => throw new InvalidOperationException($"admit_remote_v1 returned unrecognized status '{rawStatus}'."),
            };

            return new RemoteAdmissionReceipt(status, invocationId, workId, admittedAt, serverVersion);
        }
        catch (PostgresException pgEx) when (pgEx.MessageText.StartsWith("BIFROST_UNPROVISIONED_POOL:", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Execution pool '{request.Pool}' is not provisioned for workflow or shared-database remote admission.",
                pgEx);
        }
        catch (PostgresException pgEx) when (pgEx.MessageText.StartsWith("BIFROST_REMOTE_ADMISSION_", StringComparison.Ordinal))
        {
            var serverVersion = TryParseVersionToken(pgEx.MessageText, "server=") ?? new RemoteAdmissionContractVersion(0, 0);
            throw new IncompatibleRemoteAdmissionContractException(
                version,
                serverVersion,
                $"Shared-database admission contract mismatch: client requested v{version}, server supports v{serverVersion} ({pgEx.MessageText}).",
                pgEx);
        }
    }

    private static RemoteAdmissionContractVersion? TryParseVersionToken(string message, string key)
    {
        int idx = message.IndexOf(key, StringComparison.Ordinal);
        if (idx < 0)
        {
            return null;
        }

        ReadOnlySpan<char> tail = message.AsSpan(idx + key.Length);
        int comma = tail.IndexOf(',');
        if (comma >= 0)
        {
            tail = tail[..comma];
        }

        int dot = tail.IndexOf('.');
        if (dot <= 0)
        {
            return null;
        }

        if (int.TryParse(tail[..dot], NumberStyles.Integer, CultureInfo.InvariantCulture, out int major) &&
            int.TryParse(tail[(dot + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out int minor))
        {
            return new RemoteAdmissionContractVersion(major, minor);
        }

        return null;
    }
}
