// =============================================================================
// <copyright file="WorkflowKernel.CrossDomain.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using Bifrost.Buffers;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal enum CrossDomainAcceptStatus : short
{
    Started = 1,
    IdempotentReplay = 2,
    Conflict = 3,
}

internal enum CrossDomainReplyStatus : short
{
    Applied = 1,
    IdempotentReplay = 2,
    Conflict = 3,
    SupersededOrUnknown = 4,
}

internal sealed record CrossDomainInvocationEnvelope(
    Guid InvocationId,
    string SourceDomain,
    string TargetDomain,
    Guid SourceRunId,
    Guid SourceVisitId,
    long SourceEpoch,
    string ContractDigest,
    byte[] RequestFingerprint,
    string RequestPayloadJson);

internal sealed record CrossDomainAcceptResult(
    CrossDomainAcceptStatus Status,
    Guid TargetRunId,
    bool Completed,
    string? StoredReplyPayloadJson,
    byte[]? StoredReplyFingerprint);

internal sealed record CrossDomainReplyEnvelope(
    Guid InvocationId,
    string SourceDomain,
    string TargetDomain,
    Guid SourceRunId,
    Guid SourceVisitId,
    string ContractDigest,
    byte[] ReplyFingerprint,
    string ReplyPayloadJson);

internal abstract partial class WorkflowKernel
{
    internal static byte[] ComputeCrossDomainFingerprint(string payloadJson)
    {
        ArgumentNullException.ThrowIfNull(payloadJson);
        if (DetachedJson.TryParseElement(payloadJson, out var element))
        {
            return Convert.FromHexString(CanonicalJsonDigest.ComputeHex(element));
        }

        byte[] fallback = new byte[SHA256.HashSizeInBytes];
        Utf8Sha256.WriteDigest(payloadJson, fallback);
        return fallback;
    }

    /// <summary>
    /// Atomically records a source domain invocation wait and durable outbox row (Item 2).
    /// Idempotent on <c>(source_run_id, source_visit_id)</c> when fingerprint and contract_digest match;
    /// throws <see cref="InvalidOperationException"/> on conflict.
    /// </summary>
    internal static async Task<CrossDomainInvocationEnvelope> BeginCrossDomainInvocationAsync(
        NpgsqlTransaction tx,
        string sourceDomain,
        string targetDomain,
        Guid sourceRunId,
        Guid sourceVisitId,
        long sourceEpoch,
        string contractDigest,
        string requestPayloadJson,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        byte[] fingerprint = ComputeCrossDomainFingerprint(requestPayloadJson);
        Guid invocationId = Guid.CreateVersion7();
        int inserted = await TryInsertCrossDomainOutboxAsync(
            conn,
            tx,
            invocationId,
            sourceDomain,
            targetDomain,
            sourceRunId,
            sourceVisitId,
            sourceEpoch,
            contractDigest,
            fingerprint,
            requestPayloadJson,
            ct);
        if (inserted == 1)
        {
            return new CrossDomainInvocationEnvelope(
                invocationId,
                sourceDomain,
                targetDomain,
                sourceRunId,
                sourceVisitId,
                sourceEpoch,
                contractDigest,
                fingerprint,
                requestPayloadJson);
        }

        await using var check = new NpgsqlCommand(
            """
            SELECT invocation_id, source_domain, target_domain, contract_digest, request_fingerprint, request_payload::text, source_epoch
            FROM bifrost_server.domain_invocation_outbox
            WHERE source_run_id = $1 AND source_visit_id = $2
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(check.Parameters).Uuid(sourceRunId).Uuid(sourceVisitId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            throw new InvalidOperationException("Cross-domain outbox row disappeared after conflict.");
        }

        var row = PgRowReader.Over(reader);
        Guid existingId = row.Guid(0);
        string existingSourceDomain = row.String(1);
        string existingTargetDomain = row.String(2);
        string existingDigest = row.String(3);
        byte[] existingFp = row.Bytes(4);
        string existingPayload = row.String(5);
        long existingEpoch = row.Int64(6);
        if (!string.Equals(existingSourceDomain, sourceDomain, StringComparison.Ordinal) ||
            !string.Equals(existingTargetDomain, targetDomain, StringComparison.Ordinal) ||
            !string.Equals(existingDigest, contractDigest, StringComparison.Ordinal) ||
            !CryptographicOperations.FixedTimeEquals(existingFp, fingerprint))
        {
            throw new InvalidOperationException("Conflicting cross-domain invocation for the same source visit.");
        }

        return new CrossDomainInvocationEnvelope(
            existingId,
            existingSourceDomain,
            existingTargetDomain,
            sourceRunId,
            sourceVisitId,
            existingEpoch,
            existingDigest,
            existingFp,
            existingPayload);
    }

    private static async Task<int> TryInsertCrossDomainOutboxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid invocationId,
        string sourceDomain,
        string targetDomain,
        Guid sourceRunId,
        Guid sourceVisitId,
        long sourceEpoch,
        string contractDigest,
        byte[] fingerprint,
        string requestPayloadJson,
        CancellationToken ct)
    {
        await using var ins = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.domain_invocation_outbox
                (invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                 source_epoch, contract_digest, request_fingerprint, request_payload, state)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 0)
            ON CONFLICT (source_run_id, source_visit_id) DO NOTHING
            """,
            conn,
            tx);
        PgParamBuilder.For(ins.Parameters)
            .Uuid(invocationId)
            .Text(sourceDomain)
            .Text(targetDomain)
            .Uuid(sourceRunId)
            .Uuid(sourceVisitId)
            .BigInt(sourceEpoch)
            .Text(contractDigest)
            .Bytea(fingerprint)
            .Text(requestPayloadJson);
        return await ins.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Marks a source visit superseded (for example, replaced after retry/restart) so delayed replies
    /// from the old visit can never advance a replacement visit.
    /// </summary>
    internal static async Task SupersedeCrossDomainInvocationAsync(
        NpgsqlTransaction tx,
        Guid sourceRunId,
        Guid sourceVisitId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.domain_invocation_outbox
            SET state = 2
            WHERE source_run_id = $1 AND source_visit_id = $2 AND state = 0
            """,
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(sourceRunId).Uuid(sourceVisitId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Target domain atomic inbox deduplication: starts at most one target run per <c>invocation_id</c>,
    /// rejects conflicting fingerprints or contract digests, and replays the stored result on retry.
    /// </summary>
    internal static async Task<CrossDomainAcceptResult> AcceptCrossDomainInvocationAsync(
        NpgsqlTransaction tx,
        CrossDomainInvocationEnvelope envelope,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        byte[] computedFp = ComputeCrossDomainFingerprint(envelope.RequestPayloadJson);
        if (!CryptographicOperations.FixedTimeEquals(computedFp, envelope.RequestFingerprint))
        {
            return new CrossDomainAcceptResult(CrossDomainAcceptStatus.Conflict, Guid.Empty, false, null, null);
        }

        Guid targetRunId = Guid.CreateVersion7();
        int inserted = await TryInsertCrossDomainInboxAsync(conn, tx, envelope, targetRunId, ct);
        if (inserted == 1)
        {
            return new CrossDomainAcceptResult(CrossDomainAcceptStatus.Started, targetRunId, false, null, null);
        }

        await using var check = new NpgsqlCommand(
            """
            SELECT target_run_id, source_domain, target_domain, source_run_id, source_visit_id,
                   contract_digest, request_fingerprint, state, reply_payload::text, reply_fingerprint
            FROM bifrost_server.domain_invocation_inbox
            WHERE invocation_id = $1
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(check.Parameters).Uuid(envelope.InvocationId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            throw new InvalidOperationException("Cross-domain inbox row disappeared after conflict.");
        }

        var row = PgRowReader.Over(reader);
        Guid existingTargetRunId = row.Guid(0);
        string existingSourceDomain = row.String(1);
        string existingTargetDomain = row.String(2);
        Guid existingSourceRunId = row.Guid(3);
        Guid existingSourceVisitId = row.Guid(4);
        string existingDigest = row.String(5);
        byte[] existingFp = row.Bytes(6);
        short state = row.Int16(7);
        string? replyJson = row.StringOrNull(8);
        byte[]? replyFp = row.BytesOrNull(9);

        if (!string.Equals(existingSourceDomain, envelope.SourceDomain, StringComparison.Ordinal) ||
            !string.Equals(existingTargetDomain, envelope.TargetDomain, StringComparison.Ordinal) ||
            existingSourceRunId != envelope.SourceRunId ||
            existingSourceVisitId != envelope.SourceVisitId ||
            !string.Equals(existingDigest, envelope.ContractDigest, StringComparison.Ordinal) ||
            !CryptographicOperations.FixedTimeEquals(existingFp, envelope.RequestFingerprint))
        {
            return new CrossDomainAcceptResult(CrossDomainAcceptStatus.Conflict, existingTargetRunId, state == 1, null, null);
        }

        return new CrossDomainAcceptResult(CrossDomainAcceptStatus.IdempotentReplay, existingTargetRunId, state == 1, replyJson, replyFp);
    }

    private static async Task<int> TryInsertCrossDomainInboxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CrossDomainInvocationEnvelope envelope,
        Guid targetRunId,
        CancellationToken ct)
    {
        await using var ins = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.domain_invocation_inbox
                (invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                 contract_digest, request_fingerprint, target_run_id, state)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
            ON CONFLICT (invocation_id) DO NOTHING
            """,
            conn,
            tx);
        PgParamBuilder.For(ins.Parameters)
            .Uuid(envelope.InvocationId)
            .Text(envelope.SourceDomain)
            .Text(envelope.TargetDomain)
            .Uuid(envelope.SourceRunId)
            .Uuid(envelope.SourceVisitId)
            .Text(envelope.ContractDigest)
            .Bytea(envelope.RequestFingerprint)
            .Uuid(targetRunId);
        return await ins.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Records the single terminal reply for a target inbox invocation; replays identically if retried,
    /// and rejects conflicting reply content.
    /// </summary>
    internal static async Task<CrossDomainReplyEnvelope> CompleteCrossDomainInvocationAsync(
        NpgsqlTransaction tx,
        Guid invocationId,
        string replyPayloadJson,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        byte[] replyFp = ComputeCrossDomainFingerprint(replyPayloadJson);
        var (sourceDomain, targetDomain, sourceRunId, sourceVisitId, contractDigest, state, existingFp, existingPayload) =
            await ReadCrossDomainInboxForCompletionAsync(conn, tx, invocationId, ct);

        if (state == 1)
        {
            if (existingFp is null || existingPayload is null || !CryptographicOperations.FixedTimeEquals(existingFp, replyFp))
            {
                throw new InvalidOperationException("Conflicting completion reply for already-completed cross-domain invocation.");
            }

            return new CrossDomainReplyEnvelope(
                invocationId,
                sourceDomain,
                targetDomain,
                sourceRunId,
                sourceVisitId,
                contractDigest,
                existingFp,
                existingPayload);
        }

        await using var upd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.domain_invocation_inbox
            SET state = 1,
                reply_fingerprint = $2,
                reply_payload = $3::jsonb
            WHERE invocation_id = $1
            """,
            conn,
            tx);
        PgParamBuilder.For(upd.Parameters).Uuid(invocationId).Bytea(replyFp).Text(replyPayloadJson);
        await upd.ExecuteNonQueryAsync(ct);

        return new CrossDomainReplyEnvelope(
            invocationId,
            sourceDomain,
            targetDomain,
            sourceRunId,
            sourceVisitId,
            contractDigest,
            replyFp,
            replyPayloadJson);
    }

    private static async Task<(
        string SourceDomain,
        string TargetDomain,
        Guid SourceRunId,
        Guid SourceVisitId,
        string ContractDigest,
        short State,
        byte[]? ExistingFp,
        string? ExistingPayload)> ReadCrossDomainInboxForCompletionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid invocationId,
        CancellationToken ct)
    {
        await using var check = new NpgsqlCommand(
            """
            SELECT source_domain, target_domain, source_run_id, source_visit_id, contract_digest, state, reply_fingerprint, reply_payload::text
            FROM bifrost_server.domain_invocation_inbox
            WHERE invocation_id = $1
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(check.Parameters).Uuid(invocationId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            throw new InvalidOperationException($"Unknown cross-domain invocation '{invocationId}'.");
        }

        var row = PgRowReader.Over(reader);
        return (
            row.String(0),
            row.String(1),
            row.Guid(2),
            row.Guid(3),
            row.String(4),
            row.Int16(5),
            row.BytesOrNull(6),
            row.StringOrNull(7));
    }

    /// <summary>
    /// Applies a cross-domain reply at most once to the matching source visit, rejecting conflicting
    /// reply content, mismatched contract digests, or replies targeting superseded visits.
    /// </summary>
    internal static async Task<CrossDomainReplyStatus> ApplyCrossDomainReplyAsync(
        NpgsqlTransaction tx,
        CrossDomainReplyEnvelope reply,
        CancellationToken ct = default)
    {
        NpgsqlConnection conn = RequireOpenConnection(tx);
        byte[] computedReplyFp = ComputeCrossDomainFingerprint(reply.ReplyPayloadJson);
        if (!CryptographicOperations.FixedTimeEquals(computedReplyFp, reply.ReplyFingerprint))
        {
            return CrossDomainReplyStatus.Conflict;
        }

        var outboxRow = await ReadCrossDomainOutboxForReplyAsync(conn, tx, reply.InvocationId, ct);
        if (outboxRow is not { } row)
        {
            return CrossDomainReplyStatus.SupersededOrUnknown;
        }

        if (row.SourceRunId != reply.SourceRunId ||
            row.SourceVisitId != reply.SourceVisitId ||
            !string.Equals(row.ContractDigest, reply.ContractDigest, StringComparison.Ordinal))
        {
            return CrossDomainReplyStatus.Conflict;
        }

        if (row.State == 2)
        {
            return CrossDomainReplyStatus.SupersededOrUnknown;
        }

        if (row.State == 1)
        {
            return row.ExistingReplyFp is not null && CryptographicOperations.FixedTimeEquals(row.ExistingReplyFp, reply.ReplyFingerprint)
                ? CrossDomainReplyStatus.IdempotentReplay
                : CrossDomainReplyStatus.Conflict;
        }

        await using var upd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.domain_invocation_outbox
            SET state = 1,
                reply_fingerprint = $2,
                reply_payload = $3::jsonb,
                reply_applied_at = clock_timestamp()
            WHERE invocation_id = $1 AND state = 0
            """,
            conn,
            tx);
        PgParamBuilder.For(upd.Parameters).Uuid(reply.InvocationId).Bytea(reply.ReplyFingerprint).Text(reply.ReplyPayloadJson);
        await upd.ExecuteNonQueryAsync(ct);
        return CrossDomainReplyStatus.Applied;
    }

    private static async Task<(short State, string ContractDigest, Guid SourceRunId, Guid SourceVisitId, byte[]? ExistingReplyFp)?> ReadCrossDomainOutboxForReplyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid invocationId,
        CancellationToken ct)
    {
        await using var check = new NpgsqlCommand(
            """
            SELECT state, contract_digest, source_run_id, source_visit_id, reply_fingerprint
            FROM bifrost_server.domain_invocation_outbox
            WHERE invocation_id = $1
            FOR UPDATE
            """,
            conn,
            tx);
        PgParamBuilder.For(check.Parameters).Uuid(invocationId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return (row.Int16(0), row.String(1), row.Guid(2), row.Guid(3), row.BytesOrNull(4));
    }

    internal static async Task MarkCrossDomainReplyDeliveredAsync(
        NpgsqlTransaction tx,
        Guid invocationId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_server.domain_invocation_inbox SET reply_delivered_at = COALESCE(reply_delivered_at, clock_timestamp()) WHERE invocation_id = $1",
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(invocationId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<(int OutboxCount, int AppliedCount)> ReadCrossDomainSourceCountsAsync(
        NpgsqlTransaction tx,
        Guid sourceRunId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::integer, count(*) FILTER (WHERE state = 1)::integer FROM bifrost_server.domain_invocation_outbox WHERE source_run_id = $1",
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(sourceRunId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        var row = PgRowReader.Over(r);
        return (row.Int32(0), row.Int32(1));
    }

    internal static async Task<int> ReadCrossDomainTargetCountAsync(
        NpgsqlTransaction tx,
        Guid invocationId,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::integer FROM bifrost_server.domain_invocation_inbox WHERE invocation_id = $1",
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Uuid(invocationId);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    internal static async Task<IReadOnlyList<CrossDomainInvocationEnvelope>> ReadPendingCrossDomainOutboxAsync(
        NpgsqlTransaction tx,
        int limit,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                   source_epoch, contract_digest, request_fingerprint, request_payload::text
            FROM bifrost_server.domain_invocation_outbox
            WHERE state = 0
            ORDER BY created_at ASC
            LIMIT $1
            """,
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Int(Math.Max(1, limit));

        var items = new List<CrossDomainInvocationEnvelope>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var row = PgRowReader.Over(reader);
            items.Add(new CrossDomainInvocationEnvelope(
                row.Guid(0),
                row.String(1),
                row.String(2),
                row.Guid(3),
                row.Guid(4),
                row.Int64(5),
                row.String(6),
                row.Bytes(7),
                row.String(8)));
        }

        return items;
    }

    internal static async Task<IReadOnlyList<CrossDomainReplyEnvelope>> ReadUndeliveredCrossDomainRepliesAsync(
        NpgsqlTransaction tx,
        int limit,
        CancellationToken ct = default)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                   contract_digest, reply_fingerprint, reply_payload::text
            FROM bifrost_server.domain_invocation_inbox
            WHERE state = 1 AND reply_delivered_at IS NULL
            ORDER BY received_at ASC
            LIMIT $1
            """,
            RequireOpenConnection(tx),
            tx);
        PgParamBuilder.For(cmd.Parameters).Int(Math.Max(1, limit));

        var items = new List<CrossDomainReplyEnvelope>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var row = PgRowReader.Over(reader);
            items.Add(new CrossDomainReplyEnvelope(
                row.Guid(0),
                row.String(1),
                row.String(2),
                row.Guid(3),
                row.Guid(4),
                row.String(5),
                row.Bytes(6),
                row.String(7)));
        }

        return items;
    }
}
