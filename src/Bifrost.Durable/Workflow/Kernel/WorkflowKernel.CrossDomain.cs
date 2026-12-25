// =============================================================================
// <copyright file="WorkflowKernel.CrossDomain.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using Npgsql;
using NpgsqlTypes;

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
        try
        {
            using var doc = System.Text.Json.JsonDocument.Parse(payloadJson);
            var buffer = new System.Buffers.ArrayBufferWriter<byte>();
            using (var writer = new System.Text.Json.Utf8JsonWriter(
                buffer,
                new System.Text.Json.JsonWriterOptions
                {
                    Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
                }))
            {
                WriteCanonicalJsonElement(writer, doc.RootElement);
            }

            return SHA256.HashData(buffer.WrittenSpan);
        }
        catch (System.Text.Json.JsonException)
        {
            return SHA256.HashData(Encoding.UTF8.GetBytes(payloadJson));
        }
    }

    private static void WriteCanonicalJsonElement(System.Text.Json.Utf8JsonWriter writer, System.Text.Json.JsonElement element)
    {
        switch (element.ValueKind)
        {
            case System.Text.Json.JsonValueKind.Object:
                writer.WriteStartObject();
                var props = new List<System.Text.Json.JsonProperty>();
                foreach (var prop in element.EnumerateObject())
                {
                    props.Add(prop);
                }

                props.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name));
                for (int i = 0; i < props.Count; i++)
                {
                    writer.WritePropertyName(props[i].Name);
                    WriteCanonicalJsonElement(writer, props[i].Value);
                }

                writer.WriteEndObject();
                break;

            case System.Text.Json.JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var item in element.EnumerateArray())
                {
                    WriteCanonicalJsonElement(writer, item);
                }

                writer.WriteEndArray();
                break;

            case System.Text.Json.JsonValueKind.String:
                writer.WriteStringValue(element.GetString());
                break;

            case System.Text.Json.JsonValueKind.Number:
                writer.WriteRawValue(element.GetRawText(), skipInputValidation: true);
                break;

            case System.Text.Json.JsonValueKind.True:
                writer.WriteBooleanValue(true);
                break;

            case System.Text.Json.JsonValueKind.False:
                writer.WriteBooleanValue(false);
                break;

            default:
                writer.WriteNullValue();
                break;
        }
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
        int inserted;
        await using (var ins = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.domain_invocation_outbox
                (invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                 source_epoch, contract_digest, request_fingerprint, request_payload, state)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 0)
            ON CONFLICT (source_run_id, source_visit_id) DO NOTHING
            """,
            conn,
            tx))
        {
            ins.Parameters.AddWithValue(invocationId);
            ins.Parameters.AddWithValue(sourceDomain);
            ins.Parameters.AddWithValue(targetDomain);
            ins.Parameters.AddWithValue(sourceRunId);
            ins.Parameters.AddWithValue(sourceVisitId);
            ins.Parameters.AddWithValue(sourceEpoch);
            ins.Parameters.AddWithValue(contractDigest);
            ins.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = fingerprint });
            ins.Parameters.AddWithValue(requestPayloadJson);
            inserted = await ins.ExecuteNonQueryAsync(ct);
        }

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
        check.Parameters.AddWithValue(sourceRunId);
        check.Parameters.AddWithValue(sourceVisitId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            throw new InvalidOperationException("Cross-domain outbox row disappeared after conflict.");
        }

        Guid existingId = reader.GetGuid(0);
        string existingSourceDomain = reader.GetString(1);
        string existingTargetDomain = reader.GetString(2);
        string existingDigest = reader.GetString(3);
        byte[] existingFp = await reader.GetFieldValueAsync<byte[]>(4, ct);
        string existingPayload = reader.GetString(5);
        long existingEpoch = reader.GetInt64(6);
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
        cmd.Parameters.AddWithValue(sourceRunId);
        cmd.Parameters.AddWithValue(sourceVisitId);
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
        int inserted;
        await using (var ins = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.domain_invocation_inbox
                (invocation_id, source_domain, target_domain, source_run_id, source_visit_id,
                 contract_digest, request_fingerprint, target_run_id, state)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
            ON CONFLICT (invocation_id) DO NOTHING
            """,
            conn,
            tx))
        {
            ins.Parameters.AddWithValue(envelope.InvocationId);
            ins.Parameters.AddWithValue(envelope.SourceDomain);
            ins.Parameters.AddWithValue(envelope.TargetDomain);
            ins.Parameters.AddWithValue(envelope.SourceRunId);
            ins.Parameters.AddWithValue(envelope.SourceVisitId);
            ins.Parameters.AddWithValue(envelope.ContractDigest);
            ins.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = envelope.RequestFingerprint });
            ins.Parameters.AddWithValue(targetRunId);
            inserted = await ins.ExecuteNonQueryAsync(ct);
        }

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
        check.Parameters.AddWithValue(envelope.InvocationId);
        await using var reader = await check.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            throw new InvalidOperationException("Cross-domain inbox row disappeared after conflict.");
        }

        Guid existingTargetRunId = reader.GetGuid(0);
        string existingSourceDomain = reader.GetString(1);
        string existingTargetDomain = reader.GetString(2);
        Guid existingSourceRunId = reader.GetGuid(3);
        Guid existingSourceVisitId = reader.GetGuid(4);
        string existingDigest = reader.GetString(5);
        byte[] existingFp = await reader.GetFieldValueAsync<byte[]>(6, ct);
        short state = reader.GetInt16(7);
        string? replyJson = await reader.IsDBNullAsync(8, ct) ? null : reader.GetString(8);
        byte[]? replyFp = await reader.IsDBNullAsync(9, ct) ? null : await reader.GetFieldValueAsync<byte[]>(9, ct);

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
        await using var check = new NpgsqlCommand(
            """
            SELECT source_domain, target_domain, source_run_id, source_visit_id, contract_digest, state, reply_fingerprint, reply_payload::text
            FROM bifrost_server.domain_invocation_inbox
            WHERE invocation_id = $1
            FOR UPDATE
            """,
            conn,
            tx);
        check.Parameters.AddWithValue(invocationId);

        string sourceDomain;
        string targetDomain;
        Guid sourceRunId;
        Guid sourceVisitId;
        string contractDigest;
        short state;
        byte[]? existingFp;
        string? existingPayload;

        await using (var reader = await check.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct))
            {
                throw new InvalidOperationException($"Unknown cross-domain invocation '{invocationId}'.");
            }

            sourceDomain = reader.GetString(0);
            targetDomain = reader.GetString(1);
            sourceRunId = reader.GetGuid(2);
            sourceVisitId = reader.GetGuid(3);
            contractDigest = reader.GetString(4);
            state = reader.GetInt16(5);
            existingFp = await reader.IsDBNullAsync(6, ct) ? null : await reader.GetFieldValueAsync<byte[]>(6, ct);
            existingPayload = await reader.IsDBNullAsync(7, ct) ? null : reader.GetString(7);
        }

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

        await using (var upd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.domain_invocation_inbox
            SET state = 1,
                reply_fingerprint = $2,
                reply_payload = $3::jsonb
            WHERE invocation_id = $1
            """,
            conn,
            tx))
        {
            upd.Parameters.AddWithValue(invocationId);
            upd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = replyFp });
            upd.Parameters.AddWithValue(replyPayloadJson);
            await upd.ExecuteNonQueryAsync(ct);
        }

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

        short state;
        string contractDigest;
        Guid sourceRunId;
        Guid sourceVisitId;
        byte[]? existingReplyFp;

        await using (var check = new NpgsqlCommand(
            """
            SELECT state, contract_digest, source_run_id, source_visit_id, reply_fingerprint
            FROM bifrost_server.domain_invocation_outbox
            WHERE invocation_id = $1
            FOR UPDATE
            """,
            conn,
            tx))
        {
            check.Parameters.AddWithValue(reply.InvocationId);
            await using var reader = await check.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return CrossDomainReplyStatus.SupersededOrUnknown;
            }

            state = reader.GetInt16(0);
            contractDigest = reader.GetString(1);
            sourceRunId = reader.GetGuid(2);
            sourceVisitId = reader.GetGuid(3);
            existingReplyFp = await reader.IsDBNullAsync(4, ct) ? null : await reader.GetFieldValueAsync<byte[]>(4, ct);
        }

        if (sourceRunId != reply.SourceRunId ||
            sourceVisitId != reply.SourceVisitId ||
            !string.Equals(contractDigest, reply.ContractDigest, StringComparison.Ordinal))
        {
            return CrossDomainReplyStatus.Conflict;
        }

        if (state == 2)
        {
            return CrossDomainReplyStatus.SupersededOrUnknown;
        }

        if (state == 1)
        {
            return existingReplyFp is not null && CryptographicOperations.FixedTimeEquals(existingReplyFp, reply.ReplyFingerprint)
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
        upd.Parameters.AddWithValue(reply.InvocationId);
        upd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = reply.ReplyFingerprint });
        upd.Parameters.AddWithValue(reply.ReplyPayloadJson);
        await upd.ExecuteNonQueryAsync(ct);
        return CrossDomainReplyStatus.Applied;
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
        cmd.Parameters.AddWithValue(invocationId);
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
        cmd.Parameters.AddWithValue(sourceRunId);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        return (r.GetInt32(0), r.GetInt32(1));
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
        cmd.Parameters.AddWithValue(invocationId);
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
        cmd.Parameters.AddWithValue(Math.Max(1, limit));

        var items = new List<CrossDomainInvocationEnvelope>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new CrossDomainInvocationEnvelope(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetGuid(3),
                reader.GetGuid(4),
                reader.GetInt64(5),
                reader.GetString(6),
                await reader.GetFieldValueAsync<byte[]>(7, ct),
                reader.GetString(8)));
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
        cmd.Parameters.AddWithValue(Math.Max(1, limit));

        var items = new List<CrossDomainReplyEnvelope>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new CrossDomainReplyEnvelope(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetGuid(3),
                reader.GetGuid(4),
                reader.GetString(5),
                await reader.GetFieldValueAsync<byte[]>(6, ct),
                reader.GetString(7)));
        }

        return items;
    }
}
