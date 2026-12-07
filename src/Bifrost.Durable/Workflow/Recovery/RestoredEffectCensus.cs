using System.Buffers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Identifies an external destination at the same granularity as the effect journal.</summary>
public static class RecoveryEffectDestination
{
    private const int MaxPooledKeyBufferCapacity = 8 * 1024;

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? keyBuffer;

    [ThreadStatic]
    private static Utf8JsonWriter? keyWriter;

    /// <summary>Computes the opaque identity used in independent destination evidence.</summary>
    public static string Key(string destination, string account, string adapterVersion)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentException.ThrowIfNullOrWhiteSpace(account);
        ArgumentException.ThrowIfNullOrWhiteSpace(adapterVersion);

        if (destination.Length <= 512
            && account.Length <= 512
            && adapterVersion.Length <= 512
            && destination.Length + account.Length + adapterVersion.Length + 10 <= 512
            && IsUnescapedJsonAscii(destination)
            && IsUnescapedJsonAscii(account)
            && IsUnescapedJsonAscii(adapterVersion))
        {
            Span<byte> ascii = stackalloc byte[512];
            int pos = 0;
            ascii[pos++] = (byte)'[';
            ascii[pos++] = (byte)'"';
            pos += Encoding.ASCII.GetBytes(destination.AsSpan(), ascii[pos..]);
            ascii[pos++] = (byte)'"';
            ascii[pos++] = (byte)',';
            ascii[pos++] = (byte)'"';
            pos += Encoding.ASCII.GetBytes(account.AsSpan(), ascii[pos..]);
            ascii[pos++] = (byte)'"';
            ascii[pos++] = (byte)',';
            ascii[pos++] = (byte)'"';
            pos += Encoding.ASCII.GetBytes(adapterVersion.AsSpan(), ascii[pos..]);
            ascii[pos++] = (byte)'"';
            ascii[pos++] = (byte)']';

            Span<byte> fastHash = stackalloc byte[32];
            SHA256.HashData(ascii[..pos], fastHash);
            return Convert.ToHexStringLower(fastHash);
        }

        var buffer = keyBuffer;
        if (buffer is null)
        {
            buffer = new ArrayBufferWriter<byte>(256);
        }
        else
        {
            keyBuffer = null;
            buffer.Clear();
        }

        var writer = keyWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { SkipValidation = true });
        }
        else
        {
            keyWriter = null;
            writer.Reset(buffer);
        }

        try
        {
            writer.WriteStartArray();
            writer.WriteStringValue(destination);
            writer.WriteStringValue(account);
            writer.WriteStringValue(adapterVersion);
            writer.WriteEndArray();
            writer.Flush();

            Span<byte> hash = stackalloc byte[32];
            SHA256.HashData(buffer.WrittenSpan, hash);
            return Convert.ToHexStringLower(hash);
        }
        finally
        {
            writer.Reset(Stream.Null);
            keyWriter = writer;
            if (buffer.Capacity <= MaxPooledKeyBufferCapacity)
            {
                buffer.Clear();
                keyBuffer = buffer;
            }
        }
    }

    private static bool IsUnescapedJsonAscii(string value)
    {
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (c is < ' ' or >= '\u007f' or '"' or '\\' or '<' or '>' or '&' or '+' or '\'' or '`')
            {
                return false;
            }
        }

        return true;
    }
}

internal static class RestoredEffectCensus
{
    internal static async Task<(RecoveryScopeEvidence Evidence, IReadOnlyList<string> Reasons)> CompareAsync(
        NpgsqlTransaction control, NpgsqlTransaction snapshot, RecoveryScopeEvidence independent, CancellationToken cancellationToken)
    {
        var witnessed = await ReadWitnessedSendsAsync(control, independent, cancellationToken).ConfigureAwait(false);
        await using (var exists = new NpgsqlCommand(
            "SELECT to_regclass('strategos_effects.review_case') IS NOT NULL", snapshot.Connection, snapshot))
        {
            if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                var missingJournal = independent.RequiredDestinations.Count != 0 || independent.Effects.Count != 0
                    || witnessed.Count != 0;
                return (independent, missingJournal
                    ? ["The restored workload has no authoritative journal for the reported effect scope."]
                    : []);
            }
        }

        var effects = new Dictionary<Guid, RestoredEffect>();
        await using (var command = new NpgsqlCommand("""
            SELECT case_id, invocation_id, destination, account, adapter_version, payload_digest,
                   first_send_at, replay_until, observation, evidence, proof_revision, last_send_revision, work_id, kind
              FROM strategos_effects.review_case
             WHERE tenant = $1 AND scope = $2 AND kind IN (1, 2, 3)
             ORDER BY case_id
            """, snapshot.Connection, snapshot))
        {
            command.Parameters.AddWithValue(independent.Scope.Tenant);
            command.Parameters.AddWithValue(independent.Scope.Scope);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var id = reader.GetGuid(0);
                var destination = RecoveryEffectDestination.Key(reader.GetString(2), reader.GetString(3), reader.GetString(4));
                RecoveryEvidenceDisposition disposition = await reader.IsDBNullAsync(8, cancellationToken).ConfigureAwait(false) ? RecoveryEvidenceDisposition.Uncertain : reader.GetInt16(8) switch
                {
                    2 when !await reader.IsDBNullAsync(10, cancellationToken).ConfigureAwait(false) && reader.GetInt64(10) == reader.GetInt64(11) => RecoveryEvidenceDisposition.Excluded,
                    3 => RecoveryEvidenceDisposition.Applied,
                    _ => RecoveryEvidenceDisposition.Uncertain,
                };
                effects.Add(id, new RestoredEffect(reader.GetGuid(1), destination, reader.GetString(5),
                    await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken).ConfigureAwait(false),
                    await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken).ConfigureAwait(false), disposition,
                    await reader.IsDBNullAsync(9, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(9),
                    reader.GetInt64(11), reader.GetGuid(12), reader.GetInt16(13) is 1 or 3));
            }
        }

        var reasons = new List<string>();
        var missingSends = new HashSet<Guid>();
        foreach (var (id, sent) in witnessed)
        {
            if (!effects.TryGetValue(id, out var restored) || !restored.Includes(sent))
            {
                missingSends.Add(id);
                reasons.Add($"Independently authorized external effect {id:N} is missing or stale in the restored journal.");
            }
        }

        var checkedProofs = new List<RecoveryEffectEvidence>(independent.Effects.Count + effects.Count);
        foreach (var proof in independent.Effects)
        {
            var matched = effects.Remove(proof.EffectId, out var row) && !missingSends.Contains(proof.EffectId)
                && row.Matches(proof);
            checkedProofs.Add(proof with { MatchedInRestoredState = matched });
        }

        foreach (var (id, effect) in effects)
        {
            checkedProofs.Add(new RecoveryEffectEvidence(id, effect.Operation, effect.Destination, effect.Digest,
                effect.FirstSend, effect.Horizon, "missing-independent-proof", RecoveryEvidenceDisposition.Uncertain,
                null, false));
        }

        return (independent with { Effects = checkedProofs }, reasons);
    }

    private static async Task<Dictionary<Guid, WitnessedSend>> ReadWitnessedSendsAsync(NpgsqlTransaction control,
        RecoveryScopeEvidence evidence, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT DISTINCT ON (effect_id) effect_id, operation_id, destination, payload_digest,
                   first_send_at, replay_until, send_revision, work_id
              FROM strategos_recovery_control.effect_send
             WHERE installation = $1 AND epoch < $2 AND tenant = $3 AND scope = $4
               AND (recorded_at >= $5 OR replay_until >= $5)
             ORDER BY effect_id, send_revision DESC
            """, control.Connection, control);
        command.Parameters.AddWithValue(evidence.Epoch.Installation);
        command.Parameters.AddWithValue(evidence.Epoch.Value);
        command.Parameters.AddWithValue(evidence.Scope.Tenant);
        command.Parameters.AddWithValue(evidence.Scope.Scope);
        command.Parameters.AddWithValue(evidence.RestorePoint.ToUniversalTime());

        var sends = new Dictionary<Guid, WitnessedSend>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            sends.Add(reader.GetGuid(0), new WitnessedSend(reader.GetGuid(1), reader.GetString(2), reader.GetString(3),
                await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken).ConfigureAwait(false),
                await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken).ConfigureAwait(false), reader.GetInt64(6),
                reader.GetGuid(7)));
        }

        return sends;
    }

    private sealed record WitnessedSend(Guid Operation, string Destination, string Digest, DateTimeOffset FirstSend,
        DateTimeOffset Horizon, long Revision, Guid WorkId);

    private sealed record RestoredEffect(Guid Operation, string Destination, string Digest, DateTimeOffset FirstSend,
        DateTimeOffset Horizon, RecoveryEvidenceDisposition Disposition, string? ProofId, long Revision, Guid WorkId, bool External)
    {
        internal bool Includes(WitnessedSend sent) => this.External && this.Operation == sent.Operation
            && this.Destination == sent.Destination && this.Digest == sent.Digest && this.FirstSend == sent.FirstSend
            && this.Horizon == sent.Horizon && this.WorkId == sent.WorkId && this.Revision >= sent.Revision;

        internal bool Matches(RecoveryEffectEvidence proof) => this.Operation == proof.OperationId
            && this.Destination == proof.Destination && this.Digest == proof.PayloadDigest && this.FirstSend == proof.FirstSendAt
            && this.Horizon == proof.OriginalHorizon && this.Disposition == proof.Disposition && this.ProofId == proof.ProofId;
    }
}
