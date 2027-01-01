using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Identifies an external destination at the same granularity as the effect journal.</summary>
public static class RecoveryEffectDestination
{
    private static readonly JsonWriterOptions IdentityWriterOptions = new()
    {
        Indented = false,
        SkipValidation = false,
        Encoder = JavaScriptEncoder.Default,
    };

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

            return Utf8Sha256.HexLower(ascii[..pos]);
        }

        using var json = PooledJsonWriterScope.Rent(IdentityWriterOptions);
        json.Writer.WriteStartArray();
        json.Writer.WriteStringValue(destination);
        json.Writer.WriteStringValue(account);
        json.Writer.WriteStringValue(adapterVersion);
        json.Writer.WriteEndArray();
        json.Writer.Flush();
        return Utf8Sha256.HexLower(json.WrittenSpan);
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
        var witnessed = await ReadWitnessedSendsAsync(control, independent, cancellationToken);
        await using (var exists = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_effects.review_case') IS NOT NULL", snapshot.Connection, snapshot))
        {
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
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
              FROM bifrost_effects.review_case
             WHERE tenant = $1 AND scope = $2 AND kind IN (1, 2, 3)
             ORDER BY case_id
            """, snapshot.Connection, snapshot))
        {
            PgParamBuilder.For(command.Parameters)
                .Text(independent.Scope.Tenant)
                .Text(independent.Scope.Scope);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var pg = PgRowReader.Over(reader);
                var id = pg.Guid(0);
                var destination = RecoveryEffectDestination.Key(pg.String(2), pg.String(3), pg.String(4));
                long lastSendRevision = pg.Int64(11);
                RecoveryEvidenceDisposition disposition = pg.Int16OrNull(8) switch
                {
                    2 when pg.Int64OrNull(10) == lastSendRevision => RecoveryEvidenceDisposition.Excluded,
                    3 => RecoveryEvidenceDisposition.Applied,
                    _ => RecoveryEvidenceDisposition.Uncertain,
                };
                effects.Add(id, new RestoredEffect(
                    pg.Guid(1),
                    destination,
                    pg.String(5),
                    pg.DateTimeOffset(6),
                    pg.DateTimeOffset(7),
                    disposition,
                    pg.StringOrNull(9),
                    lastSendRevision,
                    pg.Guid(12),
                    pg.Int16(13) is 1 or 3));
            }
        }

        var reasons = new List<string>();
        var missingSends = new HashSet<Guid>();
        foreach (var (id, sent) in witnessed)
        {
            if (effects.TryGetValue(id, out var restored) && restored.Includes(sent))
            {
                continue;
            }

            missingSends.Add(id);
            reasons.Add($"Independently authorized external effect {id:N} is missing or stale in the restored journal.");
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
              FROM bifrost_recovery_control.effect_send
             WHERE installation = $1 AND epoch < $2 AND tenant = $3 AND scope = $4
               AND (recorded_at >= $5 OR replay_until >= $5)
             ORDER BY effect_id, send_revision DESC
            """, control.Connection, control);
        PgParamBuilder.For(command.Parameters)
            .Text(evidence.Epoch.Installation)
            .BigInt(evidence.Epoch.Value)
            .Text(evidence.Scope.Tenant)
            .Text(evidence.Scope.Scope)
            .TimestampTz(evidence.RestorePoint.ToUniversalTime());

        var sends = new Dictionary<Guid, WitnessedSend>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var pg = PgRowReader.Over(reader);
            sends.Add(pg.Guid(0), new WitnessedSend(
                pg.Guid(1),
                pg.String(2),
                pg.String(3),
                pg.DateTimeOffset(4),
                pg.DateTimeOffset(5),
                pg.Int64(6),
                pg.Guid(7)));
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
