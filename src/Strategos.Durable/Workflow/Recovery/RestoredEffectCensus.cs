using System.Security.Cryptography;
using System.Text.Json;

using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Identifies an external destination at the same granularity as the effect journal.</summary>
public static class RecoveryEffectDestination
{
    /// <summary>Computes the opaque identity used in independent destination evidence.</summary>
    public static string Key(string destination, string account, string adapterVersion)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentException.ThrowIfNullOrWhiteSpace(account);
        ArgumentException.ThrowIfNullOrWhiteSpace(adapterVersion);
        return Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(
            new[] { destination, account, adapterVersion })));
    }
}

internal static class RestoredEffectCensus
{
    internal static async Task<RecoveryScopeEvidence?> CompareAsync(
        NpgsqlTransaction snapshot, RecoveryScopeEvidence independent, CancellationToken cancellationToken)
    {
        await using (var exists = new NpgsqlCommand(
            "SELECT to_regclass('strategos_effects.review_case') IS NOT NULL", snapshot.Connection, snapshot))
        {
            if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return null;
            }
        }

        var effects = new Dictionary<Guid, RestoredEffect>();
        await using (var command = new NpgsqlCommand("""
            SELECT case_id, invocation_id, destination, account, adapter_version, payload_digest,
                   first_send_at, replay_until, observation, evidence, proof_revision, last_send_revision
              FROM strategos_effects.review_case
             WHERE tenant = $1 AND scope = $2 AND kind IN (1, 2)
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
                    await reader.IsDBNullAsync(9, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(9)));
            }
        }

        var checkedProofs = new List<RecoveryEffectEvidence>(independent.Effects.Count + effects.Count);
        foreach (var proof in independent.Effects)
        {
            var matched = effects.Remove(proof.EffectId, out var row) && row.Matches(proof);
            checkedProofs.Add(proof with { MatchedInRestoredState = matched });
        }

        foreach (var (id, effect) in effects)
        {
            checkedProofs.Add(new RecoveryEffectEvidence(id, effect.Operation, effect.Destination, effect.Digest,
                effect.FirstSend, effect.Horizon, "missing-independent-proof", RecoveryEvidenceDisposition.Uncertain,
                null, false));
        }

        return independent with { Effects = checkedProofs };
    }

    private sealed record RestoredEffect(Guid Operation, string Destination, string Digest, DateTimeOffset FirstSend,
        DateTimeOffset Horizon, RecoveryEvidenceDisposition Disposition, string? ProofId)
    {
        internal bool Matches(RecoveryEffectEvidence proof) => this.Operation == proof.OperationId
            && this.Destination == proof.Destination && this.Digest == proof.PayloadDigest && this.FirstSend == proof.FirstSendAt
            && this.Horizon == proof.OriginalHorizon && this.Disposition == proof.Disposition && this.ProofId == proof.ProofId;
    }
}
