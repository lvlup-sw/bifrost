using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

internal static class RestoredIngressCensus
{
    internal static async Task<(RecoveryScopeEvidence Evidence, IReadOnlyList<string> Reasons)> CompareAsync(
        NpgsqlTransaction control, NpgsqlTransaction restored, RecoveryScopeEvidence independent, CancellationToken cancellationToken)
    {
        var permits = await ReadPermitsAsync(control, independent, cancellationToken).ConfigureAwait(false);
        if (permits.Count == 0)
        {
            return (independent, []);
        }

        var local = await ReadReceiptsAsync(restored, independent, permits, cancellationToken).ConfigureAwait(false);
        var supplied = independent.Mutations.Where(value => value.PermitId.HasValue)
            .ToLookup(value => value.PermitId!.Value);
        var observed = new Dictionary<Guid, RecoveryMutationEvidence>();
        var reasons = new HashSet<string>(StringComparer.Ordinal);
        foreach (var permit in permits)
        {
            if (permit.Unscoped)
            {
                reasons.Add("The rewind interval includes protected ingress with no recorded recovery scope.");
                continue;
            }

            var reported = supplied[permit.Id].ToArray();
            if (reported.Length > 1 || (reported.Length == 1 &&
                (reported[0].OperationId != permit.Operation || reported[0].Mutation != RecoveryMutation.Ingress)))
            {
                reasons.Add("An independent ingress permit has an ambiguous operation or mutation proof.");
                continue;
            }

            var proof = reported.SingleOrDefault();
            if (local.TryGetValue(permit.Id, out var receipt))
            {
                if (!receipt.ScopeMatches || (receipt.Epoch, receipt.Operation) != (permit.Epoch, permit.Operation))
                {
                    reasons.Add("The restored ingress receipt differs from its independent permit.");
                }
                else if (proof?.Disposition == RecoveryEvidenceDisposition.Excluded)
                {
                    reasons.Add("The restored ingress receipt conflicts with an independent exclusion.");
                }
                else
                {
                    observed.Add(permit.Id, new(permit.Operation, $"strategos-ingress:{permit.Id:N}", RecoveryEvidenceDisposition.Applied,
                        true, permit.Id, RecoveryMutation.Ingress));
                }
            }
            else if (permit.Committed)
            {
                reasons.Add("An acknowledged ingress permit has no exact receipt in the restored workload.");
            }
            else if (proof is not { Disposition: RecoveryEvidenceDisposition.Excluded, MatchedInRestoredState: true })
            {
                reasons.Add("An uncertain ingress permit has no restored receipt or independent exclusion.");
            }
        }

        var mutations = independent.Mutations.Where(value => value.PermitId is not { } id || !observed.ContainsKey(id))
            .Concat(observed.Values).ToArray();
        return (independent with { Mutations = mutations }, reasons.ToArray());
    }

    private static async Task<List<IngressPermit>> ReadPermitsAsync(
        NpgsqlTransaction control, RecoveryScopeEvidence evidence, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT id, operation_id, epoch, disposition = 1, tenant IS NULL
            FROM strategos_recovery_control.permit
            WHERE installation = $1 AND epoch < $2 AND mutation = 0 AND disposition IN (0,1,3)
              AND (tenant IS NULL OR (tenant = $3 AND scope = $4))
              AND (disposition IN (0,3) OR started_at >= $5 OR resolved_at >= $5)
            ORDER BY started_at, id
            """, control.Connection, control);
        command.Parameters.AddWithValue(evidence.Epoch.Installation);
        command.Parameters.AddWithValue(evidence.Epoch.Value);
        command.Parameters.AddWithValue(evidence.Scope.Tenant);
        command.Parameters.AddWithValue(evidence.Scope.Scope);
        command.Parameters.AddWithValue(evidence.RestorePoint.ToUniversalTime());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var permits = new List<IngressPermit>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            permits.Add(new(reader.GetGuid(0), reader.GetGuid(1), reader.GetInt64(2), reader.GetBoolean(3), reader.GetBoolean(4)));
        }

        return permits;
    }

    private static async Task<Dictionary<Guid, RestoredReceipt>> ReadReceiptsAsync(NpgsqlTransaction restored,
        RecoveryScopeEvidence evidence, IReadOnlyCollection<IngressPermit> permits, CancellationToken cancellationToken)
    {
        var receipts = new Dictionary<Guid, RestoredReceipt>();
        await using (var table = new NpgsqlCommand("SELECT to_regclass('strategos_allocation.ingress_receipt') IS NOT NULL",
                         restored.Connection, restored))
        {
            if (await table.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return receipts;
            }
        }

        await using var command = new NpgsqlCommand("""
            SELECT permit_id, epoch, operation_id, (installation = $2 AND tenant = $3 AND scope = $4) IS TRUE
            FROM strategos_allocation.ingress_receipt
            WHERE permit_id = ANY($1)
            """, restored.Connection, restored);
        command.Parameters.AddWithValue(permits.Select(value => value.Id).ToArray());
        command.Parameters.AddWithValue(evidence.Epoch.Installation);
        command.Parameters.AddWithValue(evidence.Scope.Tenant);
        command.Parameters.AddWithValue(evidence.Scope.Scope);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            receipts.Add(reader.GetGuid(0), new(reader.GetInt64(1), reader.GetGuid(2), reader.GetBoolean(3)));
        }

        return receipts;
    }

    private sealed record IngressPermit(Guid Id, Guid Operation, long Epoch, bool Committed, bool Unscoped);

    private sealed record RestoredReceipt(long Epoch, Guid Operation, bool ScopeMatches);
}
