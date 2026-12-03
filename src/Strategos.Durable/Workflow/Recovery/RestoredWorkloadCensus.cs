using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

internal static class RestoredWorkloadCensus
{
    internal static async Task<(RecoveryScopeEvidence Evidence, IReadOnlyList<string> Reasons)> CompareAsync(
        NpgsqlTransaction control, NpgsqlTransaction restored, RecoveryScopeEvidence independent, CancellationToken cancellationToken)
    {
        var permits = await ReadPermitsAsync(control, independent, cancellationToken).ConfigureAwait(false);
        if (permits.Count == 0)
        {
            return (independent, []);
        }

        var local = new Dictionary<Guid, RestoredReceipt>();
        await ReadReceiptsAsync(restored, independent, permits, local, ingress: true, cancellationToken).ConfigureAwait(false);
        await ReadReceiptsAsync(restored, independent, permits, local, ingress: false, cancellationToken).ConfigureAwait(false);
        var supplied = independent.Mutations.Where(value => value.PermitId.HasValue)
            .ToLookup(value => value.PermitId!.Value);
        var observed = new Dictionary<Guid, RecoveryMutationEvidence>();
        var reasons = new HashSet<string>(StringComparer.Ordinal);
        foreach (var permit in permits)
        {
            bool ingress = permit.Mutation == RecoveryMutation.Ingress;
            string boundary = ingress ? "ingress" : "workload mutation";
            if (permit.Unscoped)
            {
                reasons.Add($"The rewind interval includes protected {boundary} with no recorded recovery scope.");
                continue;
            }

            var reported = supplied[permit.Id].ToArray();
            if (reported.Length > 1 || (reported.Length == 1 &&
                (reported[0].OperationId != permit.Operation || reported[0].Mutation != permit.Mutation)))
            {
                reasons.Add($"An independent {boundary} permit has an ambiguous operation or mutation proof.");
                continue;
            }

            var proof = reported.SingleOrDefault();
            if (!permit.ReceiptRequired)
            {
                if (proof is not { MatchedInRestoredState: true } ||
                    (permit.Committed && proof.Disposition != RecoveryEvidenceDisposition.Applied))
                {
                    reasons.Add("A protected workload mutation without a native receipt has no exact independent proof.");
                }

                continue;
            }

            if (local.TryGetValue(permit.Id, out var receipt))
            {
                if (!receipt.ScopeMatches || (receipt.Epoch, receipt.Operation, receipt.Mutation) != (permit.Epoch, permit.Operation, permit.Mutation))
                {
                    reasons.Add($"The restored {boundary} receipt differs from its independent permit.");
                }
                else if (proof?.Disposition == RecoveryEvidenceDisposition.Excluded)
                {
                    reasons.Add($"The restored {boundary} receipt conflicts with an independent exclusion.");
                }
                else
                {
                    string prefix = ingress ? "strategos-ingress" : "strategos-workload";
                    observed.Add(permit.Id, new(permit.Operation, $"{prefix}:{permit.Id:N}", RecoveryEvidenceDisposition.Applied,
                        true, permit.Id, permit.Mutation));
                }
            }
            else if (permit.Committed)
            {
                reasons.Add($"An acknowledged {boundary} permit has no exact receipt in the restored workload.");
            }
            else if (proof is not { Disposition: RecoveryEvidenceDisposition.Excluded, MatchedInRestoredState: true })
            {
                reasons.Add($"An uncertain {boundary} permit has no restored receipt or independent exclusion.");
            }
        }

        var mutations = independent.Mutations.Where(value => value.PermitId is not { } id || !observed.ContainsKey(id))
            .Concat(observed.Values).ToArray();
        return (independent with { Mutations = mutations }, reasons.ToArray());
    }

    private static async Task<List<WorkloadPermit>> ReadPermitsAsync(
        NpgsqlTransaction control, RecoveryScopeEvidence evidence, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT id, operation_id, epoch, disposition = 1, tenant IS NULL, mutation, mutation = 0 OR workload_receipt
            FROM strategos_recovery_control.permit
            WHERE installation = $1 AND epoch < $2 AND mutation IN (0,1,2) AND disposition IN (0,1,3)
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
        var permits = new List<WorkloadPermit>();
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            permits.Add(new(reader.GetGuid(0), reader.GetGuid(1), reader.GetInt64(2), reader.GetBoolean(3), reader.GetBoolean(4),
                (RecoveryMutation)reader.GetInt16(5), reader.GetBoolean(6)));
        }

        return permits;
    }

    private static async Task ReadReceiptsAsync(NpgsqlTransaction restored, RecoveryScopeEvidence evidence,
        IReadOnlyCollection<WorkloadPermit> permits, Dictionary<Guid, RestoredReceipt> receipts, bool ingress, CancellationToken cancellationToken)
    {
        Guid[] ids = permits.Where(permit => permit.ReceiptRequired && (permit.Mutation == RecoveryMutation.Ingress) == ingress)
            .Select(permit => permit.Id).ToArray();
        if (ids.Length == 0)
        {
            return;
        }

        string table = ingress ? "strategos_allocation.ingress_receipt" : "strategos_allocation.workload_receipt";
        await using (var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", restored.Connection, restored))
        {
            exists.Parameters.AddWithValue(table);
            if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                return;
            }
        }

        string mutation = ingress ? "0::smallint" : "mutation";
        await using var command = new NpgsqlCommand($"""
            SELECT permit_id, epoch, operation_id, (installation = $2 AND tenant = $3 AND scope = $4) IS TRUE, {mutation}
            FROM {table}
            WHERE permit_id = ANY($1)
            """, restored.Connection, restored);
        command.Parameters.AddWithValue(ids);
        command.Parameters.AddWithValue(evidence.Epoch.Installation);
        command.Parameters.AddWithValue(evidence.Scope.Tenant);
        command.Parameters.AddWithValue(evidence.Scope.Scope);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            receipts.Add(reader.GetGuid(0), new(reader.GetInt64(1), reader.GetGuid(2), reader.GetBoolean(3), (RecoveryMutation)reader.GetInt16(4)));
        }
    }

    private sealed record WorkloadPermit(Guid Id, Guid Operation, long Epoch, bool Committed, bool Unscoped,
        RecoveryMutation Mutation, bool ReceiptRequired);

    private sealed record RestoredReceipt(long Epoch, Guid Operation, bool ScopeMatches, RecoveryMutation Mutation);
}
