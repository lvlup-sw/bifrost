using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

internal static class RestoredMutationCensus
{
    internal static async Task<(RecoveryScopeEvidence Evidence, IReadOnlyList<string> Reasons)> CompareAsync(
        NpgsqlTransaction restored, RecoveryScopeEvidence independent, IReadOnlyList<RecoveryRewindPermit> permits,
        CancellationToken cancellationToken)
    {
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
            bool provider = permit.Mutation is RecoveryMutation.WorkerLaunch or RecoveryMutation.Callback;
            string boundary = permit.Mutation switch
            {
                RecoveryMutation.Ingress => "ingress",
                RecoveryMutation.WorkerLaunch => "worker launch",
                RecoveryMutation.Callback => "callback",
                _ => "workload mutation",
            };
            if (permit.Scope is null)
            {
                reasons.Add($"The rewind interval includes protected {boundary} with no recorded recovery scope.");
                continue;
            }

            var reported = supplied[permit.PermitId].ToArray();
            if (reported.Length > 1 || (reported.Length == 1 &&
                (reported[0].OperationId != permit.OperationId || reported[0].Mutation != permit.Mutation)))
            {
                reasons.Add($"An independent {boundary} permit has an ambiguous operation or mutation proof.");
                continue;
            }

            var proof = reported.SingleOrDefault();
            if (!permit.RequiresWorkloadReceipt)
            {
                if ((!provider || permit.Acknowledged) && (proof is not { MatchedInRestoredState: true } ||
                    (permit.Acknowledged && proof.Disposition != RecoveryEvidenceDisposition.Applied)))
                {
                    reasons.Add(provider
                        ? $"An independently recorded {boundary} permit has no exact provider proof."
                        : "A protected workload mutation without a native receipt has no exact independent proof.");
                }

                continue;
            }

            if (local.TryGetValue(permit.PermitId, out var receipt))
            {
                if (!receipt.ScopeMatches || (receipt.Epoch, receipt.Operation, receipt.Mutation) != (permit.Epoch.Value, permit.OperationId, permit.Mutation))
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
                    observed.Add(permit.PermitId, new(permit.OperationId, $"{prefix}:{permit.PermitId:N}", RecoveryEvidenceDisposition.Applied,
                        true, permit.PermitId, permit.Mutation));
                }
            }
            else if (permit.Acknowledged)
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

    private static async Task ReadReceiptsAsync(NpgsqlTransaction restored, RecoveryScopeEvidence evidence,
        IReadOnlyCollection<RecoveryRewindPermit> permits, Dictionary<Guid, RestoredReceipt> receipts, bool ingress, CancellationToken cancellationToken)
    {
        Guid[] ids = permits.Where(permit => permit.RequiresWorkloadReceipt && (permit.Mutation == RecoveryMutation.Ingress) == ingress)
            .Select(permit => permit.PermitId).ToArray();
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

    private sealed record RestoredReceipt(long Epoch, Guid Operation, bool ScopeMatches, RecoveryMutation Mutation);
}
