using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Recovery;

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
        await ReadReceiptsAsync(restored, independent, permits, local, ingress: true, cancellationToken);
        await ReadReceiptsAsync(restored, independent, permits, local, ingress: false, cancellationToken);
        var supplied = independent.Mutations.Where(value => value.PermitId.HasValue)
            .ToLookup(value => value.PermitId.GetValueOrDefault());
        var observed = new Dictionary<Guid, RecoveryMutationEvidence>();
        var reasons = new HashSet<string>(StringComparer.Ordinal);
        foreach (var permit in permits)
        {
            EvaluatePermit(permit, supplied, local, observed, reasons);
        }

        var mutations = independent.Mutations.Where(value => value.PermitId is not { } id || !observed.ContainsKey(id))
            .Concat(observed.Values).ToArray();
        return (independent with { Mutations = mutations }, reasons.ToArray());
    }

    private static void EvaluatePermit(
        RecoveryRewindPermit permit,
        ILookup<Guid, RecoveryMutationEvidence> supplied,
        Dictionary<Guid, RestoredReceipt> local,
        Dictionary<Guid, RecoveryMutationEvidence> observed,
        HashSet<string> reasons)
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
            return;
        }

        var reported = supplied[permit.PermitId].ToArray();
        if (reported.Length > 1 || (reported.Length == 1 &&
            (reported[0].OperationId != permit.OperationId || reported[0].Mutation != permit.Mutation)))
        {
            reasons.Add($"An independent {boundary} permit has an ambiguous operation or mutation proof.");
            return;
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

            return;
        }

        if (local.TryGetValue(permit.PermitId, out var receipt))
        {
            EvaluateLocalReceipt(permit, ingress, boundary, receipt, proof, observed, reasons);
            return;
        }

        if (permit.Acknowledged)
        {
            reasons.Add($"An acknowledged {boundary} permit has no exact receipt in the restored workload.");
            return;
        }

        if (proof is not { Disposition: RecoveryEvidenceDisposition.Excluded, MatchedInRestoredState: true })
        {
            reasons.Add($"An uncertain {boundary} permit has no restored receipt or independent exclusion.");
        }
    }

    private static void EvaluateLocalReceipt(
        RecoveryRewindPermit permit,
        bool ingress,
        string boundary,
        RestoredReceipt receipt,
        RecoveryMutationEvidence? proof,
        Dictionary<Guid, RecoveryMutationEvidence> observed,
        HashSet<string> reasons)
    {
        if (!receipt.ScopeMatches || (receipt.Epoch, receipt.Operation, receipt.Mutation) != (permit.Epoch.Value, permit.OperationId, permit.Mutation))
        {
            reasons.Add($"The restored {boundary} receipt differs from its independent permit.");
            return;
        }

        if (proof?.Disposition == RecoveryEvidenceDisposition.Excluded)
        {
            reasons.Add($"The restored {boundary} receipt conflicts with an independent exclusion.");
            return;
        }

        string prefix = ingress ? "bifrost-ingress" : "bifrost-workload";
        observed.Add(permit.PermitId, new(permit.OperationId, $"{prefix}:{permit.PermitId:N}", RecoveryEvidenceDisposition.Applied,
            true, permit.PermitId, permit.Mutation));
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

        string table = ingress ? "bifrost_allocation.ingress_receipt" : "bifrost_allocation.workload_receipt";
        await using (var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", restored.Connection, restored))
        {
            PgParamBuilder.For(exists.Parameters).Text(table);
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return;
            }
        }

        using var permitIds = PooledUnnestColumn<Guid>.CopyFrom(ids.AsSpan());
        string mutation = ingress ? "0::smallint" : "mutation";
        await using var command = new NpgsqlCommand($"""
            SELECT permit_id, epoch, operation_id, (installation = $2 AND tenant = $3 AND scope = $4) IS TRUE, {mutation}
            FROM {table}
            WHERE permit_id = ANY($1)
            """, restored.Connection, restored);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Uuid, permitIds)
            .Text(evidence.Epoch.Installation)
            .Text(evidence.Scope.Tenant)
            .Text(evidence.Scope.Scope);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            receipts.Add(reader.GetGuid(0), new(reader.GetInt64(1), reader.GetGuid(2), reader.GetBoolean(3), (RecoveryMutation)reader.GetInt16(4)));
        }
    }

    private sealed record RestoredReceipt(long Epoch, Guid Operation, bool ScopeMatches, RecoveryMutation Mutation);
}
