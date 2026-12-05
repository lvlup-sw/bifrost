using Npgsql;

namespace Strategos.Durable.Workflow.Effects;

public sealed partial class WorkflowEffectJournal
{
    private static async Task<bool> HasCompetingWorkerOwnerAsync(
        NpgsqlTransaction transaction, string tenant, WorkflowEffectKey key, Guid caseId, CancellationToken ct)
    {
        await using var take = Command(transaction, """
            SELECT pg_advisory_xact_lock(hashtextextended(
                jsonb_build_array($1::text, $2::uuid, $3::text)::text, 9026598549183858672))
            """, tenant, key.OccurrenceId, key.ItemKey);
        await take.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        await using var query = Command(transaction, """
            SELECT EXISTS (SELECT 1 FROM strategos_effects.review_case
                WHERE tenant = $1 AND occurrence_id = $2 AND item_key = $3
                    AND kind IN (1, 2) AND case_id <> $4)
            """, tenant, key.OccurrenceId, key.ItemKey, caseId);
        return await query.ExecuteScalarAsync(ct).ConfigureAwait(false) is true;
    }
}
