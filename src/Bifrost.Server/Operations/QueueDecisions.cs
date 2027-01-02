using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private sealed record Member(Guid Work, long Revision, short Kind, Guid Decision);

    private async Task ApplyMembersAsync(NpgsqlTransaction tx, OperatorQueuePolicy queue, string actor, QueueCommandV1 query,
        Guid batch, DurableWorkReruns? reruns, CancellationToken token)
    {
        await using var page = QueueSql(tx, $"""
            SELECT work,revision,kind,decision FROM {this.schema}.operator_member
            WHERE batch=$1 AND result IS NULL ORDER BY scope,work LIMIT 100
            """, batch);
        var members = new List<Member>();
        await using (var rows = await page.ExecuteReaderAsync(token))
        {
            while (await rows.ReadAsync(token))
                members.Add(new(rows.GetGuid(0), rows.GetInt64(1), rows.GetInt16(2), rows.GetGuid(3)));
        }

        foreach (var member in members)
        {
            var (result, successor) = await this.ApplyMemberAsync(tx, queue, actor, query, batch, member, reruns, token);
            await using var receipt = QueueSql(tx, $"""
                UPDATE {this.schema}.operator_member SET result=$3,successor=nullif($4,'')::uuid,decided_at=clock_timestamp()
                WHERE batch=$1 AND work=$2
                """, batch, member.Work, result, successor?.ToString("D") ?? "");
            await receipt.ExecuteNonQueryAsync(token);
        }
    }

    /// <remarks>
    /// The tenant and work ID identify one intent. Check the pool as a filter on that row.
    /// With stale statistics, a bare pool equality can make PostgreSQL scan the entire pool
    /// for every member of a bulk decision.
    /// </remarks>
    internal const string QueueIntentSql = """
        SELECT i.scope,i.generation,i.invocation_id,i.revision,coalesce(i.outcome_kind,0),
            i.ever_leased IS FALSE AND i.lease_id IS NULL AND i.external_recheck_at IS NULL,
            i.deadline,i.payload,i.fairness_key,i.first_grant_after
        FROM bifrost_allocation.intent i JOIN bifrost_allocation.generation g USING(tenant,scope,generation)
        WHERE i.tenant=$1 AND i.work_id=$3 AND (i.pool=$2) IS TRUE AND i.pruned_at IS NULL
        """;

    internal const string LockedQueueIntentSql = QueueIntentSql + " FOR UPDATE OF g FOR NO KEY UPDATE OF i";

    // The coordinator owns its own atomic receipt. A lost page replays the same decision ID.
    // RecordIntent takes an exclusive generation lock. Two shared holders upgrading it would deadlock.
    private async Task<(string Result, Guid? Successor)> ApplyMemberAsync(NpgsqlTransaction tx, OperatorQueuePolicy queue, string actor,
        QueueCommandV1 query, Guid batch, Member member, DurableWorkReruns? reruns, CancellationToken token)
    {
        if (queue.Allows?.Invoke(actor, member.Work) != true) return ("Denied", null);
        var reviewed = queue.Standalone is null && query.Action == "Retry";
        await using var lookup = QueueSql(tx, reviewed ? QueueIntentSql : LockedQueueIntentSql,
            queue.Tenant, queue.Pool, member.Work);
        AllocationRequest request;
        await using (var row = await lookup.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token)) return ("Stale", null);
            if (reviewed)
            {
                var decision = new WorkflowWorkRerun(new(queue.Tenant, row.GetString(0), row.GetInt64(1), row.GetGuid(2)),
                    member.Work, member.Decision, member.Revision, query.Reason!);
                await row.CloseAsync();
                if (reruns is null || member.Kind != 4) return ("Unsafe", null);
                var result = await reruns.IssueAsync(new RemoteJobPrincipal { TenantId = queue.Tenant, ActorId = actor }, decision, token);
                return result.Status switch
                {
                    WorkflowWorkRerunStatus.Issued or WorkflowWorkRerunStatus.Existing => ("Succeeded", result.Receipt!.Allocation.WorkId),
                    WorkflowWorkRerunStatus.NotFound => ("Denied", null),
                    WorkflowWorkRerunStatus.Ineligible => ("Unsafe", null),
                    WorkflowWorkRerunStatus.Full => ("Skipped", null),
                    _ => ("Stale", null),
                };
            }

            if (row.GetInt64(3) != member.Revision || row.GetInt32(4) != member.Kind) return ("Stale", null);
            if (member.Kind == 0 && !row.GetBoolean(5)) return ("Unsafe", null);
            if (member.Kind == 4) return ("Unsafe", null);
            request = new AllocationRequest(queue.Tenant, row.GetString(0), row.GetInt64(1), member.Decision,
                queue.Pool, "operator-" + member.Decision.ToString("N"), PgRowReader.Over(row).IsNull(7) ? "" : row.GetString(7),
                await row.GetFieldValueAsync<DateTimeOffset>(6, token))
            {
                FairnessKey = PgRowReader.Over(row).StringOrNull(8),
                FirstGrantAfter = PgRowReader.Over(row).IsNull(9) ? null : await row.GetFieldValueAsync<DateTimeOffset>(9, token),
            };
            if (query.Action == "Retry" && (PgRowReader.Over(row).IsNull(7) || queue.ProvenEffectFree?.Invoke(member.Work) != true))
                return ("Unsafe", null);
        }

        var allocator = new PostgresAllocator();
        if (member.Kind == 0)
        {
            var stop = await allocator.RequestStopAsync(tx, queue.Tenant, member.Work, member.Decision, actor, query.Reason!, token);
            return (stop.Status == OutcomeStatus.Applied ? "Succeeded" : "Stale", null);
        }

        await tx.SaveAsync("replace_work", token);
        await using var resolve = QueueSql(tx, $"""
            INSERT INTO {this.schema}.operator_resolution VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING
            """, queue.Environment, member.Work, member.Revision, batch);
        if (await resolve.ExecuteNonQueryAsync(token) == 0)
        {
            await tx.ReleaseAsync("replace_work", token);
            return ("Skipped", null);
        }

        Guid? successor = null;
        if (query.Action == "Retry")
        {
            if (await allocator.RecordIntentAsync(tx, request, token) == IntentStatus.Recorded)
                successor = (await allocator.AdmitAsync(tx, request, queue.Standalone!.Value, token)).Receipt?.WorkId;
            if (successor is null) await tx.RollbackAsync("replace_work", token);
        }

        await tx.ReleaseAsync("replace_work", token);
        return (successor is null && query.Action == "Retry" ? "Skipped" : "Succeeded", successor);
    }

    private async Task<QueueResultV1> QueueResultAsync(NpgsqlTransaction tx, OperatorQueuePolicy queue,
        QueueCommandV1 query, Guid? batch, CancellationToken token)
    {
        var items = new List<QueueItemV1>();
        const string Counts = """
            SELECT *,count(*) OVER(),count(*) FILTER (WHERE status IN ('Selected','Pending')) OVER(),
                count(*) FILTER (WHERE status='Succeeded') OVER(),count(*) FILTER (WHERE status='Unsafe') OVER(),
                count(*) FILTER (WHERE status='Denied') OVER(),count(*) FILTER (WHERE status='Stale') OVER(),
                count(*) FILTER (WHERE status='Skipped') OVER()
            FROM (
            """;
        const string Order = ") jobs ORDER BY work LIMIT 100";
        var selection = batch.HasValue ? Counts + $"""
            SELECT work,scope,coalesce(result,'Selected') AS status,successor FROM {this.schema}.operator_member WHERE batch=$1
            """ + Order : Counts + $"""
            SELECT work_id AS work,scope,CASE WHEN outcome_kind=4 THEN 'Review' WHEN outcome_kind=2 THEN 'Failed'
                WHEN lease_id IS NOT NULL THEN 'Leased' WHEN external_recheck_at IS NOT NULL THEN 'Held'
                ELSE 'Pending' END AS status,NULL::uuid AS successor
            FROM bifrost_allocation.intent i WHERE i.tenant=$1 AND i.pool=$2 AND work_id IS NOT NULL AND pruned_at IS NULL
              AND ($3='' OR scope=$3) AND ($4='' OR work_id::text=$4) AND (outcome_kind IS NULL OR outcome_kind IN (2,4))
              AND NOT EXISTS (SELECT FROM {this.schema}.operator_resolution r WHERE environment=$5 AND r.work=i.work_id AND r.revision=i.revision)
            """ + Order;
        await using var command = QueueSql(tx, selection, batch.HasValue ? [batch.Value] : [queue.Tenant, queue.Pool, query.Scope ?? "", query.WorkId ?? "", queue.Environment]);
        var counts = new int[7];
        await using (var rows = await command.ExecuteReaderAsync(token))
        {
            while (await rows.ReadAsync(token))
            {
                AppendQueueItem(items, counts, rows);
            }
        }

        await using var state = QueueSql(tx, "SELECT label,revision,paused FROM bifrost_allocation.operator_queue WHERE environment=$1", queue.Environment);
        await using var reader = await state.ExecuteReaderAsync(token);
        await reader.ReadAsync(token);
        return new()
        {
            Environment = query.Environment, Label = reader.GetString(0), Revision = reader.GetInt32(1), Paused = reader.GetBoolean(2),
            Total = counts[0], Pending = counts[1], Succeeded = counts[2], UnsafeCount = counts[3], Denied = counts[4],
            Stale = counts[5], Skipped = counts[6], Items = items, Confirmation = batch?.ToString("D"),
        };

        static void AppendQueueItem(List<QueueItemV1> items, int[] counts, NpgsqlDataReader rows)
        {
            if (items.Count == 0)
                for (int i = 0; i < counts.Length; i++) counts[i] = checked((int)rows.GetInt64(i + 4));
            items.Add(new()
            {
                WorkId = rows.GetGuid(0).ToString("D"), Scope = rows.GetString(1), Status = rows.GetString(2),
                Successor = PgRowReader.Over(rows).IsNull(3) ? null : rows.GetGuid(3).ToString("D"),
            });
        }
    }
}
