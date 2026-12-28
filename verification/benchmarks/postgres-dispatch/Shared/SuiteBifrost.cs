using System.Diagnostics;

using Npgsql;

namespace PostgresDispatchBench;

/// <summary>
/// What the census of CONTRACT.md section 5 and the parked proof of section 3 mean in the tables of Bifrost. The embedded engine and
/// Bifrost.Server have the same tables, so their drivers share these rules.
/// </summary>
internal static class SuiteBifrost
{
    /// <summary>
    /// A query with one row for each kind of work that is open, and its number of rows. A finished cell has none. <see cref="Kind"/> reads a row.
    /// </summary>
    /// <param name="more">More kinds of one arm, each with a query for its number.</param>
    public static string OpenWork(params IEnumerable<(string Kind, string Count)> more) => $"""
        SELECT kind, count::bigint FROM (
            SELECT 'execution slot' AS kind, count(*) FROM bifrost_server.workflow_slot
            UNION ALL SELECT 'queued step', count(*) FROM bifrost_server.workflow_queue
            UNION ALL SELECT 'leased run', count(*) FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL
            UNION ALL SELECT 'open run', count(*) FROM bifrost_server.workflow_run WHERE status IN ('Running', 'Waiting', 'Paused')
            UNION ALL SELECT 'open admission', count(*) FROM bifrost_allocation.open_work
            UNION ALL SELECT 'held admission', count(*) FROM bifrost_allocation.shard_held_work
            UNION ALL SELECT 'pending admission', count(*) FROM bifrost_allocation.workflow_pending
            UNION ALL SELECT 'slot of the pool', sum(active_count) FROM bifrost_allocation.pool
            UNION ALL SELECT 'slot of a tenant', sum(active_count) FROM bifrost_allocation.pool_tenant_active
            UNION ALL SELECT 'open signal wait', count(*) FROM bifrost_server.workflow_signal_cursor WHERE status = 'Pending'
            UNION ALL SELECT 'unread signal', count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed
            UNION ALL SELECT 'pending timer', count(*) FROM bifrost_server.workflow_timer WHERE resolved_at IS NULL
            UNION ALL SELECT 'pending approval', count(*) FROM bifrost_server.workflow_approval WHERE decided_at IS NULL
            UNION ALL SELECT 'open join', count(*) FROM bifrost_server.workflow_join_barrier WHERE NOT joined OR remaining_arms <> 0
            UNION ALL SELECT 'open child run', count(*) FROM bifrost_server.workflow_child_link WHERE terminal_outcome IS NULL OR consumed_by_wait_id IS NULL
            UNION ALL SELECT 'open rollback', count(*) FROM bifrost_server.workflow_rollback WHERE NOT completed
            UNION ALL SELECT 'failed decision', count(*) FROM bifrost_server.workflow_decision_failure
            UNION ALL SELECT 'forwarded start without a reply', count(*) FROM bifrost_server.domain_invocation_outbox WHERE state <> 1
            UNION ALL SELECT 'undelivered reply', count(*) FROM bifrost_server.domain_invocation_inbox WHERE state <> 1 OR reply_delivered_at IS NULL
            UNION ALL SELECT 'transfer without an acknowledgement', count(*) FROM bifrost_allocation.capacity_transfer_outbox WHERE acked_at IS NULL
            {string.Concat(more.Select(kind => $"UNION ALL SELECT '{kind.Kind}', ({kind.Count}) "))}) AS work
        WHERE count > 0
        """;

    public static (string Kind, long Count) Kind(NpgsqlDataReader row) => (row.GetString(0), row.GetInt64(1));

    /// <summary>
    /// Waits after the drain, and before the engine stops, until nothing is open. What is open at the end of the wait fails the cell.
    /// The wait is two leases after a kill. In all other cells it is half a lease, because a longer wait would hide a slot that comes
    /// back only when its lease ends.
    /// </summary>
    /// <param name="read">Runs the query of <see cref="OpenWork"/>. In a cell it must be a counted poll.</param>
    /// <param name="leaseS">The lease that the engine applies.</param>
    /// <param name="killed">Whether the driver killed a worker.</param>
    /// <param name="pollMs"><see cref="SuiteLoad.ClientPollMs"/>.</param>
    public static async Task CheckNothingIsOpenAsync(Func<Task<List<(string Kind, long Count)>>> read, double leaseS, bool killed, int pollMs)
    {
        long start = Stopwatch.GetTimestamp();
        TimeSpan limit = TimeSpan.FromSeconds((killed ? 2 : 0.5) * leaseS);
        List<(string Kind, long Count)> open;
        while ((open = await read()).Count > 0 && Stopwatch.GetElapsedTime(start) < limit)
        {
            await Task.Delay(pollMs);
        }

        SuiteCensus.Same("open work", [], open);
    }

    /// <summary>
    /// The parked proof for the runs whose scope is like <paramref name="scope"/>, read by <see cref="Proof"/>. A run is parked when it has a
    /// pending row in <paramref name="waitTable"/> for its current revision, and no active work and no lease. The slots are the most that
    /// one of the three records of the engine shows: the execution slots, the count of the pool and the leased runs.
    /// </summary>
    public static string Parked(string scope, string waitTable) => $"""
        SELECT (SELECT count(*) FROM bifrost_server.workflow_run r
                JOIN bifrost_server.{waitTable} w USING (service_schema, tenant, workflow_name, workflow_version, scope, generation, revision)
                WHERE r.scope LIKE '{scope}' AND r.status = 'Waiting' AND r.active_work_id IS NULL AND r.lease_id IS NULL AND w.status = 'Pending'),
               greatest((SELECT count(*) FROM bifrost_server.workflow_slot), (SELECT sum(active_count) FROM bifrost_allocation.pool),
                        (SELECT count(*) FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL))::bigint
        """;

    public static ParkedProof Proof(NpgsqlDataReader row) => new(row.GetInt64(0), row.GetInt64(1));
}
