using Npgsql;

namespace PostgresDispatchBench;

/// <summary>Verify terminal state and released capacity outside the measurement window.</summary>
internal static class WorkflowCensus
{
    public static async Task VerifyAsync(string connectionString, int runs, int steps, bool embedded)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        const string embeddedRuns = """
            SELECT count(*), count(*) FILTER (WHERE r.status = 'Succeeded' AND r.revision = $1 + 1 AND r.lease_id IS NULL
                AND coalesce(c.state_envelope->>'value', c.state_envelope->>'Value')::int = $1),
                (SELECT count(*) FROM bifrost_server.workflow_slot)
            FROM bifrost_server.workflow_run r
            LEFT JOIN bifrost_server.workflow_checkpoint c ON c.run_id = r.run_id AND c.revision = r.revision
            WHERE r.service_schema = 'bench_docs'
            """;
        const string serverRuns = """
            SELECT count(*), count(*) FILTER (WHERE status = 'Succeeded' AND revision = $1 + 1
                AND lease_id IS NULL), (SELECT count(*) FROM bifrost_server.workflow_slot)
            FROM bifrost_server.workflow_run
            """;
        const string residuals = """
            SELECT count(*), count(*) FILTER (WHERE outcome_kind IS DISTINCT FROM 1),
                   (SELECT count(*) FROM bifrost_allocation.workflow_pending),
                   (SELECT count(*) FROM bifrost_allocation.open_work),
                   (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool),
                   (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_tenant_active)
            FROM bifrost_allocation.intent
            """;
        await using var command = new NpgsqlCommand(embedded ? embeddedRuns : serverRuns, connection);
        command.Parameters.AddWithValue(steps);
        await using (var reader = await command.ExecuteReaderAsync())
        {
            await reader.ReadAsync();
            await Console.Error.WriteLineAsync($"Runs {reader.GetInt64(0)}, completed all steps {reader.GetInt64(1)}, slots {reader.GetInt64(2)}.");
            if (reader.GetInt64(0) != runs || reader.GetInt64(1) != runs || reader.GetInt64(2) != 0)
            {
                throw new InvalidOperationException($"Expected {runs} completed workflows of {steps} steps and no held slots.");
            }
        }

        await using var check = new NpgsqlCommand(residuals, connection);
        await using var counts = await check.ExecuteReaderAsync();
        await counts.ReadAsync();
        long[] values = Enumerable.Range(0, counts.FieldCount).Select(counts.GetInt64).ToArray();
        await Console.Error.WriteLineAsync($"Carriers, unsuccessful, pending, open, pool active, tenant active = {string.Join(", ", values)}.");
        if (values.Skip(1).Any(value => value != 0))
        {
            throw new InvalidOperationException("A carrier failed or work remains open after completion.");
        }
    }
}
