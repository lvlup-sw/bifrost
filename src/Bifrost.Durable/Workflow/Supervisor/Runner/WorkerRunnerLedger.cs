using Bifrost.Schema;

using System.Text.Json;

using Npgsql;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

internal sealed class WorkerRunnerLedger(NpgsqlDataSource database)
{
    internal static async Task InitializeAsync(NpgsqlDataSource database, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await SchemaMigrator.ApplyAsync("runner", SchemaMigrator.CurrentTarget("runner"), tx, cancellationToken);
        await tx.CommitAsync(cancellationToken);
    }

    internal async ValueTask<T> LockedAsync<T>(Guid id,
        Func<NpgsqlTransaction, WorkerRunnerEntry?, CancellationToken, ValueTask<T>> work, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using (var take = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 271391))", connection, tx))
        {
            take.Parameters.AddWithValue(id);
            await take.ExecuteNonQueryAsync(cancellationToken);
        }

        WorkerRunnerEntry? entry;
        await using (var find = new NpgsqlCommand("""
            SELECT request::text, deployment::text, stopping, tombstone::text
            FROM bifrost_worker_runner.launch WHERE launch_id = $1
            """, connection, tx))
        {
            find.Parameters.AddWithValue(id);
            await using var row = await find.ExecuteReaderAsync(cancellationToken);
            entry = await row.ReadAsync(cancellationToken)
                ? new(JsonSerializer.Deserialize(row.GetString(0), DurableWebJsonContext.Default.IsolatedWorkerRequest)
                        ?? throw new InvalidOperationException("Worker launch request deserialized to null."),
                    await row.IsDBNullAsync(1, cancellationToken)
                        ? null
                        : JsonSerializer.Deserialize(row.GetString(1), DurableWebJsonContext.Default.WorkerIsolationDeployment),
                    row.GetBoolean(2), await row.IsDBNullAsync(3, cancellationToken) ? null : JsonSerializer.Deserialize<IsolatedWorkerObservation>(
                        row.GetString(3), SupervisorWireContext.Default.IsolatedWorkerObservation))
                : null;
        }

        var result = await work(tx, entry, cancellationToken);
        await tx.CommitAsync(CancellationToken.None);
        return result;
    }

    internal static async ValueTask WriteAsync(NpgsqlTransaction tx, WorkerRunnerEntry entry, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO bifrost_worker_runner.launch(launch_id, request, deployment, stopping, tombstone)
            VALUES ($1, $2::jsonb, NULLIF($3, '')::jsonb, $4, NULLIF($5, '')::jsonb)
            ON CONFLICT (launch_id) DO UPDATE SET stopping = EXCLUDED.stopping, tombstone = EXCLUDED.tombstone
            """, tx.Connection, tx);
        command.Parameters.AddWithValue(entry.Request.LaunchId);
        command.Parameters.AddWithValue(JsonSerializer.Serialize(entry.Request, DurableWebJsonContext.Default.IsolatedWorkerRequest));
        command.Parameters.AddWithValue(entry.Deployment is { } deployment
            ? JsonSerializer.Serialize(deployment, DurableWebJsonContext.Default.WorkerIsolationDeployment)
            : string.Empty);
        command.Parameters.AddWithValue(entry.Stopping);
        command.Parameters.AddWithValue(entry.Tombstone is { } tombstone
            ? JsonSerializer.Serialize(tombstone, SupervisorWireContext.Default.IsolatedWorkerObservation)
            : string.Empty);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}

internal sealed record WorkerRunnerEntry(IsolatedWorkerRequest Request, WorkerIsolationDeployment? Deployment,
    bool Stopping = false, IsolatedWorkerObservation? Tombstone = null);
