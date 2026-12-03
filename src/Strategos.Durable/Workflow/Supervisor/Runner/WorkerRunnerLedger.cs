using System.Text.Json;

using Npgsql;

namespace Strategos.Durable.Workflow.Supervisor.Runner;

internal sealed class WorkerRunnerLedger(NpgsqlDataSource database)
{
    private static readonly JsonSerializerOptions Json = JsonSerializerOptions.Web;

    internal static async Task InitializeAsync(NpgsqlDataSource database, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand("""
            SELECT pg_advisory_xact_lock(hashtextextended('strategos_worker_runner.schema', 0));
            CREATE SCHEMA IF NOT EXISTS strategos_worker_runner;
            CREATE TABLE IF NOT EXISTS strategos_worker_runner.launch (
                launch_id uuid PRIMARY KEY,
                request jsonb NOT NULL,
                deployment jsonb,
                stopping boolean NOT NULL DEFAULT false,
                tombstone jsonb,
                CHECK (stopping OR deployment IS NOT NULL),
                CHECK (tombstone IS NULL OR stopping)
            );
            """, connection, tx);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<T> LockedAsync<T>(Guid id,
        Func<NpgsqlTransaction, WorkerRunnerEntry?, CancellationToken, ValueTask<T>> work, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var take = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 271391))", connection, tx))
        {
            take.Parameters.AddWithValue(id);
            await take.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        WorkerRunnerEntry? entry;
        await using (var find = new NpgsqlCommand("""
            SELECT request::text, deployment::text, stopping, tombstone::text
            FROM strategos_worker_runner.launch WHERE launch_id = $1
            """, connection, tx))
        {
            find.Parameters.AddWithValue(id);
            await using var row = await find.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            entry = await row.ReadAsync(cancellationToken).ConfigureAwait(false)
                ? new(JsonSerializer.Deserialize<IsolatedWorkerRequest>(row.GetString(0), Json)!,
                    await row.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : JsonSerializer.Deserialize<WorkerIsolationDeployment>(row.GetString(1), Json),
                    row.GetBoolean(2), await row.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false) ? null : JsonSerializer.Deserialize<IsolatedWorkerObservation>(
                        row.GetString(3), SupervisorWireContext.Default.IsolatedWorkerObservation))
                : null;
        }

        var result = await work(tx, entry, cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
        return result;
    }

    internal static async ValueTask WriteAsync(NpgsqlTransaction tx, WorkerRunnerEntry entry, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO strategos_worker_runner.launch(launch_id, request, deployment, stopping, tombstone)
            VALUES ($1, $2::jsonb, NULLIF($3, '')::jsonb, $4, NULLIF($5, '')::jsonb)
            ON CONFLICT (launch_id) DO UPDATE SET stopping = EXCLUDED.stopping, tombstone = EXCLUDED.tombstone
            """, tx.Connection, tx);
        command.Parameters.AddWithValue(entry.Request.LaunchId);
        command.Parameters.AddWithValue(JsonSerializer.Serialize(entry.Request, Json));
        command.Parameters.AddWithValue(entry.Deployment is { } deployment ? JsonSerializer.Serialize(deployment, Json) : string.Empty);
        command.Parameters.AddWithValue(entry.Stopping);
        command.Parameters.AddWithValue(entry.Tombstone is { } tombstone
            ? JsonSerializer.Serialize(tombstone, SupervisorWireContext.Default.IsolatedWorkerObservation)
            : string.Empty);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}

internal sealed record WorkerRunnerEntry(IsolatedWorkerRequest Request, WorkerIsolationDeployment? Deployment,
    bool Stopping = false, IsolatedWorkerObservation? Tombstone = null);
