using Bifrost.Postgres;
using Bifrost.Schema;

using System.Text.Json;

using Npgsql;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

internal sealed class WorkerRunnerLedger(NpgsqlDataSource database)
{
    internal static async Task InitializeAsync(NpgsqlDataSource database, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        await using var tx = await scope.Connection.BeginTransactionAsync(cancellationToken);
        await SchemaMigrator.ApplyAsync("runner", SchemaMigrator.CurrentTarget("runner"), tx, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
    }

    internal async ValueTask<T> LockedAsync<TState, T>(
        Guid id,
        TState state,
        Func<TState, NpgsqlTransaction, WorkerRunnerEntry?, CancellationToken, ValueTask<T>> work,
        CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = scope.Connection;
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await LockLaunchAsync(connection, tx, id, cancellationToken);
        var entry = await ReadLaunchAsync(connection, tx, id, cancellationToken);
        var result = await work(state, tx, entry, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, CancellationToken.None);
        return result;
    }

    internal static async ValueTask WriteAsync(NpgsqlTransaction tx, WorkerRunnerEntry entry, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO bifrost_worker_runner.launch(launch_id, request, deployment, stopping, tombstone)
            VALUES ($1, $2::jsonb, NULLIF($3, '')::jsonb, $4, NULLIF($5, '')::jsonb)
            ON CONFLICT (launch_id) DO UPDATE SET stopping = EXCLUDED.stopping, tombstone = EXCLUDED.tombstone
            """, tx.Connection, tx);
        var p = PgParamBuilder.For(command.Parameters);
        p.Uuid(entry.Request.LaunchId);
        p.Text(JsonSerializer.Serialize(entry.Request, DurableWebJsonContext.Default.IsolatedWorkerRequest));
        p.Text(entry.Deployment is { } deployment
            ? JsonSerializer.Serialize(deployment, DurableWebJsonContext.Default.WorkerIsolationDeployment)
            : string.Empty);
        p.Bool(entry.Stopping);
        p.Text(entry.Tombstone is { } tombstone
            ? JsonSerializer.Serialize(tombstone, SupervisorWireContext.Default.IsolatedWorkerObservation)
            : string.Empty);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async ValueTask LockLaunchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        Guid id,
        CancellationToken cancellationToken)
    {
        await using var take = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 271391))", connection, tx);
        PgParamBuilder.For(take.Parameters).Uuid(id);
        await take.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async ValueTask<WorkerRunnerEntry?> ReadLaunchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        Guid id,
        CancellationToken cancellationToken)
    {
        await using var find = new NpgsqlCommand("""
            SELECT request::text, deployment::text, stopping, tombstone::text
            FROM bifrost_worker_runner.launch WHERE launch_id = $1
            """, connection, tx);
        PgParamBuilder.For(find.Parameters).Uuid(id);
        await using var row = await find.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ParseEntry(PgRowReader.Over(row));
    }

    private static WorkerRunnerEntry ParseEntry(PgRowReader r)
    {
        var request = JsonSerializer.Deserialize(r.String(0), DurableWebJsonContext.Default.IsolatedWorkerRequest)
            ?? throw new InvalidOperationException("Worker launch request deserialized to null.");
        var deploymentJson = r.StringOrNull(1);
        var deployment = deploymentJson is null
            ? null
            : JsonSerializer.Deserialize(deploymentJson, DurableWebJsonContext.Default.WorkerIsolationDeployment);
        var stopping = r.Boolean(2);
        var tombstoneJson = r.StringOrNull(3);
        var tombstone = tombstoneJson is null
            ? null
            : JsonSerializer.Deserialize(tombstoneJson, SupervisorWireContext.Default.IsolatedWorkerObservation);
        return new WorkerRunnerEntry(request, deployment, stopping, tombstone);
    }
}

internal sealed record WorkerRunnerEntry(IsolatedWorkerRequest Request, WorkerIsolationDeployment? Deployment,
    bool Stopping = false, IsolatedWorkerObservation? Tombstone = null);
