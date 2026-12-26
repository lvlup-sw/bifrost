using Npgsql;

namespace Bifrost.Server;

/// <summary>Optional versioned metadata index for the workflow records of one service schema.</summary>
public sealed partial class OperationsStore
{
    private readonly NpgsqlDataSource source;
    private readonly string schema;
    private readonly string service;
    private readonly byte[] key;

    /// <summary>Uses a persistent, deployment-specific 256-bit cursor encryption key shared by all replicas.</summary>
    public OperationsStore(NpgsqlDataSource source, string documentSchema, ReadOnlyMemory<byte> cursorKey)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(documentSchema);
        if (documentSchema.Length > 63 || documentSchema.Any(c => !char.IsAsciiLetterOrDigit(c) && c != '_'))
        {
            throw new ArgumentException("Invalid document schema name.", nameof(documentSchema));
        }

        if (cursorKey.Length != 32)
        {
            throw new ArgumentException("Provide a 32-byte cursor key.", nameof(cursorKey));
        }

        this.schema = new NpgsqlCommandBuilder().QuoteIdentifier(documentSchema);
        this.service = documentSchema;
        this.source = source;
        this.key = cursorKey.ToArray();
    }

    /// <summary>Enrolls this service in the run index and adds its existing workflow runs. Existing completions have unknown completion time.</summary>
    /// <remarks>The installer locks both run stores while adding history. Use a maintenance window on a large database.</remarks>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await this.source.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using (var gate = new NpgsqlCommand(
            "LOCK TABLE bifrost_allocation.coordinator_record IN SHARE ROW EXCLUSIVE MODE", connection, tx))
        {
            await gate.ExecuteNonQueryAsync(cancellationToken);
        }

        bool hasWorkflowRuns;
        await using (var check = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_run') IS NOT NULL", connection, tx))
        {
            hasWorkflowRuns = await check.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (hasWorkflowRuns)
        {
            await using var gate = new NpgsqlCommand(
                "LOCK TABLE bifrost_server.workflow_run IN SHARE ROW EXCLUSIVE MODE", connection, tx);
            await gate.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var enroll = new NpgsqlCommand(
            "INSERT INTO bifrost_allocation.operations_index(service_schema) VALUES ($1) ON CONFLICT DO NOTHING", connection, tx))
        {
            enroll.Parameters.AddWithValue(this.service);
            await enroll.ExecuteNonQueryAsync(cancellationToken);
        }

        if (hasWorkflowRuns)
        {
            await using var backfill = new NpgsqlCommand("""
                SELECT bifrost_allocation.project_operations_workflow_run(
                    d.service_schema, d.tenant, d.run_id, d.workflow_name, d.scope,
                    d.started_at, d.status, d.operation_key, d.run_origin, true)
                FROM bifrost_server.workflow_run d
                WHERE d.service_schema = $1
                  AND NOT EXISTS (SELECT FROM bifrost_allocation.operations_run i
                      WHERE i.service_schema = d.service_schema AND i.tenant = d.tenant
                        AND i.run_id = d.run_id AND i.retired IS NULL)
                """, connection, tx);
            backfill.Parameters.AddWithValue(this.service);
            await backfill.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var backfill = new NpgsqlCommand("""
            SELECT bifrost_allocation.project_operations_run(d.service_schema,d.run_id,d.payload,true)
            FROM bifrost_allocation.coordinator_record d
            WHERE d.service_schema=$1 AND d.record_kind='run'
              AND NOT EXISTS (SELECT FROM bifrost_allocation.operations_run i
                  WHERE i.service_schema=d.service_schema AND i.run_id=d.run_id AND i.retired IS NULL)
            """, connection, tx))
        {
            backfill.Parameters.AddWithValue(this.service);
            await backfill.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
    }

    /// <summary>Attaches trusted origin and non-sensitive application tags in the transaction that inserted this run.</summary>
    public async Task DescribeStartAsync(NpgsqlTransaction transaction, string tenant, Guid runId, string origin,
        string sourceName, IReadOnlyList<string> tags, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(tags);
        if (origin is not ("Automation" or "Manual") || !ValidText(sourceName, 256) ||
            tags.Count > 15 || tags.Any(tag => !ValidText(tag, 128) || !tag.StartsWith("app:", StringComparison.Ordinal)))
        {
            throw new ArgumentException("Expected a named source and up to 15 application tags.");
        }

        await using var update = new NpgsqlCommand("""
            UPDATE bifrost_allocation.operations_run SET origin=$3,source=$4,tags=tags || $5
            WHERE service_schema=$6 AND tenant=$1 AND run_id=$2 AND born=pg_current_xact_id() AND retired IS NULL
              AND origin='Unknown'
            """, transaction.Connection, transaction);
        update.Parameters.AddWithValue(tenant);
        update.Parameters.AddWithValue(runId);
        update.Parameters.AddWithValue(origin);
        update.Parameters.AddWithValue(sourceName);
        update.Parameters.AddWithValue(tags.Distinct(StringComparer.Ordinal).ToArray());
        update.Parameters.AddWithValue(this.service);
        if (await update.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("No unclassified start in this transaction.");
        }
    }

    private static bool ValidText(string? value, int max) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= max && !value.Any(char.IsControl);
}
