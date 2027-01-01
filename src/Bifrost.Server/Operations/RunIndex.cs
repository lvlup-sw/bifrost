using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server;

/// <summary>Optional versioned metadata index for the workflow records of one service schema.</summary>
public sealed partial class OperationsStore
{
    private readonly NpgsqlDataSource source;
    private readonly QuotedPgIdentifier schema;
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

        this.schema = PgIdentifier.Quote(documentSchema);
        this.service = documentSchema;
        this.source = source;
        this.key = cursorKey.ToArray();
    }

    /// <summary>Enrolls this service in the run index and adds its existing workflow runs. Existing completions have unknown completion time.</summary>
    /// <remarks>The installer holds a write lock on <c>bifrost_server.workflow_run</c> while it adds history, so use a maintenance window on a large database.</remarks>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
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
            PgParamBuilder.For(enroll.Parameters).Text(this.service);
            await enroll.ExecuteNonQueryAsync(cancellationToken);
        }

        if (hasWorkflowRuns)
        {
            await using var backfill = new NpgsqlCommand("""
                SELECT bifrost_allocation.project_operations_workflow_run(
                    d.service_schema, d.tenant, d.run_id, d.workflow_name, d.scope,
                    d.started_at, d.status, d.operation_key, NULLIF(d.run_origin, '')::jsonb, true)
                FROM bifrost_server.workflow_run d
                WHERE d.service_schema = $1
                  AND NOT EXISTS (SELECT FROM bifrost_allocation.operations_run i
                      WHERE i.service_schema = d.service_schema AND i.tenant = d.tenant
                        AND i.run_id = d.run_id AND i.retired IS NULL)
                """, connection, tx);
            PgParamBuilder.For(backfill.Parameters).Text(this.service);
            await backfill.ExecuteNonQueryAsync(cancellationToken);
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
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
        PgParamBuilder.For(update.Parameters)
            .Text(tenant)
            .Uuid(runId)
            .Text(origin)
            .Text(sourceName)
            .TextArray(tags.Distinct(StringComparer.Ordinal).ToArray())
            .Text(this.service);
        if (await update.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("No unclassified start in this transaction.");
        }
    }

    private static bool ValidText(string? value, int max) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= max && !value.Any(char.IsControl);
}
