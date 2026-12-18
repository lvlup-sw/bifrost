using Npgsql;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    /// <summary>Installs the standalone job admission index in an existing host-owned schema.</summary>
    public async Task InstallJobsAsync(CancellationToken cancellationToken = default)
    {
        await using var ddl = this.source.CreateCommand($"""
            CREATE TABLE IF NOT EXISTS {this.schema}.operations_job_v1 (
                tenant text COLLATE "C" NOT NULL, run_id uuid NOT NULL, definition text COLLATE "C" NOT NULL,
                started_at timestamptz NOT NULL, tags text[] NOT NULL, born xid8 NOT NULL,
                PRIMARY KEY(tenant,run_id)
            );
            CREATE INDEX IF NOT EXISTS operations_job_start ON {this.schema}.operations_job_v1(tenant,started_at,run_id);
            CREATE INDEX IF NOT EXISTS operations_job_tags ON {this.schema}.operations_job_v1 USING gin(tags);
            """);
        await ddl.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Indexes a standalone job in its admission transaction. The host supplies the trusted job name.
    /// Search returns the invocation ID for use with the Operation view.</summary>
    public async Task DescribeJobAsync(NpgsqlTransaction transaction, string tenant, Guid invocationId, string definition,
        IReadOnlyList<string> tags, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(tags);
        if (!ValidText(tenant, 256) || !ValidText(definition, 240) || tags.Count > 14 ||
            tags.Any(tag => !ValidText(tag, 128) || !tag.StartsWith("app:", StringComparison.Ordinal)))
        {
            throw new ArgumentException("Expected a job name and up to 14 application tags.");
        }

        await using var command = new NpgsqlCommand($"""
            INSERT INTO {this.schema}.operations_job_v1 (tenant,run_id,definition,started_at,tags,born)
            SELECT tenant,invocation_id,$3,admitted_at,ARRAY['sys:definition='||$3,'sys:pool='||pool] || $4::text[],pg_current_xact_id()
            FROM bifrost_allocation.intent WHERE tenant=$1 AND invocation_id=$2 AND work_id IS NOT NULL AND admitted_at IS NOT NULL
            ON CONFLICT (tenant,run_id) DO UPDATE SET tags=excluded.tags
            WHERE operations_job_v1.tags=excluded.tags AND operations_job_v1.definition=excluded.definition
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(definition);
        command.Parameters.AddWithValue(tags.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray());
        if (await command.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("Missing admission or conflicting job metadata.");
        }
    }
}
