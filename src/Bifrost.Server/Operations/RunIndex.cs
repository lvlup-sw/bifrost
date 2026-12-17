using Npgsql;

namespace Bifrost.Server;

/// <summary>Optional versioned metadata index in the host's private Marten schema.</summary>
public sealed partial class OperationsStore
{
    private readonly NpgsqlDataSource source;
    private readonly string schema;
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
        this.source = source;
        this.key = cursorKey.ToArray();
    }

    /// <summary>Installs run history and indexes after Marten has created the run table. Existing completions have unknown completion time.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await this.source.OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using var install = new NpgsqlCommand($$"""
            LOCK TABLE {{this.schema}}.mt_doc_workflowrundocument IN SHARE ROW EXCLUSIVE MODE;
            CREATE TABLE IF NOT EXISTS {{this.schema}}.operations_run_v1 (
                tenant text COLLATE "C" NOT NULL, run_id uuid NOT NULL, definition text COLLATE "C" NOT NULL,
                started_at timestamptz NOT NULL, completed_at timestamptz, status text NOT NULL,
                origin text NOT NULL, source text, tags text[] NOT NULL, born xid8 NOT NULL, retired xid8,
                retired_at timestamptz, PRIMARY KEY(tenant,run_id,born)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS operations_current ON {{this.schema}}.operations_run_v1 (tenant,run_id) WHERE retired IS NULL;
            CREATE INDEX IF NOT EXISTS operations_start ON {{this.schema}}.operations_run_v1 (tenant,started_at,run_id);
            CREATE INDEX IF NOT EXISTS operations_end ON {{this.schema}}.operations_run_v1 (tenant,completed_at,run_id);
            CREATE INDEX IF NOT EXISTS operations_definition ON {{this.schema}}.operations_run_v1 (tenant,definition,status,started_at,run_id);
            CREATE INDEX IF NOT EXISTS operations_status ON {{this.schema}}.operations_run_v1 (tenant,status,started_at,run_id);
            CREATE INDEX IF NOT EXISTS operations_tags ON {{this.schema}}.operations_run_v1 USING gin(tags);
            CREATE INDEX IF NOT EXISTS operations_cleanup ON {{this.schema}}.operations_run_v1 (retired_at) WHERE retired_at IS NOT NULL;
            CREATE OR REPLACE FUNCTION {{this.schema}}.operations_project_v1(identity_id uuid, doc jsonb, historical boolean)
            RETURNS void LANGUAGE plpgsql AS $projection$
            DECLARE
              r jsonb := coalesce(doc->'Run',doc->'run');
              t text := coalesce(r->>'Tenant',r->>'tenant');
              name text := coalesce(r#>>'{Workflow,Name}',r#>>'{workflow,name}');
              stamp timestamptz := coalesce(doc#>>'{Inputs,CapturedAt}',doc#>>'{inputs,capturedAt}')::timestamptz;
              outcome text := coalesce(doc->>'TerminalOutcome',doc->>'terminalOutcome');
              state text := CASE outcome WHEN '5' THEN 'Success' WHEN '6' THEN 'Failure' WHEN '7' THEN 'Cancelled'
                    WHEN '8' THEN 'Superseded' WHEN '9' THEN 'ReviewRequired' ELSE coalesce(outcome,'Running') END;
              actor text := coalesce(doc->>'IngressActor',doc->>'ingressActor');
              previous {{this.schema}}.operations_run_v1%ROWTYPE;
              xid xid8 := pg_current_xact_id();
              finished timestamptz := CASE WHEN NOT historical AND outcome IS NOT NULL THEN statement_timestamp() END;
            BEGIN
              SELECT * INTO previous FROM {{this.schema}}.operations_run_v1 WHERE tenant=t AND run_id=identity_id AND retired IS NULL;
              IF FOUND THEN
                IF previous.status=state THEN RETURN; END IF;
                IF previous.born=xid THEN
                  UPDATE {{this.schema}}.operations_run_v1 SET status=state,completed_at=finished
                    WHERE tenant=t AND run_id=identity_id AND born=xid;
                  RETURN;
                END IF;
                UPDATE {{this.schema}}.operations_run_v1 SET retired=xid,retired_at=clock_timestamp()
                  WHERE tenant=t AND run_id=identity_id AND retired IS NULL;
              ELSIF actor LIKE 'schedule:%' AND coalesce(r->>'Scope',r->>'scope') LIKE 'schedule-%'
                    AND coalesce(doc->'ProducerOrigin',doc->'producerOrigin') IS NOT NULL THEN
                previous.origin := 'Schedule';
                previous.source := substring(actor from 10);
              END IF;
              INSERT INTO {{this.schema}}.operations_run_v1(tenant,run_id,definition,started_at,completed_at,status,origin,source,tags,born)
                VALUES(t,identity_id,name,stamp,finished,state,coalesce(previous.origin,'Unknown'),previous.source,
                    coalesce(previous.tags,ARRAY['sys:definition='||name]),xid);
            END
            $projection$;
            CREATE OR REPLACE FUNCTION {{this.schema}}.operations_capture_v1() RETURNS trigger LANGUAGE plpgsql AS $capture$
            BEGIN
              IF TG_OP='DELETE' THEN
                UPDATE {{this.schema}}.operations_run_v1 SET retired=pg_current_xact_id(),retired_at=clock_timestamp()
                  WHERE tenant=coalesce(OLD.data#>>'{Run,Tenant}',OLD.data#>>'{run,tenant}') AND run_id=OLD.id AND retired IS NULL;
              ELSIF TG_OP='INSERT' OR coalesce(NEW.data->'TerminalOutcome',NEW.data->'terminalOutcome')
                  IS DISTINCT FROM coalesce(OLD.data->'TerminalOutcome',OLD.data->'terminalOutcome') THEN
                PERFORM {{this.schema}}.operations_project_v1(NEW.id, NEW.data, false);
              END IF;
              RETURN NULL;
            END
            $capture$;
            CREATE OR REPLACE TRIGGER operations_capture_v1 AFTER INSERT OR UPDATE OR DELETE
                ON {{this.schema}}.mt_doc_workflowrundocument FOR EACH ROW EXECUTE FUNCTION {{this.schema}}.operations_capture_v1();
            SELECT {{this.schema}}.operations_project_v1(d.id,d.data,true)
                FROM {{this.schema}}.mt_doc_workflowrundocument d
                WHERE NOT EXISTS (SELECT FROM {{this.schema}}.operations_run_v1 i WHERE i.run_id=d.id AND i.retired IS NULL);
            """, connection, tx);
        await install.ExecuteNonQueryAsync(cancellationToken);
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

        await using var update = new NpgsqlCommand($"""
            UPDATE {this.schema}.operations_run_v1 SET origin=$3,source=$4,tags=tags || $5
            WHERE tenant=$1 AND run_id=$2 AND born=pg_current_xact_id() AND retired IS NULL AND origin='Unknown'
            """, transaction.Connection, transaction);
        update.Parameters.AddWithValue(tenant);
        update.Parameters.AddWithValue(runId);
        update.Parameters.AddWithValue(origin);
        update.Parameters.AddWithValue(sourceName);
        update.Parameters.AddWithValue(tags.Distinct(StringComparer.Ordinal).ToArray());
        if (await update.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("No unclassified start in this transaction.");
        }
    }

    private static bool ValidText(string? value, int max) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= max && !value.Any(char.IsControl);
}
