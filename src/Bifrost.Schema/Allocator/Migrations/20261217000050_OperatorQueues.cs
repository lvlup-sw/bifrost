using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

// Adds operator queues and the optional run index of an enrolled service. The index follows run records in
// bifrost_allocation.coordinator_record, which hold the runs of hosts that set UseWorkflowKernel = false.
// Services that never enroll write no index rows.
[DbContext(typeof(AllocatorContext))]
[Migration("20261217000050_OperatorQueues")]
internal sealed class OperatorQueues : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_allocation.operator_queue (
                pool text COLLATE "C" PRIMARY KEY, tenant text COLLATE "C" NOT NULL,
                deployment text COLLATE "C" NOT NULL, environment uuid NOT NULL UNIQUE,
                label text COLLATE "C" NOT NULL, development boolean NOT NULL,
                paused boolean NOT NULL DEFAULT false, revision integer NOT NULL DEFAULT 1,
                UNIQUE (deployment, tenant, label)
            );
            CREATE FUNCTION bifrost_allocation.allow_grant(queue text) RETURNS boolean
            LANGUAGE plpgsql VOLATILE AS $$
            DECLARE stopped boolean;
            BEGIN
                SELECT paused INTO stopped FROM bifrost_allocation.operator_queue WHERE pool=queue FOR SHARE;
                RETURN NOT coalesce(stopped,false);
            END $$;
            CREATE FUNCTION bifrost_allocation.check_operator_owner() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT FROM bifrost_allocation.operator_queue WHERE pool=NEW.pool AND tenant<>NEW.tenant) THEN
                    RAISE EXCEPTION 'Operator queue is dedicated' USING ERRCODE='23514';
                END IF;
                IF NEW.lease_id IS NOT NULL AND NOT bifrost_allocation.allow_grant(NEW.pool) THEN
                    RAISE EXCEPTION 'Operator queue is paused' USING ERRCODE='55P03';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER operator_owner BEFORE INSERT OR UPDATE OF tenant,pool ON bifrost_allocation.intent
                FOR EACH ROW EXECUTE FUNCTION bifrost_allocation.check_operator_owner();
            CREATE FUNCTION bifrost_allocation.guard_grant() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                IF NOT bifrost_allocation.allow_grant(NEW.pool) THEN
                    RAISE EXCEPTION 'Operator queue is paused' USING ERRCODE='55P03';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER operator_grant BEFORE UPDATE OF lease_id ON bifrost_allocation.intent
                FOR EACH ROW WHEN (NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id)
                EXECUTE FUNCTION bifrost_allocation.guard_grant();
            """);

        migrationBuilder.Sql("""
            CREATE TABLE bifrost_allocation.operations_index (
                service_schema text COLLATE "C" PRIMARY KEY,
                installed_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );
            CREATE TABLE bifrost_allocation.operations_run (
                service_schema text COLLATE "C" NOT NULL, tenant text COLLATE "C" NOT NULL, run_id uuid NOT NULL,
                definition text COLLATE "C" NOT NULL, started_at timestamptz NOT NULL, completed_at timestamptz,
                status text NOT NULL, origin text NOT NULL, source text, tags text[] NOT NULL, born xid8 NOT NULL,
                retired xid8, retired_at timestamptz, PRIMARY KEY(service_schema,tenant,run_id,born)
            );
            CREATE UNIQUE INDEX operations_run_current ON bifrost_allocation.operations_run (service_schema,tenant,run_id)
                WHERE retired IS NULL;
            CREATE INDEX operations_run_start ON bifrost_allocation.operations_run (service_schema,tenant,started_at,run_id);
            CREATE INDEX operations_run_end ON bifrost_allocation.operations_run (service_schema,tenant,completed_at,run_id);
            CREATE INDEX operations_run_definition ON bifrost_allocation.operations_run
                (service_schema,tenant,definition,status,started_at,run_id);
            CREATE INDEX operations_run_status ON bifrost_allocation.operations_run (service_schema,tenant,status,started_at,run_id);
            CREATE INDEX operations_run_tags ON bifrost_allocation.operations_run USING gin(tags);
            CREATE INDEX operations_run_cleanup ON bifrost_allocation.operations_run (retired_at) WHERE retired_at IS NOT NULL;
            CREATE FUNCTION bifrost_allocation.project_operations_run(service text, identity_id uuid, doc jsonb, historical boolean)
            RETURNS void LANGUAGE plpgsql AS $projection$
            DECLARE
              r jsonb := doc->'Run';
              t text := r->>'Tenant';
              name text := r#>>'{Workflow,Name}';
              stamp timestamptz := (doc#>>'{Inputs,CapturedAt}')::timestamptz;
              outcome text := doc->>'TerminalOutcome';
              state text := CASE outcome WHEN '5' THEN 'Success' WHEN '6' THEN 'Failure' WHEN '7' THEN 'Cancelled'
                    WHEN '8' THEN 'Superseded' WHEN '9' THEN 'ReviewRequired' ELSE coalesce(outcome,'Running') END;
              actor text := doc->>'IngressActor';
              previous bifrost_allocation.operations_run%ROWTYPE;
              xid xid8 := pg_current_xact_id();
              finished timestamptz := CASE WHEN NOT historical AND outcome IS NOT NULL THEN statement_timestamp() END;
            BEGIN
              SELECT * INTO previous FROM bifrost_allocation.operations_run
                WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              IF FOUND THEN
                IF previous.status=state THEN RETURN; END IF;
                IF previous.born=xid THEN
                  UPDATE bifrost_allocation.operations_run SET status=state,completed_at=finished
                    WHERE service_schema=service AND tenant=t AND run_id=identity_id AND born=xid;
                  RETURN;
                END IF;
                UPDATE bifrost_allocation.operations_run SET retired=xid,retired_at=clock_timestamp()
                  WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              ELSIF actor LIKE 'schedule:%' AND r->>'Scope' LIKE 'schedule-%' AND doc->'ProducerOrigin' IS NOT NULL THEN
                previous.origin := 'Schedule';
                previous.source := substring(actor from 10);
              END IF;
              INSERT INTO bifrost_allocation.operations_run
                    (service_schema,tenant,run_id,definition,started_at,completed_at,status,origin,source,tags,born)
                VALUES(service,t,identity_id,name,stamp,finished,state,coalesce(previous.origin,'Unknown'),previous.source,
                    coalesce(previous.tags,ARRAY['sys:definition='||name]),xid);
            END
            $projection$;
            CREATE FUNCTION bifrost_allocation.capture_operations_run() RETURNS trigger LANGUAGE plpgsql AS $capture$
            BEGIN
              IF TG_OP='DELETE' THEN
                UPDATE bifrost_allocation.operations_run SET retired=pg_current_xact_id(),retired_at=clock_timestamp()
                  WHERE service_schema=OLD.service_schema AND tenant=OLD.payload#>>'{Run,Tenant}' AND run_id=OLD.run_id
                    AND retired IS NULL;
              ELSIF (TG_OP='INSERT' OR NEW.payload->'TerminalOutcome' IS DISTINCT FROM OLD.payload->'TerminalOutcome')
                  AND EXISTS (SELECT FROM bifrost_allocation.operations_index WHERE service_schema=NEW.service_schema) THEN
                PERFORM bifrost_allocation.project_operations_run(NEW.service_schema, NEW.run_id, NEW.payload, false);
              END IF;
              RETURN NULL;
            END
            $capture$;
            CREATE TRIGGER operations_run_written AFTER INSERT OR UPDATE ON bifrost_allocation.coordinator_record
                FOR EACH ROW WHEN (NEW.record_kind = 'run') EXECUTE FUNCTION bifrost_allocation.capture_operations_run();
            CREATE TRIGGER operations_run_removed AFTER DELETE ON bifrost_allocation.coordinator_record
                FOR EACH ROW WHEN (OLD.record_kind = 'run') EXECUTE FUNCTION bifrost_allocation.capture_operations_run();
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 50, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
