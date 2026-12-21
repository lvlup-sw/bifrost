using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

// Operator queues and the optional index populated by the workflow store.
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
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 50, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
