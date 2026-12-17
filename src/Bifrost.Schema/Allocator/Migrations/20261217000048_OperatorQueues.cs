using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261217000048_OperatorQueues")]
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
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 48, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
