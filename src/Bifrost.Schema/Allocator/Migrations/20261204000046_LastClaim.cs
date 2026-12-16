using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000046_LastClaim")]
internal sealed class LastClaim : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.intent ADD COLUMN last_claim_at timestamptz, ADD COLUMN last_claim_replica text;
            CREATE FUNCTION bifrost_allocation.capture_claim() RETURNS trigger LANGUAGE plpgsql AS $claim$
            BEGIN
                IF TG_OP = 'INSERT' OR OLD.lease_id IS DISTINCT FROM NEW.lease_id THEN
                    NEW.last_claim_at := clock_timestamp();
                    NEW.last_claim_replica := nullif(current_setting('application_name'),'');
                END IF;
                RETURN NEW;
            END
            $claim$;
            CREATE TRIGGER capture_claim BEFORE INSERT OR UPDATE OF lease_id ON bifrost_allocation.intent
                FOR EACH ROW WHEN (NEW.lease_id IS NOT NULL) EXECUTE FUNCTION bifrost_allocation.capture_claim();
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 46, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
