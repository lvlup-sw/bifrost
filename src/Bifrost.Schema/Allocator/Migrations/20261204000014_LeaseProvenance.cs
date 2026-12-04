using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000014_LeaseProvenance")]
internal sealed class LeaseProvenance : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<bool>(
            name: "ever_leased", schema: "strategos_allocation", table: "intent",
            type: "boolean", nullable: true);

        // Leave historical lease provenance unknown and set the default only for new rows.
        migrationBuilder.AlterColumn<bool>(
            name: "ever_leased", schema: "strategos_allocation", table: "intent", type: "boolean", nullable: true,
            defaultValue: false, oldClrType: typeof(bool), oldType: "boolean", oldNullable: true);

        migrationBuilder.Sql("""
            CREATE FUNCTION strategos_allocation.remember_lease() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.lease_id IS NOT NULL THEN
                    NEW.ever_leased := true;
                ELSIF TG_OP = 'UPDATE' THEN
                    NEW.ever_leased := OLD.ever_leased;
                END IF;
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER remember_lease BEFORE INSERT OR UPDATE OF lease_id, ever_leased ON strategos_allocation.intent
                FOR EACH ROW EXECUTE FUNCTION strategos_allocation.remember_lease();
            """);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 14, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
