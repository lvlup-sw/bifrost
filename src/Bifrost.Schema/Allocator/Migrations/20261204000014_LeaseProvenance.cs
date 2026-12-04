using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000014_LeaseProvenance")]
internal sealed class LeaseProvenance : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            -- Existing rows may have been claimed before attempt history was installed.
            ALTER TABLE strategos_allocation.intent ADD COLUMN ever_leased boolean;
            ALTER TABLE strategos_allocation.intent ALTER COLUMN ever_leased SET DEFAULT false;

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

            INSERT INTO strategos_allocation.migration(version) VALUES (14);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
