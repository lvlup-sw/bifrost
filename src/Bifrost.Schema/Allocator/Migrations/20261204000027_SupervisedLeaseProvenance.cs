using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Records whether every lease of an intent came from the attempt supervisor.
/// </summary>
/// <remarks>
/// Only the supervisor records launches, so a stop can prove that claimed work never ran only when the supervisor granted
/// every lease. A single supervisor claim writes its lease ID to <c>supervised_lease</c> in the statement that grants the
/// lease. The supervisor's batch grant sets the transaction-local setting <c>bifrost.supervised_claim</c>, and the trigger
/// then records each lease that the batch writes as supervised. The trigger marks <c>foreign_leased</c> for any other
/// lease or fast lease, and the mark never clears. New rows start
/// with <c>false</c>. Existing rows stay <c>NULL</c>, because their lease history is unknown.
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000027_SupervisedLeaseProvenance")]
internal sealed class SupervisedLeaseProvenance : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<Guid>(
            name: "supervised_lease", schema: "bifrost_allocation", table: "intent",
            type: "uuid", nullable: true);

        migrationBuilder.AddColumn<bool>(
            name: "foreign_leased", schema: "bifrost_allocation", table: "intent",
            type: "boolean", nullable: true);

        migrationBuilder.AlterColumn<bool>(
            name: "foreign_leased", schema: "bifrost_allocation", table: "intent", type: "boolean", nullable: true,
            defaultValue: false, oldClrType: typeof(bool), oldType: "boolean", oldNullable: true);

        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.remember_foreign_lease() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE
                supervised boolean := coalesce(current_setting('bifrost.supervised_claim', true), '') = 'on';
                fresh_lease boolean;
                fresh_fast boolean;
            BEGIN
                IF TG_OP = 'UPDATE' THEN
                    NEW.foreign_leased := OLD.foreign_leased;
                    fresh_lease := NEW.lease_id IS NOT NULL AND NEW.lease_id IS DISTINCT FROM OLD.lease_id;
                    fresh_fast := NEW.fast_lease_id IS NOT NULL AND NEW.fast_lease_id IS DISTINCT FROM OLD.fast_lease_id;
                ELSE
                    NEW.foreign_leased := false;
                    fresh_lease := NEW.lease_id IS NOT NULL;
                    fresh_fast := NEW.fast_lease_id IS NOT NULL;
                END IF;
                IF supervised AND fresh_lease THEN
                    NEW.supervised_lease := NEW.lease_id;
                ELSIF supervised AND fresh_fast THEN
                    NEW.supervised_lease := NEW.fast_lease_id;
                END IF;
                IF fresh_lease AND NEW.lease_id IS DISTINCT FROM NEW.supervised_lease THEN
                    NEW.foreign_leased := true;
                END IF;
                IF fresh_fast AND NEW.fast_lease_id IS DISTINCT FROM NEW.supervised_lease THEN
                    NEW.foreign_leased := true;
                END IF;
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER remember_foreign_lease
                BEFORE INSERT OR UPDATE OF lease_id, fast_lease_id, supervised_lease, foreign_leased ON bifrost_allocation.intent
                FOR EACH ROW EXECUTE FUNCTION bifrost_allocation.remember_foreign_lease();
            """);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 27, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
