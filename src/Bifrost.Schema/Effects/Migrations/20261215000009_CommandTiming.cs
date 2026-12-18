using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261215000009_CommandTiming")]
internal sealed class CommandTiming : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_effects.shared_command
                ADD COLUMN policy_revision bigint NOT NULL DEFAULT 0 CHECK (policy_revision >= 0),
                ADD COLUMN initial_delay interval NOT NULL DEFAULT interval '0',
                ADD COLUMN maximum_delay interval NOT NULL DEFAULT interval '0',
                ADD COLUMN latest_start timestamptz,
                ADD COLUMN execution_cutoff timestamptz,
                ADD COLUMN stop_reason text CHECK (stop_reason IN ('expired','exhausted','permanent','cancelled')),
                ADD CONSTRAINT command_backoff CHECK (
                    maximum_delay >= initial_delay AND
                    ((policy_revision = 0 AND maximum_delay = interval '0' AND initial_delay = interval '0')
                    OR (policy_revision > 0 AND initial_delay > interval '0'))),
                ADD CONSTRAINT command_stop_reason CHECK (stop_reason IS NULL OR status='failed');
            CREATE INDEX shared_command_due ON bifrost_effects.shared_command (tenant, queue, eligible_at, command_id)
                WHERE status='ready';
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 9, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
