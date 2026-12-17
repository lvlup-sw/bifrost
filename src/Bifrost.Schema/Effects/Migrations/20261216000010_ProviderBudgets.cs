using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261216000010_ProviderBudgets")]
internal sealed class ProviderBudgets : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_effects.provider_authority (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid()
            );
            INSERT INTO bifrost_effects.provider_authority DEFAULT VALUES;
            CREATE TABLE bifrost_effects.provider_budget (
                resource text COLLATE "C" PRIMARY KEY,
                starts_per_second numeric NOT NULL CHECK (starts_per_second > 0),
                burst integer NOT NULL CHECK (burst > 0),
                maximum_concurrent integer NOT NULL CHECK (maximum_concurrent > 0),
                reserved integer NOT NULL CHECK (reserved >= 0 AND reserved < least(maximum_concurrent,burst)),
                tokens numeric NOT NULL CHECK (tokens BETWEEN 0 AND burst),
                refilled_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                cooldown_until timestamptz
            );
            ALTER TABLE bifrost_effects.shared_command
                ADD COLUMN provider_authority uuid REFERENCES bifrost_effects.provider_authority(id),
                ADD COLUMN provider_keys text[] COLLATE "C",
                ADD COLUMN interactive boolean NOT NULL DEFAULT false,
                ADD COLUMN wait_reason text,
                ADD COLUMN granted_at timestamptz,
                ADD CONSTRAINT provider_bound CHECK (
                    (provider_keys IS NULL AND provider_authority IS NULL AND NOT interactive) OR
                    (provider_keys IS NOT NULL AND provider_authority IS NOT NULL AND cardinality(provider_keys) BETWEEN 1 AND 16));
            CREATE INDEX provider_occupied ON bifrost_effects.shared_command USING gin (provider_keys)
                WHERE provider_keys IS NOT NULL AND status IN ('sending','review');
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 10, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
