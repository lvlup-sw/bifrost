using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

[DbContext(typeof(EffectsContext))]
[Migration("20261215000008_SharedCommands")]
internal sealed class SharedCommands : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_effects.shared_command (
                tenant text COLLATE "C" NOT NULL,
                queue text COLLATE "C" NOT NULL,
                business_key text COLLATE "C" NOT NULL,
                command_id uuid NOT NULL UNIQUE,
                partition_key text NOT NULL,
                deployment text NOT NULL,
                request_digest bytea NOT NULL CHECK (octet_length(request_digest) = 32),
                attempt_limit integer NOT NULL CHECK (attempt_limit > 0),
                attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND attempt_limit),
                retention interval NOT NULL CHECK (retention > interval '0'),
                status text NOT NULL DEFAULT 'ready' CHECK (status IN ('ready','sending','review','succeeded','failed')),
                owner uuid,
                lease_until timestamptz,
                eligible_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                expires_at timestamptz,
                revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
                PRIMARY KEY (tenant, queue, business_key),
                UNIQUE (tenant, command_id),
                CHECK ((status = 'sending') = (owner IS NOT NULL)),
                CHECK ((status = 'sending') = (lease_until IS NOT NULL)),
                CHECK ((status IN ('succeeded','failed')) = (expires_at IS NOT NULL))
            );
            CREATE INDEX shared_command_expiry ON bifrost_effects.shared_command (tenant, expires_at, command_id)
                WHERE expires_at IS NOT NULL;
            CREATE TABLE bifrost_effects.shared_result (
                tenant text COLLATE "C" NOT NULL,
                command_id uuid NOT NULL,
                digest bytea NOT NULL CHECK (octet_length(digest) = 32),
                payload bytea NOT NULL CHECK (sha256(payload) = digest),
                PRIMARY KEY (tenant, command_id),
                FOREIGN KEY (tenant, command_id) REFERENCES bifrost_effects.shared_command (tenant, command_id) ON DELETE CASCADE
            );
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 8, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
