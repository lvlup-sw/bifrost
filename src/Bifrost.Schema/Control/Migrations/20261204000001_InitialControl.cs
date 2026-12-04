using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Control.Migrations;

[DbContext(typeof(ControlContext))]
[Migration("20261204000001_InitialControl")]
internal sealed class InitialControl : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE SCHEMA IF NOT EXISTS strategos_recovery_control;
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.installation (
                installation text PRIMARY KEY,
                workload_system text NOT NULL,
                epoch bigint NOT NULL CHECK (epoch > 0),
                phase smallint NOT NULL CHECK (phase BETWEEN 0 AND 2)
            );
            LOCK TABLE strategos_recovery_control.installation IN EXCLUSIVE MODE;
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.fence (
                installation text NOT NULL REFERENCES strategos_recovery_control.installation,
                epoch bigint NOT NULL,
                evidence_id text NOT NULL,
                restore_point_id text NOT NULL,
                restored_through timestamptz NOT NULL,
                fenced_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (installation, epoch),
                UNIQUE (installation, evidence_id)
            );
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.scope (
                installation text NOT NULL REFERENCES strategos_recovery_control.installation,
                epoch bigint NOT NULL,
                tenant text NOT NULL,
                scope text NOT NULL,
                evidence_id text NOT NULL,
                report jsonb NOT NULL,
                cleared boolean NOT NULL,
                observed_through timestamptz NOT NULL,
                PRIMARY KEY (installation, epoch, tenant, scope)
            );
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.scope_observation (
                installation text NOT NULL REFERENCES strategos_recovery_control.installation,
                epoch bigint NOT NULL,
                tenant text NOT NULL,
                scope text NOT NULL,
                evidence_id text NOT NULL,
                report jsonb NOT NULL,
                PRIMARY KEY (installation, epoch, tenant, scope, evidence_id)
            );
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.permit (
                id uuid PRIMARY KEY,
                installation text NOT NULL REFERENCES strategos_recovery_control.installation,
                epoch bigint NOT NULL,
                tenant text,
                scope text,
                operation_id uuid NOT NULL,
                mutation smallint NOT NULL CHECK (mutation BETWEEN 0 AND 4),
                disposition smallint NOT NULL DEFAULT 0 CHECK (disposition BETWEEN 0 AND 3),
                started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                resolved_at timestamptz,
                CHECK ((tenant IS NULL) = (scope IS NULL))
            );
            CREATE INDEX IF NOT EXISTS ix_strategos_recovery_unsettled
                ON strategos_recovery_control.permit (installation, epoch, disposition)
                WHERE disposition IN (0,3);
            ALTER TABLE strategos_recovery_control.permit
                ADD COLUMN IF NOT EXISTS workload_receipt boolean NOT NULL DEFAULT false;
            CREATE INDEX IF NOT EXISTS ix_strategos_recovery_rewind
                ON strategos_recovery_control.permit (installation, tenant, scope, epoch)
                WHERE disposition IN (0,1,3);
            CREATE TABLE IF NOT EXISTS strategos_recovery_control.effect_send (
                installation text NOT NULL REFERENCES strategos_recovery_control.installation,
                epoch bigint NOT NULL,
                tenant text NOT NULL,
                scope text NOT NULL,
                effect_id uuid NOT NULL,
                operation_id uuid NOT NULL,
                work_id uuid NOT NULL,
                destination text NOT NULL,
                payload_digest text NOT NULL,
                first_send_at timestamptz NOT NULL,
                replay_until timestamptz NOT NULL,
                send_revision bigint NOT NULL CHECK (send_revision > 0),
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (installation, effect_id, send_revision)
            );
            CREATE INDEX IF NOT EXISTS ix_strategos_recovery_effect_send_scope
                ON strategos_recovery_control.effect_send (installation, tenant, scope, epoch);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
