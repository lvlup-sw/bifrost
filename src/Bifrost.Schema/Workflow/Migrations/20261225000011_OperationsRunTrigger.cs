// =============================================================================
// <copyright file="20261225000011_OperationsRunTrigger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Installs the operations run index trigger on <c>bifrost_server.workflow_run</c> so enrolled services project
/// workflow runs directly into <c>bifrost_allocation.operations_run</c> without <c>coordinator_record</c> (#663).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261225000011_OperationsRunTrigger")]
internal sealed class OperationsRunTrigger : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_server.capture_operations_workflow_run() RETURNS trigger
            LANGUAGE plpgsql AS $capture$
            BEGIN
              IF TG_OP = 'DELETE' THEN
                UPDATE bifrost_allocation.operations_run
                  SET retired = pg_current_xact_id(), retired_at = clock_timestamp()
                  WHERE service_schema = OLD.service_schema
                    AND tenant = OLD.tenant
                    AND run_id = OLD.run_id
                    AND retired IS NULL;
              ELSE
                IF TG_OP = 'UPDATE' AND NEW.run_id IS DISTINCT FROM OLD.run_id THEN
                  UPDATE bifrost_allocation.operations_run
                    SET retired = pg_current_xact_id(), retired_at = clock_timestamp()
                    WHERE service_schema = OLD.service_schema
                      AND tenant = OLD.tenant
                      AND run_id = OLD.run_id
                      AND retired IS NULL;
                END IF;
                IF (TG_OP = 'INSERT' OR NEW.status IS DISTINCT FROM OLD.status OR NEW.run_id IS DISTINCT FROM OLD.run_id)
                    AND EXISTS (SELECT FROM bifrost_allocation.operations_index WHERE service_schema = NEW.service_schema) THEN
                  PERFORM bifrost_allocation.project_operations_workflow_run(
                    NEW.service_schema, NEW.tenant, NEW.run_id, NEW.workflow_name, NEW.scope,
                    NEW.started_at, NEW.status, NEW.operation_key, NEW.run_origin, false);
                END IF;
              END IF;
              RETURN NULL;
            END
            $capture$;

            CREATE TRIGGER operations_workflow_run_written
                AFTER INSERT OR UPDATE ON bifrost_server.workflow_run
                FOR EACH ROW EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();

            CREATE TRIGGER operations_workflow_run_removed
                AFTER DELETE ON bifrost_server.workflow_run
                FOR EACH ROW EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
