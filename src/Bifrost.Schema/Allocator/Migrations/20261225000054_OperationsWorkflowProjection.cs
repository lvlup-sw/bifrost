// =============================================================================
// <copyright file="20261225000054_OperationsWorkflowProjection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Projects kernel runs into the operations index. Keep the coordinator projection until its callers have retired.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261225000054_OperationsWorkflowProjection")]
internal sealed class OperationsWorkflowProjection : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.project_operations_workflow_run(
                service text,
                t text,
                identity_id uuid,
                name text,
                scope_value text,
                started timestamptz,
                run_status text,
                op_key text,
                run_origin jsonb,
                historical boolean)
            RETURNS void LANGUAGE plpgsql AS $projection$
            DECLARE
              stamp timestamptz := coalesce((run_origin->>'c')::timestamptz, started);
              state text := CASE run_status
                WHEN 'Succeeded' THEN 'Success'
                WHEN 'Failed' THEN 'Failure'
                WHEN 'Cancelled' THEN 'Cancelled'
                WHEN 'Stopped' THEN 'Cancelled'
                WHEN 'Superseded' THEN 'Superseded'
                WHEN 'ReviewRequired' THEN 'ReviewRequired'
                WHEN 'TimedOut' THEN 'TimedOut'
                WHEN 'Rejected' THEN 'Rejected'
                ELSE 'Running'
              END;
              is_terminal boolean := state <> 'Running';
              actor text := run_origin->>'a';
              previous bifrost_allocation.operations_run%ROWTYPE;
              xid xid8 := pg_current_xact_id();
              finished timestamptz := CASE WHEN NOT historical AND is_terminal THEN statement_timestamp() END;
            BEGIN
              SELECT * INTO previous FROM bifrost_allocation.operations_run
                WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              IF FOUND THEN
                IF previous.status=state THEN RETURN; END IF;
                IF previous.born=xid THEN
                  UPDATE bifrost_allocation.operations_run SET status=state,completed_at=finished
                    WHERE service_schema=service AND tenant=t AND run_id=identity_id AND born=xid;
                  RETURN;
                END IF;
                UPDATE bifrost_allocation.operations_run SET retired=xid,retired_at=clock_timestamp()
                  WHERE service_schema=service AND tenant=t AND run_id=identity_id AND retired IS NULL;
              ELSIF actor LIKE 'schedule:%' AND scope_value LIKE 'schedule-%'
                  AND op_key IS NOT NULL AND run_origin->>'s' IS NOT NULL THEN
                previous.origin := 'Schedule';
                previous.source := substring(actor from 10);
              END IF;
              INSERT INTO bifrost_allocation.operations_run
                    (service_schema,tenant,run_id,definition,started_at,completed_at,status,origin,source,tags,born)
                VALUES(service,t,identity_id,name,stamp,finished,state,coalesce(previous.origin,'Unknown'),previous.source,
                    coalesce(previous.tags,ARRAY['sys:definition='||name]),xid);
            END
            $projection$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 54,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
