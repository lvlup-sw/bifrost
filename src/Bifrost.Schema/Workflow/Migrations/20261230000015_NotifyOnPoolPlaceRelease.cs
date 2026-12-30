// =============================================================================
// <copyright file="20261230000015_NotifyOnPoolPlaceRelease.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Installs a statement-level <c>AFTER DELETE</c> trigger on <c>bifrost_server.workflow_slot</c> that emits a
/// conditional <c>bifrost_pool_wake</c> notification on <c>__pool_place:&lt;pool&gt;</c> only when runnable rows are
/// waiting in <c>bifrost_server.workflow_queue</c> (#728).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000015_NotifyOnPoolPlaceRelease")]
internal sealed class NotifyOnPoolPlaceRelease : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_server.notify_pool_place_release_v1()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $kernel$
            BEGIN
                PERFORM pg_notify('bifrost_pool_wake', '__pool_place:' || d.pool)
                FROM (
                    SELECT DISTINCT del.pool
                    FROM deleted AS del
                ) AS d
                WHERE EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_queue AS wq
                        WHERE wq.pool = d.pool
                          AND wq.not_before IS NULL
                          AND wq.queue_kind IN (0, 1, 3)
                    )
                   OR EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_queue AS wq
                        WHERE wq.pool = d.pool
                          AND wq.not_before IS NOT NULL
                          AND wq.not_before <= clock_timestamp()
                          AND wq.queue_kind IN (0, 1, 3)
                    );
                RETURN NULL;
            END
            $kernel$;

            CREATE TRIGGER workflow_slot_notify_place_release
                AFTER DELETE ON bifrost_server.workflow_slot
                REFERENCING OLD TABLE AS deleted
                FOR EACH STATEMENT
                EXECUTE FUNCTION bifrost_server.notify_pool_place_release_v1();
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
