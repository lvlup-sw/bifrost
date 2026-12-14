// =============================================================================
// <copyright file="20261204000039_NewShardRecoveryRows.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>Insert a new shard recovery row without a speculative insert and confirmation.</summary>
/// <remarks>
/// The fast branch joins every old and new intent. A completion clears dispatch_shard, so each
/// remaining shard entry comes from an intent with no previous work ID. The intent key already
/// enforces uniqueness of tenant and work ID. A conflicting recovery entry would point at the
/// wrong invocation and must abort the claim. Keep the general path for retries and moves.
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000039_NewShardRecoveryRows")]
internal sealed class NewShardRecoveryRows : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            DO $migration$
            DECLARE
                body text := pg_get_functiondef('bifrost_allocation.log_admitted_work()'::regprocedure);
                pattern text := 'SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE dispatch_shard IS NOT NULL\s+ON CONFLICT \(pool, tenant, work_id\) DO NOTHING;';
            BEGIN
                IF regexp_count(body, pattern) <> 1 OR strpos(body, 'o.work_id IS NULL AND n.outcome_kind IS NULL') = 0 THEN
                    RAISE EXCEPTION 'Unexpected 0038 shard recovery branch';
                END IF;
                EXECUTE regexp_replace(body, pattern,
                    'SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE dispatch_shard IS NOT NULL;');
            END
            $migration$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 39,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
