// =============================================================================
// <copyright file="20261204000038_HeapLocalCompletions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>Reserve room for all three intent versions and skip counter work for inline terminal batches.</summary>
/// <remarks>
/// A concurrent reader can keep the pending tuple visible through grant and completion.
/// Restore the page budget from 0032 for new writes. Existing pages need no table rewrite.
/// A batch of inline successes starts without any work IDs and ends with only terminal
/// unsharded fast claims. Neither side holds a pool place, so even the counter comparison
/// join is unnecessary. Move the existing guard intact, keeping the kernel gate first.
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000038_HeapLocalCompletions")]
internal sealed class HeapLocalCompletions : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.intent SET (fillfactor = 28);

            DO $migration$
            DECLARE
                body text := pg_get_functiondef('bifrost_allocation.log_admitted_work()'::regprocedure);
                counters integer := strpos(body, 'IF NOT kernel_counts AND EXISTS (');
                inline_guard integer := strpos(body, '-- Inline success has no intermediate open lease');
                fast_batch integer := strpos(body, '-- A fast batch contains only new leases');
            BEGIN
                IF counters = 0 OR inline_guard <= counters OR fast_batch <= inline_guard THEN
                    RAISE EXCEPTION 'Unexpected 0037 admission trigger layout';
                END IF;
                EXECUTE left(body, counters - 1)
                     || substr(body, inline_guard, fast_batch - inline_guard)
                     || substr(body, counters, inline_guard - counters)
                     || substr(body, fast_batch);
            END
            $migration$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 38,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
