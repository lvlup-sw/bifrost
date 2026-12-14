// =============================================================================
// <copyright file="20261204000040_ReuseHandoffScopes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>Reuse scope and generation from each matched Relaxed completion.</summary>
/// <remarks>
/// The first intent lookup already identifies the work and lease. Both handoff paths can
/// use that row to form the distinct scope set. The ordered generation locks decide which
/// scopes are still current, and the locked intent must still match one of those fences.
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000040_ReuseHandoffScopes")]
internal sealed class ReuseHandoffScopes : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            DO $migration$
            DECLARE
                body text := pg_get_functiondef('bifrost_allocation.handoff_relaxed_shard_batch'::regproc);
                fields text := 'a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,';
                scopes text := 'SELECT DISTINCT i\.tenant, i\.scope, i\.generation\s+FROM comp_inputs AS a\s+'
                    'JOIN bifrost_allocation\.intent AS i ON i\.tenant = a\.tenant AND i\.work_id = a\.work_id';
                early_read text := 'JOIN bifrost_allocation\.generation AS g\s+'
                    'ON g\.tenant = i\.tenant AND g\.scope = i\.scope AND g\.generation = i\.generation\s+WHERE a\.lid <>';
            BEGIN
                IF regexp_count(body, fields, 1, 'q') <> 2
                   OR regexp_count(body, scopes) <> 2
                   OR regexp_count(body, early_read) <> 2
                   OR regexp_count(body, 'ORDER BY g\.tenant, g\.scope\s+FOR SHARE OF g\s*\)') <> 2
                   OR regexp_count(body, 'JOIN comp_fences AS g ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation', 1, 'q') <> 2 THEN
                    RAISE EXCEPTION 'Unexpected Relaxed handoff completion or generation fence';
                END IF;

                body := replace(body, fields, fields || ' i.scope, i.generation,');
                body := regexp_replace(body, scopes, 'SELECT DISTINCT a.tenant, a.scope, a.generation FROM comp_inputs AS a', 'g');
                EXECUTE regexp_replace(body, early_read, 'WHERE a.lid <>', 'g');
            END
            $migration$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 40,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
