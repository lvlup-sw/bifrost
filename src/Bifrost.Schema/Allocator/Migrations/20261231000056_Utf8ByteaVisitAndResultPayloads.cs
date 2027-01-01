// =============================================================================
// <copyright file="20261231000056_Utf8ByteaVisitAndResultPayloads.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Converts <c>bifrost_allocation.visit_record.payload</c> and <c>bifrost_allocation.work_result.payload</c>
/// from <c>jsonb</c> to UTF-8 <c>bytea</c> so exact RFC 8785 / raw UTF-8 bytes persist without PostgreSQL
/// JSONB re-parsing or key-length reordering (U-22). For a text result, PostgreSQL's
/// <c>json</c> type validates and embeds the original token bytes without normalizing the digest input.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261231000056_Utf8ByteaVisitAndResultPayloads")]
internal sealed class Utf8ByteaVisitAndResultPayloads : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.visit_record
                ALTER COLUMN payload TYPE bytea USING convert_to(payload::text, 'UTF8');
            ALTER TABLE bifrost_allocation.work_result
                ALTER COLUMN payload TYPE bytea USING convert_to(
                    CASE WHEN nullif(payload->>'Json', '') IS NOT NULL THEN
                        json_build_object(
                            'Id', payload->'Id',
                            'Address', payload->'Address',
                            'ActivationId', payload->'ActivationId',
                            'Schema', payload->'Schema',
                            'Digest', payload->'Digest',
                            'Payload', (payload->>'Json')::json)::text
                    ELSE (payload - 'Json')::text END, 'UTF8');
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 56,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
