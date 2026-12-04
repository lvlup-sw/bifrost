using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000005_OccurrenceArchiveSchema")]
internal sealed class OccurrenceArchiveSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<bool>(
            name: "archived", schema: "strategos_schedule", table: "occurrence",
            type: "boolean", nullable: false, defaultValueSql: "false");

        migrationBuilder.AddCheckConstraint(name: "occurrence_archive_marker", schema: "strategos_schedule", table: "occurrence", sql: "((NOT archived) OR ((disposition = 1) AND (work_id IS NOT NULL) AND (body = '{}'::jsonb)))");

        migrationBuilder.CreateTable(
            name: "archived_occurrence", schema: "strategos_schedule",
            columns: table => new
            {
                id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                body = table.Column<string>(type: "jsonb", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "archived_occurrence_pkey", columns: x => x.id);
                table.ForeignKey(
                    name: "archived_occurrence_id_fkey",
                    columns: x => x.id,
                    principalSchema: "strategos_schedule", principalTable: "occurrence",
                    principalColumns: ["id"]);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 5, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
