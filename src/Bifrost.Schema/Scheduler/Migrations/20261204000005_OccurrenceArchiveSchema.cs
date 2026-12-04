using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000005_OccurrenceArchiveSchema")]
internal sealed class OccurrenceArchiveSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_schedule.occurrence ADD COLUMN archived boolean NOT NULL DEFAULT false;
            ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_archive_marker
                CHECK (NOT archived OR (disposition = 1 AND work_id IS NOT NULL AND body = '{}'::jsonb));
            CREATE TABLE strategos_schedule.archived_occurrence (
                id text COLLATE "C" PRIMARY KEY REFERENCES strategos_schedule.occurrence (id),
                body jsonb NOT NULL
            );

            INSERT INTO strategos_schedule.migration(version) VALUES (5);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
