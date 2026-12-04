using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000002_ManualOccurrenceSchema")]
internal sealed class ManualOccurrenceSchema : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_schedule.occurrence
                ADD COLUMN is_manual boolean NOT NULL DEFAULT false,
                DROP CONSTRAINT occurrence_disposition_check,
                ADD CONSTRAINT occurrence_disposition_check CHECK (disposition BETWEEN 0 AND 4);
            DO $migration$
            DECLARE
                old_constraint text;
            BEGIN
                SELECT conname INTO STRICT old_constraint FROM pg_constraint
                WHERE conrelid = 'strategos_schedule.occurrence'::regclass AND contype = 'u'
                  AND pg_get_constraintdef(oid) = 'UNIQUE (service, tenant, schedule_key, generation, nominal_at)';
                EXECUTE format('ALTER TABLE strategos_schedule.occurrence DROP CONSTRAINT %I', old_constraint);
            END;
            $migration$;
            CREATE UNIQUE INDEX occurrences_calendar_identity ON strategos_schedule.occurrence
                (service, tenant, schedule_key, generation, nominal_at) WHERE NOT is_manual;
            CREATE INDEX occurrences_manual_pending ON strategos_schedule.occurrence (service)
                WHERE is_manual AND disposition = 0;

            INSERT INTO strategos_schedule.migration(version) VALUES (2);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
