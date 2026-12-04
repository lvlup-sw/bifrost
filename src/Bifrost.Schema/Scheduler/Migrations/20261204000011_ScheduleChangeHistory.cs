using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Scheduler.Migrations;

[DbContext(typeof(SchedulerContext))]
[Migration("20261204000011_ScheduleChangeHistory")]
internal sealed class ScheduleChangeHistory : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE strategos_schedule.calendar_change (
                service text COLLATE "C" NOT NULL, tenant text COLLATE "C" NOT NULL, schedule_key text COLLATE "C" NOT NULL,
                sequence bigint NOT NULL CHECK (sequence > 0), kind text NOT NULL, recorded_at timestamptz NOT NULL,
                generation bigint NOT NULL, revision bigint NOT NULL, occurrence_id text, work_id uuid,
                disposition smallint, missed_count bigint, missed_policy text, history_id uuid NOT NULL,
                PRIMARY KEY(service,tenant,schedule_key,sequence)
            );

            CREATE FUNCTION strategos_schedule.record_change(s text,t text,k text,event_kind text,gen bigint,rev bigint,
                occurrence text DEFAULT NULL, work uuid DEFAULT NULL, status smallint DEFAULT NULL,
                missed bigint DEFAULT NULL, policy text DEFAULT NULL) RETURNS void LANGUAGE plpgsql AS $$
            DECLARE position bigint;
            DECLARE epoch uuid;
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(jsonb_build_array(s,t,k)::text, 461106));
                SELECT sequence + 1, history_id INTO position, epoch FROM strategos_schedule.calendar_change
                    WHERE service=s AND tenant=t AND schedule_key=k ORDER BY sequence DESC LIMIT 1;
                IF NOT FOUND THEN position := 1; epoch := gen_random_uuid(); END IF;
                INSERT INTO strategos_schedule.calendar_change VALUES (s,t,k,position,event_kind,clock_timestamp(),gen,rev,
                    occurrence,work,status,missed,policy,epoch);
                IF position > 1024 THEN
                    DELETE FROM strategos_schedule.calendar_change WHERE service=s AND tenant=t AND schedule_key=k AND sequence=position-1024;
                END IF;
            END
            $$;

            CREATE FUNCTION strategos_schedule.log_calendar_change() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE lifecycle integer := coalesce((NEW.body->>'Lifecycle')::integer,0);
            DECLARE change_kind text;
            BEGIN
                IF TG_OP = 'INSERT' THEN change_kind := 'Registered';
                ELSIF NEW.generation <> OLD.generation THEN change_kind := 'Replaced';
                ELSIF lifecycle IS DISTINCT FROM coalesce((OLD.body->>'Lifecycle')::integer,0) THEN
                    change_kind := CASE lifecycle WHEN 0 THEN 'Resumed' WHEN 1 THEN 'Paused' WHEN 2 THEN 'Removed' END;
                ELSE RETURN NULL;
                END IF;
                PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,change_kind,NEW.generation,
                    coalesce((NEW.body->>'Revision')::bigint,0));
                RETURN NULL;
            END
            $$;
            CREATE CONSTRAINT TRIGGER log_calendar_change AFTER INSERT OR UPDATE ON strategos_schedule.schedule
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION strategos_schedule.log_calendar_change();

            CREATE FUNCTION strategos_schedule.log_occurrence_change() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE rev bigint := coalesce((NEW.body->>'ScheduleRevision')::bigint,0);
            BEGIN
                IF TG_OP = 'INSERT' AND NEW.is_manual THEN
                    PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,'Triggered',NEW.generation,
                        rev,NEW.id);
                    RETURN NULL;
                END IF;
                IF TG_OP = 'INSERT' OR NEW.disposition IS DISTINCT FROM OLD.disposition OR NEW.work_id IS DISTINCT FROM OLD.work_id OR
                    (OLD.lease_token IS NOT NULL AND NEW.lease_token IS NULL AND NOT NEW.archived) THEN
                    PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,'Occurrence',NEW.generation,
                        rev,NEW.id,NEW.work_id,NEW.disposition);
                END IF;
                RETURN NULL;
            END
            $$;
            CREATE CONSTRAINT TRIGGER log_occurrence_change AFTER INSERT OR UPDATE ON strategos_schedule.occurrence
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION strategos_schedule.log_occurrence_change();
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 11, schema: "strategos_schedule");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
