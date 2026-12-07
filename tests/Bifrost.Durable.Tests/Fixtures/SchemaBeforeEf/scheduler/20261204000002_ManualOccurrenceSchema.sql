ALTER TABLE bifrost_schedule.occurrence
    ADD COLUMN is_manual boolean NOT NULL DEFAULT false,
    DROP CONSTRAINT occurrence_disposition_check,
    ADD CONSTRAINT occurrence_disposition_check CHECK (disposition BETWEEN 0 AND 4);
DO $migration$
DECLARE
    old_constraint text;
BEGIN
    SELECT conname INTO STRICT old_constraint FROM pg_constraint
    WHERE conrelid = 'bifrost_schedule.occurrence'::regclass AND contype = 'u'
      AND pg_get_constraintdef(oid) = 'UNIQUE (service, tenant, schedule_key, generation, nominal_at)';
    EXECUTE format('ALTER TABLE bifrost_schedule.occurrence DROP CONSTRAINT %I', old_constraint);
END;
$migration$;
CREATE UNIQUE INDEX occurrences_calendar_identity ON bifrost_schedule.occurrence
    (service, tenant, schedule_key, generation, nominal_at) WHERE NOT is_manual;
CREATE INDEX occurrences_manual_pending ON bifrost_schedule.occurrence (service)
    WHERE is_manual AND disposition = 0;

INSERT INTO bifrost_schedule.migration(version) VALUES (2);
