ALTER TABLE strategos_schedule.occurrence
    DROP CONSTRAINT occurrence_disposition_check,
    ADD CONSTRAINT occurrence_disposition_check CHECK (disposition BETWEEN 0 AND 5);
CREATE TABLE IF NOT EXISTS strategos_schedule.capacity (
    service text COLLATE "C" PRIMARY KEY,
    schedules_per_tenant integer NOT NULL CHECK (schedules_per_tenant > 0),
    schedules_per_service integer NOT NULL CHECK (schedules_per_service > 0),
    pending_per_tenant integer NOT NULL CHECK (pending_per_tenant > 0),
    pending_per_service integer NOT NULL CHECK (pending_per_service > 0),
    manual_slots_per_service integer NOT NULL CHECK (manual_slots_per_service > 0)
);

INSERT INTO strategos_schedule.migration(version) VALUES (3);
