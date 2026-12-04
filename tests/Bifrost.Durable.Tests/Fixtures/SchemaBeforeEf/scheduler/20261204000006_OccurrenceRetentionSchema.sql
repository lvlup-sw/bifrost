ALTER TABLE strategos_schedule.occurrence ADD COLUMN delivered_at timestamptz;
ALTER TABLE strategos_schedule.occurrence ADD CONSTRAINT occurrence_delivered_at
    CHECK (delivered_at IS NULL OR (disposition = 1 AND work_id IS NOT NULL));
CREATE INDEX occurrence_hot_delivery_history ON strategos_schedule.occurrence
    (service, tenant, schedule_key, is_manual, delivered_at, id) INCLUDE (deadline)
    WHERE disposition = 1 AND work_id IS NOT NULL AND delivered_at IS NOT NULL AND NOT archived;

INSERT INTO strategos_schedule.migration(version) VALUES (6);
