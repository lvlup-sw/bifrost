CREATE INDEX occurrence_history ON strategos_schedule.occurrence
    (service, tenant, schedule_key, nominal_at, id);

INSERT INTO strategos_schedule.migration(version) VALUES (4);
