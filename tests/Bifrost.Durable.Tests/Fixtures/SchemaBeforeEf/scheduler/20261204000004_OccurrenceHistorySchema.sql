CREATE INDEX occurrence_history ON bifrost_schedule.occurrence
    (service, tenant, schedule_key, nominal_at, id);

INSERT INTO bifrost_schedule.migration(version) VALUES (4);
