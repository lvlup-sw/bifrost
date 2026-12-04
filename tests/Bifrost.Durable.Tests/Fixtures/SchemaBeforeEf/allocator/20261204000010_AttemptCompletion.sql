ALTER TABLE strategos_allocation.attempt_event
    DROP CONSTRAINT attempt_event_kind_check,
    ADD COLUMN outcome_revision bigint,
    ADD CONSTRAINT attempt_event_kind_check CHECK (kind IN (1, 2, 3)),
    ADD CONSTRAINT attempt_event_completion_check CHECK ((kind = 3) = (outcome_revision IS NOT NULL)),
    ADD CONSTRAINT attempt_event_outcome FOREIGN KEY (tenant, work_id, outcome_revision)
        REFERENCES strategos_allocation.outcome (tenant, work_id, revision),
    ADD CONSTRAINT attempt_event_outcome_once UNIQUE (tenant, work_id, outcome_revision);

INSERT INTO strategos_allocation.migration(version) VALUES (10);
