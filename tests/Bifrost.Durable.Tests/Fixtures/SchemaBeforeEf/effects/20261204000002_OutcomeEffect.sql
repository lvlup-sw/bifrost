CREATE TABLE strategos_effects.outcome_effect (
    tenant text COLLATE "C" NOT NULL,
    scope text COLLATE "C" NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    invocation_id uuid NOT NULL,
    work_id uuid NOT NULL,
    outcome_revision bigint NOT NULL,
    case_id uuid NOT NULL,
    case_revision bigint NOT NULL,
    PRIMARY KEY (tenant, work_id, outcome_revision),
    FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent (tenant, invocation_id),
    FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome (tenant, work_id, revision),
    FOREIGN KEY (tenant, case_id, case_revision) REFERENCES strategos_effects.event (tenant, case_id, revision)
);

INSERT INTO strategos_effects.migration(version) VALUES (2);
