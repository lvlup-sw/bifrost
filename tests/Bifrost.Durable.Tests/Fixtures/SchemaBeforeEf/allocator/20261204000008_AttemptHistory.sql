CREATE TABLE strategos_allocation.attempt_event (
    tenant text COLLATE "C" NOT NULL,
    work_id uuid NOT NULL,
    sequence bigint NOT NULL CHECK (sequence > 0),
    attempt bigint NOT NULL CHECK (attempt > 0 AND attempt <= sequence),
    kind smallint NOT NULL CHECK (kind IN (1, 2)),
    recorded_at timestamptz NOT NULL,
    lease_fingerprint bytea CHECK (octet_length(lease_fingerprint) = 32),
    CHECK ((kind = 1) = (lease_fingerprint IS NOT NULL)),
    PRIMARY KEY (tenant, work_id, sequence),
    FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent (tenant, work_id)
);

INSERT INTO strategos_allocation.migration(version) VALUES (8);
