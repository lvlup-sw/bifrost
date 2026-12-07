CREATE SCHEMA bifrost_schedule; CREATE TABLE bifrost_schedule.migration(version integer PRIMARY KEY);
CREATE TABLE IF NOT EXISTS bifrost_schedule.schedule (
    service text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    schedule_key text COLLATE "C" NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    fingerprint text NOT NULL,
    next_at timestamptz,
    body jsonb NOT NULL,
    PRIMARY KEY (service, tenant, schedule_key)
);

CREATE INDEX IF NOT EXISTS schedule_due ON bifrost_schedule.schedule (service, next_at, tenant, schedule_key)
    WHERE next_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS bifrost_schedule.occurrence (
    id text COLLATE "C" PRIMARY KEY,
    service text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    schedule_key text COLLATE "C" NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    nominal_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    body jsonb NOT NULL,
    disposition smallint NOT NULL DEFAULT 0 CHECK (disposition BETWEEN 0 AND 3),
    lease_token uuid,
    lease_expires_at timestamptz,
    work_id uuid,
    UNIQUE (service, tenant, schedule_key, generation, nominal_at),
    FOREIGN KEY (service, tenant, schedule_key) REFERENCES bifrost_schedule.schedule (service, tenant, schedule_key),
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CHECK (lease_token IS NULL OR disposition = 0),
    CHECK (work_id IS NULL OR disposition = 1)
);

CREATE INDEX IF NOT EXISTS occurrences_pending ON bifrost_schedule.occurrence
    (service, nominal_at, tenant, schedule_key, id) WHERE disposition = 0;

INSERT INTO bifrost_schedule.migration(version) VALUES (1);
