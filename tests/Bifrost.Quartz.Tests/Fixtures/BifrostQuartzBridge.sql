-- Fixture composed from the five unchanged Bifrost Quartz migrations at cc49c8e57360d96a9371b426d17afd7077c0c426.

INSERT INTO bifrost_quartz.migration (name) VALUES ('001_Schedules.sql');
CREATE TABLE bifrost_quartz.schedule (
    scheduler_name text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    schedule_id text COLLATE "C" NOT NULL,
    version bigint NOT NULL DEFAULT 0,
    generation uuid,
    definition jsonb,
    trigger_name text,
    PRIMARY KEY (scheduler_name, tenant, schedule_id),
    CHECK ((trigger_name IS NULL) = (definition IS NULL))
);

CREATE TABLE bifrost_quartz.occurrence (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scheduler_name text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    schedule_id text COLLATE "C" NOT NULL,
    generation uuid NOT NULL,
    scheduled_at timestamptz NOT NULL,
    pool text COLLATE "C" NOT NULL,
    schema_version integer NOT NULL,
    work_class integer NOT NULL,
    payload jsonb NOT NULL,
    work_id uuid,
    rejected boolean NOT NULL DEFAULT FALSE,
    delivery_token uuid,
    delivery_attempts bigint NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    last_error text,
    UNIQUE (scheduler_name, tenant, schedule_id, generation, scheduled_at)
);

CREATE INDEX occurrence_retry_idx ON bifrost_quartz.occurrence (scheduler_name, rejected, next_attempt_at, id)
    INCLUDE (scheduled_at) WHERE work_id IS NULL;

INSERT INTO bifrost_quartz.migration (name) VALUES ('002_PayloadText.sql');
ALTER TABLE bifrost_quartz.occurrence ADD COLUMN payload_text text;

INSERT INTO bifrost_quartz.migration (name) VALUES ('003_JobType.sql');
ALTER TABLE bifrost_quartz.occurrence
    ADD COLUMN job_type text,
    ADD COLUMN dependency_key text,
    ADD COLUMN attempt_limit integer CHECK (attempt_limit > 0),
    ADD COLUMN replay_expired_attempts boolean,
    ADD CHECK ((attempt_limit IS NULL) = (replay_expired_attempts IS NULL));

INSERT INTO bifrost_quartz.migration (name) VALUES ('004_DeliveryReview.sql');
ALTER TABLE bifrost_quartz.occurrence
    ALTER COLUMN payload DROP NOT NULL,
    ADD COLUMN last_admit_at timestamptz,
    ADD COLUMN reviewed_by text,
    ADD COLUMN review_reason text,
    ADD COLUMN reviewed_at timestamptz;

CREATE INDEX occurrence_review_idx ON bifrost_quartz.occurrence (scheduler_name, pool, tenant, id)
    WHERE rejected AND reviewed_at IS NULL;
CREATE INDEX occurrence_compaction_idx ON bifrost_quartz.occurrence (scheduler_name, last_admit_at, id)
    WHERE payload IS NOT NULL AND (work_id IS NOT NULL OR reviewed_at IS NOT NULL);

INSERT INTO bifrost_quartz.migration (name) VALUES ('005_SchedulePool.sql');
ALTER TABLE bifrost_quartz.schedule ADD COLUMN pool text COLLATE "C";

UPDATE bifrost_quartz.schedule SET pool = definition->>'Pool' WHERE definition IS NOT NULL;

UPDATE bifrost_quartz.schedule AS s
SET pool = o.pool
FROM (
    SELECT DISTINCT ON (scheduler_name, tenant, schedule_id) scheduler_name, tenant, schedule_id, pool
    FROM bifrost_quartz.occurrence
    ORDER BY scheduler_name, tenant, schedule_id, id DESC
) AS o
WHERE s.pool IS NULL
  AND s.scheduler_name = o.scheduler_name AND s.tenant = o.tenant AND s.schedule_id = o.schedule_id;

CREATE INDEX schedule_pool_idx ON bifrost_quartz.schedule (scheduler_name, pool, tenant);

CREATE TABLE bifrost_quartz.schedule_pool (
    scheduler_name text COLLATE "C" NOT NULL,
    pool text COLLATE "C" NOT NULL,
    PRIMARY KEY (scheduler_name, pool)
);

CREATE INDEX occurrence_open_quota_idx ON bifrost_quartz.occurrence (scheduler_name, tenant, pool)
    WHERE work_id IS NULL AND reviewed_at IS NULL;
