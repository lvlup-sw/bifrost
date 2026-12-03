-- Bifrost main cc49c8e57360d96a9371b426d17afd7077c0c426, exact inbox migrations through 008_Retention.sql.
CREATE SCHEMA bifrost_durable;
CREATE TABLE bifrost_durable.migration (name text PRIMARY KEY);

INSERT INTO bifrost_durable.migration (name) VALUES ('001_Inbox.sql');
CREATE TABLE bifrost_durable.pool (
    name text COLLATE "C" PRIMARY KEY
);

CREATE TABLE bifrost_durable.work (
    work_id uuid PRIMARY KEY,
    pool text COLLATE "C" NOT NULL REFERENCES bifrost_durable.pool (name),
    tenant text COLLATE "C" NOT NULL,
    source integer NOT NULL CHECK (source BETWEEN 0 AND 1),
    request_id text COLLATE "C" NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version > 0),
    work_class integer NOT NULL CHECK (work_class BETWEEN 0 AND 1),
    payload jsonb NOT NULL,
    accepted_at timestamptz NOT NULL,
    admission_sequence bigint GENERATED ALWAYS AS IDENTITY,
    state integer NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 5),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_eligible_at timestamptz,
    result_reference text,
    failure_code text,
    UNIQUE (pool, tenant, source, request_id)
);

CREATE INDEX work_outstanding_idx ON bifrost_durable.work (pool, tenant)
    WHERE state IN (0, 1, 2);

INSERT INTO bifrost_durable.migration (name) VALUES ('002_WorkerClaims.sql');
ALTER TABLE bifrost_durable.pool
    ADD COLUMN dispatcher_fence uuid,
    ADD COLUMN dispatcher_expires_at timestamptz;

ALTER TABLE bifrost_durable.work
    ADD COLUMN claim_token uuid,
    ADD COLUMN claim_expires_at timestamptz,
    ADD COLUMN attempt_limit integer CHECK (attempt_limit > 0),
    ADD COLUMN replay_expired_attempts boolean;

CREATE INDEX work_live_claim_idx ON bifrost_durable.work (pool, tenant, claim_expires_at)
    WHERE state = 1;

INSERT INTO bifrost_durable.migration (name) VALUES ('003_Selection.sql');
CREATE TABLE bifrost_durable.dispatch_key (
    pool text COLLATE "C" NOT NULL REFERENCES bifrost_durable.pool (name),
    tenant text COLLATE "C" NOT NULL,
    last_turn bigint,
    PRIMARY KEY (pool, tenant)
);

INSERT INTO bifrost_durable.dispatch_key (pool, tenant)
SELECT DISTINCT pool, tenant FROM bifrost_durable.work;

CREATE FUNCTION bifrost_durable.register_dispatch_key() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO bifrost_durable.dispatch_key (pool, tenant)
    VALUES (NEW.pool, NEW.tenant)
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;

CREATE TRIGGER work_register_dispatch_key
    AFTER INSERT ON bifrost_durable.work
    FOR EACH ROW EXECUTE FUNCTION bifrost_durable.register_dispatch_key();

CREATE INDEX work_ready_key_idx
    ON bifrost_durable.work (pool, tenant, next_eligible_at, admission_sequence)
    WHERE state IN (0, 2);

CREATE INDEX work_ready_fifo_idx
    ON bifrost_durable.work (pool, tenant, admission_sequence)
    INCLUDE (next_eligible_at)
    WHERE state IN (0, 2);

CREATE INDEX work_ready_class_rank_idx
    ON bifrost_durable.work (pool, tenant, work_class, accepted_at, admission_sequence)
    INCLUDE (next_eligible_at)
    WHERE state IN (0, 2);

INSERT INTO bifrost_durable.migration (name) VALUES ('004_PayloadText.sql');
ALTER TABLE bifrost_durable.work ADD COLUMN payload_text text;

INSERT INTO bifrost_durable.migration (name) VALUES ('005_WorkHistory.sql');
ALTER TABLE bifrost_durable.work
    ADD COLUMN job_type text COLLATE "C" CHECK (octet_length(job_type) BETWEEN 1 AND 128),
    ADD COLUMN revision bigint NOT NULL DEFAULT 1;

CREATE TABLE bifrost_durable.work_event (
    work_id uuid NOT NULL REFERENCES bifrost_durable.work (work_id) ON DELETE CASCADE,
    revision bigint NOT NULL,
    kind integer NOT NULL,
    recorded_at timestamptz NOT NULL,
    attempts integer NOT NULL,
    previous_state integer,
    state integer NOT NULL,
    failure_code text,
    PRIMARY KEY (work_id, revision)
);

INSERT INTO bifrost_durable.work_event
    (work_id, revision, kind, recorded_at, attempts, state, failure_code)
SELECT work_id, revision, 0, statement_timestamp(), attempts, state, failure_code
FROM bifrost_durable.work;

CREATE FUNCTION bifrost_durable.advance_work_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IS DISTINCT FROM OLD.state THEN
        NEW.revision := OLD.revision + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION bifrost_durable.append_work_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    event_kind integer;
    prior_state integer;
BEGIN
    IF TG_OP = 'INSERT' THEN
        event_kind := 1;
    ELSIF NEW.revision = OLD.revision THEN
        RETURN NULL;
    ELSE
        prior_state := OLD.state;
        event_kind := CASE
            WHEN NEW.state = 1 THEN 2
            WHEN OLD.state = 1 AND OLD.claim_expires_at <= statement_timestamp() THEN 4
            ELSE 3
        END;
    END IF;

    INSERT INTO bifrost_durable.work_event
        (work_id, revision, kind, recorded_at, attempts, previous_state, state, failure_code)
    VALUES
        (NEW.work_id, NEW.revision, event_kind, statement_timestamp(),
         NEW.attempts, prior_state, NEW.state, CASE WHEN event_kind <> 2 THEN NEW.failure_code END);
    RETURN NULL;
END;
$$;

CREATE TRIGGER advance_work_revision
    BEFORE UPDATE ON bifrost_durable.work
    FOR EACH ROW EXECUTE FUNCTION bifrost_durable.advance_work_revision();
CREATE TRIGGER append_work_event
    AFTER INSERT OR UPDATE ON bifrost_durable.work
    FOR EACH ROW EXECUTE FUNCTION bifrost_durable.append_work_event();

CREATE INDEX work_search_scope_idx
    ON bifrost_durable.work (pool, tenant, accepted_at DESC, work_id DESC);
CREATE INDEX work_search_typed_scope_idx
    ON bifrost_durable.work (pool, tenant, job_type, accepted_at DESC, work_id DESC);

INSERT INTO bifrost_durable.migration (name) VALUES ('006_WorkManagement.sql');
ALTER TABLE bifrost_durable.work
    DROP CONSTRAINT work_state_check,
    DROP CONSTRAINT work_source_check,
    ADD CHECK (state BETWEEN 0 AND 6),
    ADD CHECK (source BETWEEN 0 AND 2),
    ADD COLUMN cancellation_requested boolean NOT NULL DEFAULT false,
    ADD COLUMN review_disposition integer,
    ADD COLUMN parent_work_id uuid,
    ADD COLUMN root_work_id uuid,
    ADD COLUMN last_action_id uuid;

CREATE UNIQUE INDEX work_one_rerun_idx ON bifrost_durable.work (parent_work_id)
    WHERE parent_work_id IS NOT NULL;

CREATE TABLE bifrost_durable.work_action (
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    action_id uuid NOT NULL,
    work_id uuid NOT NULL REFERENCES bifrost_durable.work (work_id) ON DELETE CASCADE,
    kind integer NOT NULL,
    actor text COLLATE "C" NOT NULL,
    reason text COLLATE "C" NOT NULL,
    evidence text COLLATE "C",
    expected_revision bigint,
    disposition integer,
    resulting_revision bigint NOT NULL,
    state integer NOT NULL,
    child_work_id uuid,
    PRIMARY KEY (pool, tenant, action_id)
);

CREATE INDEX work_action_rerun_idx ON bifrost_durable.work_action (work_id) WHERE child_work_id IS NOT NULL;

ALTER TABLE bifrost_durable.work_event ADD COLUMN action_id uuid;

CREATE OR REPLACE FUNCTION bifrost_durable.advance_work_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IS DISTINCT FROM OLD.state OR NEW.last_action_id IS DISTINCT FROM OLD.last_action_id THEN
        NEW.revision := OLD.revision + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION bifrost_durable.append_work_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    event_kind integer;
    prior_state integer;
    event_action uuid;
BEGIN
    IF TG_OP = 'INSERT' THEN
        event_kind := 1;
    ELSIF NEW.revision = OLD.revision THEN
        RETURN NULL;
    ELSE
        prior_state := OLD.state;
        IF NEW.last_action_id IS DISTINCT FROM OLD.last_action_id THEN
            event_action := NEW.last_action_id;
            SELECT 5 + kind INTO STRICT event_kind FROM bifrost_durable.work_action
            WHERE pool = NEW.pool AND tenant = NEW.tenant AND action_id = event_action;
        ELSE
            event_kind := CASE
                WHEN NEW.state = 1 THEN 2
                WHEN OLD.state = 1 AND OLD.claim_expires_at <= statement_timestamp() THEN 4
                ELSE 3
            END;
        END IF;
    END IF;

    INSERT INTO bifrost_durable.work_event
        (work_id, revision, kind, recorded_at, attempts, previous_state, state, failure_code, action_id)
    VALUES
        (NEW.work_id, NEW.revision, event_kind, statement_timestamp(),
         NEW.attempts, prior_state, NEW.state, CASE WHEN event_kind <> 2 THEN NEW.failure_code END, event_action);
    RETURN NULL;
END;
$$;

INSERT INTO bifrost_durable.migration (name) VALUES ('007_DependencyLimits.sql');
CREATE TABLE bifrost_durable.dependency (
    key text COLLATE "C" PRIMARY KEY CHECK (octet_length(key) BETWEEN 1 AND 128),
    max_live integer NOT NULL CHECK (max_live > 0),
    burst integer NOT NULL CHECK (burst > 0),
    starts_per_second numeric NOT NULL CHECK (starts_per_second > 0),
    tokens numeric NOT NULL,
    refilled_at timestamptz NOT NULL
);

ALTER TABLE bifrost_durable.work ADD COLUMN dependency_key text COLLATE "C"
    REFERENCES bifrost_durable.dependency (key);
CREATE INDEX work_dependency_live_idx ON bifrost_durable.work (dependency_key, claim_expires_at)
    WHERE dependency_key IS NOT NULL AND state = 1;

CREATE INDEX work_dependency_waiting_idx ON bifrost_durable.work (pool, dependency_key)
    WHERE dependency_key IS NOT NULL AND state IN (0, 2);

CREATE FUNCTION bifrost_durable.dependency_tokens(
    capacity integer, rate numeric, balance numeric, last_refill timestamptz
) RETURNS numeric LANGUAGE sql STABLE AS $$
    SELECT least(capacity, balance + rate * greatest(0, extract(epoch FROM statement_timestamp() - last_refill)));
$$;

CREATE FUNCTION bifrost_durable.can_start_dependency(dependency_id text) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM bifrost_durable.dependency AS d
        WHERE d.key = dependency_id
            AND bifrost_durable.dependency_tokens(d.burst, d.starts_per_second, d.tokens, d.refilled_at) >= 1
            AND NOT EXISTS (
                SELECT 1 FROM bifrost_durable.work
                WHERE dependency_key IS NOT NULL AND dependency_key = d.key AND state = 1
                    AND claim_expires_at > statement_timestamp()
                OFFSET d.max_live - 1 LIMIT 1
            )
    );
$$;

INSERT INTO bifrost_durable.migration (name) VALUES ('008_Retention.sql');
ALTER TABLE bifrost_durable.pool
    ADD COLUMN receipt_keep interval,
    ADD COLUMN payload_keep interval,
    ADD COLUMN result_keep interval,
    ADD COLUMN history_keep interval;

ALTER TABLE bifrost_durable.work
    ALTER COLUMN payload DROP NOT NULL,
    ADD COLUMN last_admit_at timestamptz,
    ADD COLUMN terminal_at timestamptz,
    ADD COLUMN receipt_keep interval,
    ADD COLUMN payload_keep interval,
    ADD COLUMN result_keep interval,
    ADD COLUMN history_keep interval,
    ADD COLUMN result_expired boolean NOT NULL DEFAULT false,
    ADD COLUMN history_expired boolean NOT NULL DEFAULT false;

CREATE TABLE bifrost_durable.receipt (
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    source integer NOT NULL,
    request_id text COLLATE "C" NOT NULL,
    work_id uuid NOT NULL UNIQUE REFERENCES bifrost_durable.work (work_id) ON DELETE CASCADE,
    job_type text COLLATE "C",
    schema_version integer NOT NULL,
    work_class integer NOT NULL,
    payload jsonb,
    PRIMARY KEY (pool, tenant, source, request_id)
);

INSERT INTO bifrost_durable.receipt (pool, tenant, source, request_id, work_id, job_type, schema_version, work_class)
SELECT pool, tenant, source, request_id, work_id, job_type, schema_version, work_class
FROM bifrost_durable.work;

ALTER TABLE bifrost_durable.work DROP CONSTRAINT work_pool_tenant_source_request_id_key;

CREATE FUNCTION bifrost_durable.record_work_retention() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT receipt_keep, payload_keep, result_keep, history_keep
        INTO NEW.receipt_keep, NEW.payload_keep, NEW.result_keep, NEW.history_keep
        FROM bifrost_durable.pool WHERE name = NEW.pool;
    ELSIF NEW.state IN (3, 4, 6) AND OLD.state NOT IN (3, 4, 6) THEN
        NEW.terminal_at := statement_timestamp();
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER record_work_retention BEFORE INSERT OR UPDATE OF state ON bifrost_durable.work
    FOR EACH ROW EXECUTE FUNCTION bifrost_durable.record_work_retention();

CREATE FUNCTION bifrost_durable.record_work_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO bifrost_durable.receipt
        (pool, tenant, source, request_id, work_id, job_type, schema_version, work_class)
    VALUES
        (NEW.pool, NEW.tenant, NEW.source, NEW.request_id, NEW.work_id, NEW.job_type,
         NEW.schema_version, NEW.work_class);
    RETURN NULL;
END;
$$;

CREATE TRIGGER record_work_receipt AFTER INSERT ON bifrost_durable.work
    FOR EACH ROW EXECUTE FUNCTION bifrost_durable.record_work_receipt();

CREATE INDEX work_retention_idx ON bifrost_durable.work (pool, terminal_at, work_id)
    WHERE terminal_at IS NOT NULL AND receipt_keep IS NOT NULL;
