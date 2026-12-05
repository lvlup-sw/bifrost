-- Original work and journal tables from Bifrost v0.7.3 (cc49c8e5), Parity_Inbox.sql and Parity_ExternalWait.sql.

CREATE SCHEMA bifrost_v3;

CREATE TABLE bifrost_v3.pool (
    name text COLLATE "C" PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 128),
    dispatcher_fence uuid,
    dispatcher_expires_at timestamptz,
    receipt_keep interval,
    payload_keep interval,
    result_keep interval,
    history_keep interval,
    CHECK ((dispatcher_fence IS NULL) = (dispatcher_expires_at IS NULL))
);

CREATE TABLE bifrost_v3.dependency (
    key text COLLATE "C" PRIMARY KEY CHECK (octet_length(key) BETWEEN 1 AND 128),
    max_live integer NOT NULL CHECK (max_live > 0),
    burst integer NOT NULL CHECK (burst > 0),
    starts_per_second numeric NOT NULL CHECK (starts_per_second > 0),
    tokens numeric NOT NULL,
    refilled_at timestamptz NOT NULL
);

CREATE TABLE bifrost_v3.work (
    work_id uuid PRIMARY KEY,
    pool text COLLATE "C" NOT NULL REFERENCES bifrost_v3.pool (name),
    policy_generation bigint NOT NULL CHECK (policy_generation > 0),
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    subkey text COLLATE "C" NOT NULL DEFAULT '' CHECK (octet_length(subkey) <= 256),
    source integer NOT NULL CHECK (source BETWEEN 0 AND 2),
    request_id text COLLATE "C" NOT NULL CHECK (octet_length(request_id) BETWEEN 1 AND 512),
    schema_version integer NOT NULL CHECK (schema_version > 0),
    work_class integer NOT NULL CHECK (work_class BETWEEN 0 AND 2),
    job_type text COLLATE "C" CHECK (octet_length(job_type) BETWEEN 1 AND 128),
    handler_version integer NOT NULL DEFAULT 1 CHECK (handler_version > 0),
    payload jsonb,
    payload_text text,
    accepted_at timestamptz NOT NULL,
    admission_sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    virtual_rank bigint NOT NULL,
    stripe integer NOT NULL CHECK (stripe BETWEEN 0 AND 1023),
    state integer NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 6),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_eligible_at timestamptz,
    result_reference text,
    failure_code text,
    claim_token uuid,
    claim_expires_at timestamptz,
    attempt_limit integer CHECK (attempt_limit > 0),
    replay_expired_attempts boolean,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    cancellation_requested boolean NOT NULL DEFAULT false,
    review_disposition integer,
    parent_work_id uuid,
    root_work_id uuid,
    last_action_id uuid,
    dependency_key text COLLATE "C" REFERENCES bifrost_v3.dependency (key),
    last_admit_at timestamptz,
    terminal_at timestamptz,
    receipt_keep interval,
    payload_keep interval,
    result_keep interval,
    history_keep interval,
    result_expired boolean NOT NULL DEFAULT false,
    history_expired boolean NOT NULL DEFAULT false,
    UNIQUE (pool, tenant, work_id),
    CHECK (state <> 1 OR (claim_token IS NOT NULL AND claim_expires_at IS NOT NULL))
);

CREATE TABLE bifrost_v3.work_event (
    work_id uuid NOT NULL REFERENCES bifrost_v3.work (work_id) ON DELETE CASCADE,
    revision bigint NOT NULL,
    kind integer NOT NULL,
    recorded_at timestamptz NOT NULL,
    attempts integer NOT NULL,
    previous_state integer,
    state integer NOT NULL,
    failure_code text,
    action_id uuid,
    PRIMARY KEY (work_id, revision)
);

CREATE TABLE bifrost_v3.work_action (
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    action_id uuid NOT NULL,
    work_id uuid NOT NULL,
    kind integer NOT NULL,
    actor text COLLATE "C" NOT NULL,
    reason text COLLATE "C" NOT NULL,
    evidence text COLLATE "C",
    expected_revision bigint,
    disposition integer,
    resulting_revision bigint NOT NULL,
    state integer NOT NULL,
    child_work_id uuid,
    PRIMARY KEY (pool, tenant, action_id),
    FOREIGN KEY (pool, tenant, work_id) REFERENCES bifrost_v3.work (pool, tenant, work_id) ON DELETE CASCADE
);

ALTER TABLE bifrost_v3.work
    DROP CONSTRAINT work_state_check,
    ADD CHECK (state BETWEEN 0 AND 7),
    ADD COLUMN failure_count integer NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    ADD COLUMN wait_count bigint NOT NULL DEFAULT 0 CHECK (wait_count >= 0),
    ADD COLUMN wait_reason text COLLATE "C" CHECK (octet_length(wait_reason) BETWEEN 1 AND 128),
    ADD COLUMN external_lifetime_ticks bigint CHECK (external_lifetime_ticks >= 10),
    ADD COLUMN external_deadline timestamptz,
    ADD COLUMN retain_dependency_permit boolean NOT NULL DEFAULT false,
    ADD COLUMN external_may_be_running boolean NOT NULL DEFAULT false,
    ADD COLUMN external_deadline_elapsed boolean NOT NULL DEFAULT false,
    ADD COLUMN external_stop_actor text COLLATE "C",
    ADD COLUMN external_stop_evidence text,
    ADD CHECK ((external_lifetime_ticks IS NULL) = (external_deadline IS NULL)),
    ADD CHECK (external_deadline IS NULL OR external_deadline > accepted_at),
    ADD CHECK (NOT retain_dependency_permit OR (external_deadline IS NOT NULL AND dependency_key IS NOT NULL)),
    ADD CHECK (NOT external_may_be_running OR external_deadline IS NOT NULL),
    ADD CHECK ((state = 7) = (wait_reason IS NOT NULL)),
    ADD CHECK (state <> 7 OR (next_eligible_at IS NOT NULL AND external_deadline IS NOT NULL AND next_eligible_at < external_deadline));

ALTER TABLE bifrost_v3.work_event
    ADD COLUMN failure_count integer NOT NULL DEFAULT 0,
    ADD COLUMN wait_count bigint NOT NULL DEFAULT 0,
    ADD COLUMN wait_reason text,
    ADD COLUMN next_eligible_at timestamptz,
    ADD COLUMN external_deadline timestamptz,
    ADD COLUMN dependency_permit_held boolean NOT NULL DEFAULT false,
    ADD COLUMN external_stop_actor text COLLATE "C",
    ADD COLUMN external_stop_evidence text;
