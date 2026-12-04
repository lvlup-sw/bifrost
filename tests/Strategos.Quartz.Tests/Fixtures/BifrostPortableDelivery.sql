-- Source: lvlup-sw/bifrost-legacy cd3427d9e4b2f3ad84a1c62ae8325801423a0ee4, Parity_Inbox.sql and Parity_Scheduling.sql.

CREATE TABLE bifrost_v3_handover_fixture.pool (
    name text COLLATE "C" PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 128),
    dispatcher_fence uuid,
    dispatcher_expires_at timestamptz,
    receipt_keep interval,
    payload_keep interval,
    result_keep interval,
    history_keep interval,
    CHECK ((dispatcher_fence IS NULL) = (dispatcher_expires_at IS NULL))
);

CREATE TABLE bifrost_v3_handover_fixture.dependency (
    key text COLLATE "C" PRIMARY KEY CHECK (octet_length(key) BETWEEN 1 AND 128),
    max_live integer NOT NULL CHECK (max_live > 0),
    burst integer NOT NULL CHECK (burst > 0),
    starts_per_second numeric NOT NULL CHECK (starts_per_second > 0),
    tokens numeric NOT NULL,
    refilled_at timestamptz NOT NULL
);

CREATE TABLE bifrost_v3_handover_fixture.work (
    work_id uuid PRIMARY KEY,
    pool text COLLATE "C" NOT NULL REFERENCES bifrost_v3_handover_fixture.pool (name),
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
    dependency_key text COLLATE "C" REFERENCES bifrost_v3_handover_fixture.dependency (key),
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

CREATE TABLE bifrost_v3_handover_fixture.receipt (
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    source integer NOT NULL CHECK (source BETWEEN 0 AND 2),
    request_id text COLLATE "C" NOT NULL,
    work_id uuid NOT NULL UNIQUE,
    subkey text COLLATE "C" NOT NULL,
    job_type text COLLATE "C",
    handler_version integer NOT NULL CHECK (handler_version > 0),
    schema_version integer NOT NULL CHECK (schema_version > 0),
    work_class integer NOT NULL CHECK (work_class BETWEEN 0 AND 2),
    last_admit_at timestamptz,
    payload jsonb,
    PRIMARY KEY (pool, tenant, source, request_id),
    FOREIGN KEY (pool, tenant, work_id) REFERENCES bifrost_v3_handover_fixture.work (pool, tenant, work_id) ON DELETE CASCADE
);

CREATE TABLE bifrost_v3_handover_fixture.occurrence (
    occurrence_id text COLLATE "C" PRIMARY KEY CHECK (occurrence_id ~ '^[0-9a-f]{64}$'),
    tenant text COLLATE "C" NOT NULL,
    schedule_id text COLLATE "C" NOT NULL,
    generation uuid NOT NULL,
    schedule_version bigint NOT NULL,
    pool text COLLATE "C" NOT NULL,
    nominal_at timestamptz NOT NULL,
    due_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL,
    admission_deadline timestamptz NOT NULL,
    manual_request_id text COLLATE "C" CHECK (octet_length(manual_request_id) BETWEEN 1 AND 512),
    delivery smallint NOT NULL CHECK (delivery BETWEEN 0 AND 1),
    state smallint NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 4),
    work_id uuid,
    reason text,
    retry_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    delivery_token uuid,
    delivery_lease_until timestamptz,
    delivery_attempts bigint NOT NULL DEFAULT 0 CHECK (delivery_attempts >= 0),
    settled_at timestamptz,
    UNIQUE (occurrence_id, pool, tenant),
    FOREIGN KEY (tenant, schedule_id, generation, schedule_version, pool)
        REFERENCES bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool),
    CHECK (admission_deadline > recorded_at),
    CHECK ((state = 1) = (work_id IS NOT NULL)),
    CHECK ((state = 0) = (settled_at IS NULL)),
    CHECK ((delivery_token IS NULL) = (delivery_lease_until IS NULL)),
    CHECK (state = 0 OR delivery_token IS NULL)
);

CREATE UNIQUE INDEX occurrence_nominal_idx ON bifrost_v3_handover_fixture.occurrence (tenant, schedule_id, generation, nominal_at)
    WHERE manual_request_id IS NULL;
CREATE UNIQUE INDEX occurrence_manual_idx ON bifrost_v3_handover_fixture.occurrence (tenant, schedule_id, manual_request_id)
    WHERE manual_request_id IS NOT NULL;
CREATE INDEX occurrence_relay_idx ON bifrost_v3_handover_fixture.occurrence (retry_at, occurrence_id) WHERE state = 0;
CREATE INDEX occurrence_pending_tenant_idx ON bifrost_v3_handover_fixture.occurrence (tenant, pool, occurrence_id) WHERE state = 0;
CREATE INDEX occurrence_pending_manual_idx ON bifrost_v3_handover_fixture.occurrence (occurrence_id)
    WHERE state = 0 AND manual_request_id IS NOT NULL;
CREATE INDEX occurrence_automatic_cleanup_idx ON bifrost_v3_handover_fixture.occurrence (settled_at, occurrence_id)
    WHERE state <> 0 AND manual_request_id IS NULL;
CREATE INDEX occurrence_manual_cleanup_idx ON bifrost_v3_handover_fixture.occurrence (settled_at, occurrence_id)
    WHERE state <> 0 AND manual_request_id IS NOT NULL;

CREATE TABLE bifrost_v3_handover_fixture.schedule_manual_receipt (
    occurrence_id text COLLATE "C" PRIMARY KEY CHECK (occurrence_id ~ '^[0-9a-f]{64}$'),
    tenant text COLLATE "C" NOT NULL,
    schedule_id text COLLATE "C" NOT NULL,
    generation uuid NOT NULL,
    schedule_version bigint NOT NULL,
    recorded_at timestamptz NOT NULL,
    admission_deadline timestamptz NOT NULL CHECK (admission_deadline > recorded_at),
    state smallint NOT NULL CHECK (state IN (1, 2, 4)),
    work_id uuid,
    reason text,
    manual_request_id text COLLATE "C" NOT NULL,
    FOREIGN KEY (tenant, schedule_id, generation, schedule_version)
        REFERENCES bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version),
    CHECK ((state = 1) = (work_id IS NOT NULL))
);

CREATE TABLE bifrost_v3_handover_fixture.occurrence_receipt_pin (
    occurrence_id text COLLATE "C" PRIMARY KEY,
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    outcome smallint NOT NULL CHECK (outcome IN (1, 2)),
    work_id uuid,
    rejection_code text COLLATE "C" CHECK (octet_length(rejection_code) BETWEEN 1 AND 128),
    recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    FOREIGN KEY (occurrence_id, pool, tenant) REFERENCES bifrost_v3_handover_fixture.occurrence (occurrence_id, pool, tenant),
    FOREIGN KEY (pool, tenant, work_id) REFERENCES bifrost_v3_handover_fixture.work (pool, tenant, work_id),
    CHECK ((outcome = 1 AND work_id IS NOT NULL AND rejection_code IS NULL)
        OR (outcome = 2 AND work_id IS NULL AND rejection_code IS NOT NULL))
);

CREATE INDEX occurrence_receipt_work_idx ON bifrost_v3_handover_fixture.occurrence_receipt_pin (work_id)
    WHERE work_id IS NOT NULL;

-- Source: lvlup-sw/bifrost-legacy cd3427d9e4b2f3ad84a1c62ae8325801423a0ee4, Parity_Dispatch.sql and Parity_ExternalWait.sql.
CREATE TABLE bifrost_v3_handover_fixture.scheduled_admission_rejection (
    occurrence_id text COLLATE "C" PRIMARY KEY,
    pool text COLLATE "C" NOT NULL,
    tenant text COLLATE "C" NOT NULL,
    outcome integer NOT NULL CHECK (outcome IN (4, 5)),
    portable_input jsonb NOT NULL,
    FOREIGN KEY (occurrence_id, pool, tenant) REFERENCES bifrost_v3_handover_fixture.occurrence (occurrence_id, pool, tenant) ON DELETE CASCADE
);

ALTER TABLE bifrost_v3_handover_fixture.work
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
