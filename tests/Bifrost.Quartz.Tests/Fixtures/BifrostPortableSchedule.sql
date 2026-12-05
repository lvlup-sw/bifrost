-- Source: lvlup-sw/bifrost-legacy cd3427d9e4b2f3ad84a1c62ae8325801423a0ee4, Parity_Inbox.sql and Parity_Scheduling.sql.
CREATE SCHEMA bifrost_v3_handover_fixture;
CREATE TABLE bifrost_v3_handover_fixture.runtime_namespace (
    singleton boolean PRIMARY KEY CHECK (singleton),
    namespace_name text COLLATE "C" NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version > 0),
    provider text COLLATE "C" NOT NULL CHECK (provider = 'postgresql'),
    generation uuid NOT NULL UNIQUE
);
CREATE TABLE bifrost_v3_handover_fixture.schedule_namespace (
    singleton boolean PRIMARY KEY CHECK (singleton),
    scheduler_name text COLLATE "C" NOT NULL,
    runtime_generation uuid NOT NULL REFERENCES bifrost_v3_handover_fixture.runtime_namespace (generation),
    provider text COLLATE "C" NOT NULL CHECK (provider = 'postgresql')
);

CREATE TABLE bifrost_v3_handover_fixture.schedule_revision (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    schedule_id text COLLATE "C" NOT NULL CHECK (octet_length(schedule_id) BETWEEN 1 AND 256),
    generation uuid NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    pool text COLLATE "C" NOT NULL CHECK (octet_length(pool) BETWEEN 1 AND 128),
    definition jsonb NOT NULL CHECK (jsonb_typeof(definition) = 'object'),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (tenant, schedule_id, generation, version),
    UNIQUE (tenant, schedule_id, generation, version, pool)
);

CREATE TABLE bifrost_v3_handover_fixture.schedule (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    schedule_id text COLLATE "C" NOT NULL CHECK (octet_length(schedule_id) BETWEEN 1 AND 256),
    generation uuid NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    lifecycle smallint NOT NULL CHECK (lifecycle BETWEEN 0 AND 3),
    anchor_at timestamptz NOT NULL,
    jitter_seed uuid NOT NULL,
    wake_revision uuid NOT NULL,
    nominal_at timestamptz,
    due_at timestamptz,
    ordinal bigint CHECK (ordinal >= 0),
    late_range jsonb,
    definition_version bigint GENERATED ALWAYS AS (CASE WHEN lifecycle <> 3 THEN version END) STORED,
    PRIMARY KEY (tenant, schedule_id),
    FOREIGN KEY (tenant, schedule_id, generation, definition_version)
        REFERENCES bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version),
    CHECK ((nominal_at IS NULL) = (due_at IS NULL) AND (due_at IS NULL) = (ordinal IS NULL)),
    CHECK (lifecycle NOT IN (2, 3) OR due_at IS NULL),
    CHECK (late_range IS NULL OR (due_at IS NOT NULL AND jsonb_typeof(late_range) = 'object'))
);
