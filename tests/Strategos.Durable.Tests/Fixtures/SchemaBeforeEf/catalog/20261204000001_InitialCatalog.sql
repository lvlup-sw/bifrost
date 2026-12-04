CREATE SCHEMA IF NOT EXISTS strategos_recovery;
CREATE TABLE IF NOT EXISTS strategos_recovery.point (
    system_identifier text NOT NULL,
    timeline bigint NOT NULL CHECK (timeline > 0),
    position pg_lsn NOT NULL,
    payload bytea NOT NULL,
    sha256 text NOT NULL CHECK (length(sha256) = 64),
    retain_until timestamptz NOT NULL,
    sealed_at timestamptz NOT NULL,
    PRIMARY KEY (system_identifier, timeline, position),
    CHECK (retain_until > sealed_at)
);
CREATE TABLE IF NOT EXISTS strategos_recovery.artifact_registration (
    id text PRIMARY KEY CHECK (length(id) = 64),
    reference bytea NOT NULL,
    retain_until timestamptz NOT NULL,
    registered_at timestamptz NOT NULL,
    CHECK (retain_until > registered_at)
);
