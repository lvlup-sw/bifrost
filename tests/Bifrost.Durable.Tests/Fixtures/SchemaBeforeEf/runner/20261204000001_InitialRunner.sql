CREATE SCHEMA IF NOT EXISTS strategos_worker_runner;
CREATE TABLE IF NOT EXISTS strategos_worker_runner.launch (
    launch_id uuid PRIMARY KEY,
    request jsonb NOT NULL,
    deployment jsonb,
    stopping boolean NOT NULL DEFAULT false,
    tombstone jsonb,
    CHECK (stopping OR deployment IS NOT NULL),
    CHECK (tombstone IS NULL OR stopping)
);
