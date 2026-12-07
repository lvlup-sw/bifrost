ALTER TABLE bifrost_allocation.intent
    ADD COLUMN fairness_key text COLLATE "C" CHECK (octet_length(fairness_key) <= 512);

ALTER TABLE bifrost_allocation.pool
    ADD COLUMN fairness_pending integer CHECK (fairness_pending > 0),
    ADD COLUMN fairness_concurrency integer CHECK (fairness_concurrency > 0),
    ADD CHECK ((fairness_pending IS NULL) = (fairness_concurrency IS NULL));

CREATE INDEX intent_open_fairness ON bifrost_allocation.intent (pool, tenant, fairness_key)
    WHERE fairness_key IS NOT NULL AND work_id IS NOT NULL AND outcome_kind IS NULL;

INSERT INTO bifrost_allocation.migration(version) VALUES (6);
