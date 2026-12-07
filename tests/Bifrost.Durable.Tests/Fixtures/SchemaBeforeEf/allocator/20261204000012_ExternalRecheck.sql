ALTER TABLE bifrost_allocation.intent ADD COLUMN external_recheck_at timestamptz;

INSERT INTO bifrost_allocation.migration(version) VALUES (12);
