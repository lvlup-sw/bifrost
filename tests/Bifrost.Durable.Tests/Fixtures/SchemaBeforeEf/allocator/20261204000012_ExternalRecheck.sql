ALTER TABLE strategos_allocation.intent ADD COLUMN external_recheck_at timestamptz;

INSERT INTO strategos_allocation.migration(version) VALUES (12);
