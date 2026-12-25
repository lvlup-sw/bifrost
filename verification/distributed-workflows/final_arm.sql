\ir foundation.sql

-- The cursor is part of the same transaction as the accepted arms.
-- A duplicate-only round must not change it.
CREATE TABLE delivery_cursor (
    singleton boolean PRIMARY KEY CHECK (singleton),
    last_ordinal integer NOT NULL
);
INSERT INTO delivery_cursor VALUES(true,0);

CREATE FUNCTION combine_arms(ids integer[], ticket integer) RETURNS integer[]
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    last_ok integer;
    results integer[];
BEGIN
    SELECT max(ordinal) FILTER (WHERE outcome = 'ok'),
           array_agg(CASE outcome WHEN 'stale' THEN 0 WHEN 'ok' THEN 1
                         WHEN 'busy' THEN 2 WHEN 'route' THEN 3 END ORDER BY ordinal)
      INTO last_ok, results
      FROM drain(ids, 1, ticket);

    IF last_ok IS NOT NULL THEN
        UPDATE delivery_cursor SET last_ordinal=last_ok;
    END IF;
    RETURN results;
END $$;

CREATE VIEW arm_snapshot AS
SELECT json_build_array(
    (SELECT count(*) FROM receipt WHERE id=8),
    (SELECT count(*) FROM receipt WHERE id=18),
    (SELECT count(*) FROM receipt WHERE id=19),
    (SELECT count(*) FROM receipt WHERE id=30),
    (SELECT remaining FROM barrier),
    (SELECT count(*) FROM wake), last_ordinal) AS image
FROM delivery_cursor;
