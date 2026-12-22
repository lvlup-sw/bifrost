-- Single scheduling authority in the disposable settlement fixture.
INSERT INTO gate VALUES (2,7);
CREATE TABLE scheduler(singleton bool PRIMARY KEY CHECK(singleton), term int NOT NULL,
    version bigint NOT NULL, turn int NOT NULL CHECK(turn IN (0,1)));
INSERT INTO scheduler VALUES (true,7,0,0);

-- One exchange and one transaction. No busy or stale item can silently move
-- the cursor. This closed workload requires every ordinal to be new.
CREATE FUNCTION drain(ids int[], attempts int[], expected int, prior bigint, proposed int)
RETURNS TABLE(ord bigint, outcome text, lock_us float8) LANGUAGE plpgsql AS $$
DECLARE
  saved int;
  n int;
BEGIN
  SELECT turn INTO STRICT saved FROM scheduler WHERE singleton AND term=expected
    AND version=prior FOR UPDATE;
  IF proposed IS DISTINCT FROM coalesce((
      SELECT 1-j.tenant FROM unnest(ids) WITH ORDINALITY a(id,pos)
      JOIN job j USING(id) WHERE j.tenant<>2 ORDER BY pos DESC LIMIT 1),saved)
  THEN RAISE EXCEPTION 'wrong turn'; END IF;
  RETURN QUERY SELECT f.* FROM finish(ids,attempts,expected) f WHERE f.outcome='accepted';
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n<>cardinality(ids) THEN RAISE EXCEPTION 'incomplete batch'; END IF;
  UPDATE scheduler SET version=version+1, turn=proposed WHERE singleton;
END $$;
