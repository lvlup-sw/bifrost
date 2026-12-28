-- Terminal fixture only. A scalar is sufficient precisely because partial
-- acceptance aborts. The ordinary finish path still diagnoses Busy and replay.
CREATE FUNCTION compact_drain(ids int[], attempts int[], expected int, prior bigint, proposed int)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  saved int;
  actual int;
  n int;
BEGIN
  IF cardinality(ids) IS NULL OR cardinality(ids) NOT BETWEEN 1 AND 128
     OR cardinality(attempts) IS DISTINCT FROM cardinality(ids)
  THEN RAISE EXCEPTION 'invalid batch'; END IF;

  PERFORM FROM scheduler WHERE singleton FOR UPDATE;
  SELECT turn INTO STRICT saved FROM scheduler WHERE singleton AND term=expected
    AND version=prior;
  PERFORM FROM gate ORDER BY tenant FOR SHARE;
  PERFORM FROM job WHERE id=ANY(ids) ORDER BY id FOR NO KEY UPDATE SKIP LOCKED;
  GET DIAGNOSTICS n = ROW_COUNT;
  -- Distinct locked target count proves both coverage and uniqueness.
  IF n<>cardinality(ids) THEN RAISE EXCEPTION 'incomplete batch'; END IF;

  -- Fresh statement under the locks. No second job lookup for the turn.
  WITH advanced AS (
    UPDATE job j SET revision=2
    FROM unnest(ids,attempts) WITH ORDINALITY a(id,attempt,pos), gate g
    WHERE j.id=a.id AND j.attempt=a.attempt AND j.revision=1
      AND j.tenant=g.tenant AND g.term=expected
    RETURNING j.id,j.attempt,j.tenant,md5(j.payload) AS digest,a.pos
  ), saved_rows AS (
    INSERT INTO receipt SELECT id,attempt,tenant,digest FROM advanced RETURNING id
  )
  SELECT (SELECT count(*) FROM saved_rows),
         coalesce(1-(array_agg(tenant ORDER BY pos DESC) FILTER (WHERE tenant<>2))[1],saved)
  INTO n,actual FROM advanced;
  -- Stale claims and replays cannot create a full receipt set.
  IF n<>cardinality(ids) THEN RAISE EXCEPTION 'incomplete batch'; END IF;
  IF proposed IS DISTINCT FROM actual THEN RAISE EXCEPTION 'wrong turn'; END IF;
  UPDATE scheduler SET version=version+1, turn=actual WHERE singleton
    RETURNING version INTO STRICT prior;
  RETURN prior;
END $$;
