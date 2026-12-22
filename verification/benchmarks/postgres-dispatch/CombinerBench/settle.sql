-- Disposable, precharged terminal runs. Only the locked subset can advance.
CREATE TABLE gate(tenant int PRIMARY KEY, term int NOT NULL);
INSERT INTO gate VALUES (0,7),(1,7);
CREATE TABLE job(id int PRIMARY KEY, tenant int REFERENCES gate, attempt int,
                 revision int, payload bytea);
CREATE TABLE receipt(id int PRIMARY KEY, attempt int, tenant int, digest text);
CREATE FUNCTION finish(ids int[], attempts int[], expected int)
RETURNS TABLE(ord bigint, outcome text, lock_us float8) LANGUAGE plpgsql AS $$
DECLARE
  locked int[];
  since timestamptz := clock_timestamp();
  elapsed float8;
BEGIN
  IF cardinality(ids) NOT BETWEEN 1 AND 128 OR cardinality(ids) <> cardinality(attempts)
     OR cardinality(ids) <> (SELECT count(DISTINCT i) FROM unnest(ids) i)
  THEN RAISE EXCEPTION 'invalid batch'; END IF;
  PERFORM FROM gate ORDER BY tenant FOR SHARE;
  SELECT array_agg(id) INTO locked FROM
    (SELECT id FROM job WHERE id=ANY(ids) ORDER BY id FOR NO KEY UPDATE SKIP LOCKED) q;
  elapsed := 1000000 * extract(epoch FROM clock_timestamp()-since);
  RETURN QUERY
    WITH input AS MATERIALIZED (
      SELECT * FROM unnest(ids,attempts) WITH ORDINALITY AS a(i,attempt,n)
    ), advanced AS (
      UPDATE job j SET revision=2 FROM input a, gate g
      WHERE j.id=a.i AND j.id=ANY(locked) AND j.attempt=a.attempt AND j.revision=1
        AND g.tenant=j.tenant AND g.term=expected
      RETURNING j.id,j.attempt,j.tenant,md5(j.payload) AS digest
    ), saved AS (
      INSERT INTO receipt SELECT * FROM advanced RETURNING id
    )
    SELECT a.n, CASE WHEN s.id IS NOT NULL THEN 'accepted'
                     WHEN r.id IS NOT NULL THEN 'replay'
                     WHEN j.id IS NULL THEN 'missing'
                     WHEN NOT coalesce(a.i=ANY(locked),false) THEN 'busy'
                     ELSE 'stale' END, elapsed
    FROM input a LEFT JOIN saved s ON s.id=a.i
    LEFT JOIN receipt r ON r.id=a.i AND r.attempt=a.attempt
    LEFT JOIN job j ON j.id=a.i ORDER BY a.n;
END $$;
