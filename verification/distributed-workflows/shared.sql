-- Disposable reference fixture, one tenant. Bucket 7 has two independent
-- calls under a single gate. The driver carries confirmed control messages.
CREATE TABLE site (cell int PRIMARY KEY);
CREATE TABLE authority (bucket int PRIMARY KEY, home int, epoch int, fenced bool,
                        required pg_lsn, timeline int, winner int DEFAULT 0);
CREATE TABLE local_gate (bucket int PRIMARY KEY, epoch int, term int, opened bool,
                         resize int DEFAULT 0);
CREATE TABLE invocation (bucket int REFERENCES local_gate, id int, payload bytea,
                         digest text, pin int, revision int, PRIMARY KEY(bucket,id));
CREATE TABLE charge (id int PRIMARY KEY, unit int UNIQUE, attempt int, uncertain bool);
CREATE TABLE receipt (id int PRIMARY KEY, attempt int, digest text);
CREATE TABLE results (id int PRIMARY KEY, digest text);
CREATE TABLE parent (remaining int CHECK(remaining >= 0), wakes int CHECK(wakes <= 1));
CREATE TABLE reserve (unit int PRIMARY KEY, version int, state text);
CREATE TABLE certificates (hop int, unit int, kind text, src int, dst int,
                           PRIMARY KEY(hop,unit,kind));

-- The election service has authenticated the replica and compared system
-- identity. A successful update is the only permission to promote.
CREATE FUNCTION compete(c int, lsn pg_lsn, lineage int) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
  UPDATE authority SET winner=c WHERE bucket=7 AND winner=0 AND fenced
      AND c IN (1,2) AND timeline=lineage AND required <= lsn;
  RETURN FOUND;
END $$;

CREATE FUNCTION debit(h int) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
  IF h NOT IN (1,2) OR NOT EXISTS (SELECT FROM site WHERE cell=h-1) THEN RETURN false; END IF;
  PERFORM FROM reserve ORDER BY unit FOR UPDATE;
  IF (SELECT count(*) FROM reserve WHERE version=h-1 AND state='owned') <> 3
     OR EXISTS (SELECT FROM charge) THEN RETURN false; END IF;
  UPDATE reserve SET state='sent';
  INSERT INTO certificates SELECT h,unit,'debit',h-1,h FROM reserve;
  RETURN true;
END $$;

-- Fixed predecessor chain and exact ordered manifest for this experiment.
CREATE FUNCTION receive(h int, source_cell int, destination int, units int[]) RETURNS bool
LANGUAGE plpgsql AS $$
BEGIN
  IF h NOT IN (1,2) OR NOT EXISTS (SELECT FROM site WHERE cell=destination)
     OR (source_cell,destination,units) IS DISTINCT FROM
     (h-1,h,ARRAY[1,2,3]) THEN RETURN false; END IF;
  IF EXISTS (SELECT FROM certificates WHERE hop=h AND kind='credit') THEN RETURN false; END IF;
  INSERT INTO certificates SELECT h,u,'credit',source_cell,destination FROM unnest(units) u;
  INSERT INTO reserve SELECT u,h,'owned' FROM unnest(units) u;
  RETURN true;
END $$;

CREATE FUNCTION dispatch(i int, e int, t int, program int, rev int) RETURNS bool
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM FROM local_gate WHERE bucket=7 AND opened AND epoch=e AND term=t AND resize<>1 FOR SHARE;
  IF NOT FOUND THEN RETURN false; END IF;
  PERFORM FROM invocation WHERE bucket=7 AND id=i AND pin=program AND revision=rev FOR UPDATE;
  IF NOT FOUND OR rev<>0 THEN RETURN false; END IF;
  PERFORM FROM reserve WHERE unit=i AND state='owned' AND version=2 FOR UPDATE;
  IF NOT FOUND THEN RETURN false; END IF;
  UPDATE invocation SET revision=1 WHERE bucket=7 AND id=i;
  INSERT INTO charge VALUES(i,i,100+i,false);
  RETURN true;
END $$;

-- Each input has an ordinal. Repeated valid ordinals share a receipt.
-- The gate is held through commit. Work and evidence are one SQL statement.
CREATE FUNCTION settle(ids int[], attempts int[], e int, t int, program int, evidence bool)
RETURNS TABLE(ordinal bigint, outcome text) LANGUAGE plpgsql AS $$
BEGIN
  IF cardinality(ids) IS DISTINCT FROM cardinality(attempts) THEN RAISE EXCEPTION 'shape'; END IF;
  PERFORM FROM local_gate WHERE bucket=7 AND opened AND epoch=e AND term=t FOR SHARE;
  IF NOT FOUND THEN
    RETURN QUERY SELECT n,'stale'::text FROM unnest(ids) WITH ORDINALITY AS a(i,n);
    RETURN;
  END IF;
  PERFORM FROM invocation WHERE bucket=7 AND id=ANY(ids) ORDER BY id FOR UPDATE;
  RETURN QUERY
    WITH input AS MATERIALIZED (
      SELECT * FROM unnest(ids,attempts) WITH ORDINALITY AS a(i,attempt,n)
    ), accepted AS (
      DELETE FROM charge c USING invocation v
      WHERE v.bucket=7 AND v.id=c.id AND v.revision=1 AND v.pin=program
        AND c.uncertain=evidence
        AND EXISTS (SELECT FROM input a WHERE a.i=c.id AND a.attempt=c.attempt)
      RETURNING c.id,c.attempt
    ), advanced AS (
      UPDATE invocation v SET revision=2 FROM accepted a WHERE v.bucket=7 AND a.id=v.id
      RETURNING v.id,a.attempt,v.digest
    ), saved AS (
      INSERT INTO receipt SELECT * FROM advanced RETURNING id,attempt
    )
    SELECT a.n,CASE WHEN s.id IS NOT NULL THEN 'accepted'
                    WHEN r.id IS NOT NULL THEN 'replay' ELSE 'stale' END
    FROM input a LEFT JOIN saved s ON s.id=a.i AND s.attempt=a.attempt
    LEFT JOIN receipt r ON r.id=a.i AND r.attempt=a.attempt
    ORDER BY a.n;
END $$;

-- Only newly inserted IDs count toward the common parent.
CREATE FUNCTION relay(items jsonb) RETURNS int LANGUAGE plpgsql AS $$
DECLARE added int;
BEGIN
  PERFORM FROM parent FOR UPDATE;
  IF EXISTS (SELECT FROM jsonb_to_recordset(items) a(id int,digest text)
             JOIN results r USING(id) WHERE r.digest IS DISTINCT FROM a.digest)
     OR EXISTS (SELECT FROM jsonb_to_recordset(items) a(id int,digest text)
                GROUP BY id HAVING count(DISTINCT digest)>1) THEN RETURN -1; END IF;
  WITH fresh AS (
    INSERT INTO results SELECT DISTINCT id,digest FROM jsonb_to_recordset(items) a(id int,digest text)
      ON CONFLICT DO NOTHING RETURNING id
  ) SELECT count(*) INTO added FROM fresh;
  UPDATE parent SET remaining=remaining-added,
    wakes=wakes+CASE WHEN remaining=added AND added>0 THEN 1 ELSE 0 END;
  RETURN added;
END $$;

-- Compare a set-based chunk reservation with disjoint, overlapping grants.
-- Repeat IDs collapse before locking. A missing unit aborts the whole chunk.
CREATE FUNCTION reserve_chunk(ids int[], e int, t int, program int) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE n int;
BEGIN
  SELECT count(DISTINCT id) INTO n FROM unnest(ids) id;
  PERFORM FROM local_gate WHERE bucket=7 AND epoch=e AND term=t AND opened AND resize<>1 FOR SHARE;
  IF NOT FOUND THEN RETURN 0; END IF;
  PERFORM FROM invocation WHERE bucket=7 AND revision=0 AND pin=program AND id=ANY(ids)
    ORDER BY id FOR UPDATE;
  IF (SELECT count(*) FROM invocation WHERE bucket=7 AND revision=0 AND pin=program AND id=ANY(ids))<>n
     THEN RETURN 0; END IF;
  PERFORM FROM reserve WHERE unit=ANY(ids) ORDER BY unit FOR UPDATE;
  IF (SELECT count(*) FROM reserve WHERE version=2 AND state='owned' AND unit=ANY(ids))<>n
     THEN RETURN 0; END IF;
  WITH granted AS (
    UPDATE invocation SET revision=1 WHERE bucket=7 AND id=ANY(ids) RETURNING id
  ) INSERT INTO charge SELECT id,id,100+id,false FROM granted;
  RETURN n;
END $$;
CREATE TABLE program (pin int PRIMARY KEY, bytes text NOT NULL);
INSERT INTO program VALUES(17,'{"opcode":"dispatch","result":"digest"}');
