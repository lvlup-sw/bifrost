-- Disposable three-cell fixture. The driver supplies confirmed messages
-- and serializes control barriers. No SQL transaction spans two clusters.
CREATE TABLE directory(id int PRIMARY KEY, home int, epoch int DEFAULT 0);
CREATE TABLE budget(version int, frozen int);
CREATE TABLE origins(id int PRIMARY KEY, phase int, result text);
CREATE TABLE gate(id int PRIMARY KEY, epoch int, state text);
CREATE TABLE cursor_row(id int PRIMARY KEY, phase int, payload bytea, pin int);
CREATE TABLE inbox(id int PRIMARY KEY, fingerprint text, starts int CHECK (starts=1));
CREATE TABLE reply(id int PRIMARY KEY, result text);
CREATE TABLE permits(unit int PRIMARY KEY, owner_version int, status text);
CREATE TABLE transfer(serial int PRIMARY KEY, unit int, src int, dst int, version int);
CREATE TABLE jobs(id int PRIMARY KEY, unit int UNIQUE REFERENCES permits,
                  epoch int, version int, attempt int UNIQUE);
CREATE TABLE promotion(term int);
INSERT INTO promotion VALUES (0);

CREATE FUNCTION acquire(i int, e int, u int, v int) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  PERFORM FROM gate WHERE id=i AND epoch=e AND state='open' FOR SHARE;
  IF NOT FOUND THEN RETURN false; END IF;
  PERFORM FROM cursor_row WHERE id=i AND phase=2 FOR UPDATE;
  IF NOT FOUND THEN RETURN false; END IF;
  PERFORM FROM permits WHERE unit=u AND status='owned' FOR UPDATE;
  IF NOT FOUND OR EXISTS (SELECT FROM jobs WHERE unit=u) THEN RETURN false; END IF;
  UPDATE cursor_row SET phase=3 WHERE id=i AND phase=2 AND EXISTS (SELECT FROM inbox WHERE id=i);
  IF NOT FOUND THEN RETURN false; END IF;
  INSERT INTO jobs VALUES (i,u,e,v,100+i);
  RETURN true;
END $$;

-- A combiner may submit multiple outcomes. Lock by id, validate each
-- attempt and distinguish evidence-based reconciliation from normal finish.
CREATE FUNCTION finish(ids int[], attempts int[], evidence boolean) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE j jobs; n int := 0;
BEGIN
  FOR j IN SELECT * FROM jobs WHERE id=ANY(ids) ORDER BY id FOR UPDATE LOOP
    IF NOT EXISTS (SELECT FROM unnest(ids,attempts) AS t(i,a)
                   WHERE i=j.id AND a=j.attempt) THEN CONTINUE; END IF;
    UPDATE cursor_row SET phase=6 WHERE id=j.id
       AND phase=CASE WHEN evidence THEN 5 ELSE 4 END;
    IF NOT FOUND THEN CONTINUE; END IF;
    DELETE FROM jobs WHERE id=j.id;
    INSERT INTO reply SELECT id,md5(payload) FROM cursor_row WHERE id=j.id;
    n := n+1;
  END LOOP;
  RETURN n;
END $$;

-- Source and destination keep separate immutable records for serial 42.
CREATE FUNCTION credit(s int, u int, a int, b int, v int) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
  IF (s,u,a,b,v) IS DISTINCT FROM (42,3,0,2,1) THEN RETURN false; END IF;
  INSERT INTO transfer VALUES (s,u,a,b,v) ON CONFLICT DO NOTHING;
  IF NOT FOUND THEN RETURN false; END IF;
  INSERT INTO permits VALUES (u,1,'owned');
  RETURN true;
END $$;
