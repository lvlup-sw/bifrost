-- Disposable refinement fixture only. One serialization domain for the
-- confirmed decisions, not the proposed distributed control service.
CREATE TABLE ctl (catalog int, version int, high int);
INSERT INTO ctl VALUES (0,0,2);
CREATE TABLE route (bucket int PRIMARY KEY, cell int, epoch int);
INSERT INTO route VALUES (0,0,0),(1,1,0);
CREATE TABLE rights (unit int PRIMARY KEY, ord int GENERATED ALWAYS AS IDENTITY);
INSERT INTO rights(unit) VALUES (2),(1);
CREATE TABLE receipt (attempt int PRIMARY KEY, ord int GENERATED ALWAYS AS IDENTITY);
CREATE TABLE job (bucket int PRIMARY KEY REFERENCES route, unit int UNIQUE REFERENCES rights,
                  cell int, epoch int, pin int, version int, attempt int UNIQUE REFERENCES receipt);

CREATE FUNCTION grant_job(b int, u int, c int, e int, k int, v int, a int)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 FROM ctl FOR SHARE;
  PERFORM 1 FROM route WHERE bucket=b FOR UPDATE;
  PERFORM 1 FROM rights WHERE unit=u FOR UPDATE;
  IF NOT FOUND OR NOT EXISTS (SELECT FROM ctl WHERE catalog=k AND version=v)
    OR NOT EXISTS (SELECT FROM route WHERE bucket=b AND cell=c AND epoch=e)
    OR EXISTS (SELECT FROM job WHERE bucket=b OR unit=u) THEN RETURN false; END IF;
  INSERT INTO receipt(attempt) VALUES (a) ON CONFLICT DO NOTHING;
  IF NOT FOUND THEN RETURN false; END IF;
  INSERT INTO job VALUES(b,u,c,e,k,v,a);
  RETURN true;
END $$;

CREATE FUNCTION move_bucket(b int,c int,e int,d int) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 FROM ctl FOR SHARE;
  PERFORM 1 FROM route WHERE bucket=b FOR UPDATE;
  IF EXISTS (SELECT FROM job WHERE bucket=b) THEN RETURN false; END IF;
  UPDATE route SET cell=d,epoch=e+1 WHERE bucket=b AND cell=c AND epoch=e;
  RETURN FOUND;
END $$;

CREATE FUNCTION settle(b int,u int,c int,e int,k int,v int,a int)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM job WHERE (bucket,unit,cell,epoch,pin,version,attempt)=(b,u,c,e,k,v,a);
  RETURN FOUND;
END $$;

CREATE FUNCTION resize(u int, expected int) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE n int;
BEGIN
  SELECT high+1 INTO n FROM ctl WHERE version=expected FOR UPDATE;
  IF NOT FOUND THEN RETURN false; END IF;
  IF u=0 THEN
    INSERT INTO rights(unit) VALUES(n);
    UPDATE ctl SET high=n,version=version+1;
  ELSE
    IF EXISTS (SELECT FROM job WHERE unit=u) THEN RETURN false; END IF;
    DELETE FROM rights WHERE unit=u;
    IF NOT FOUND THEN RETURN false; END IF;
    UPDATE ctl SET version=version+1;
  END IF;
  RETURN true;
END $$;

CREATE FUNCTION activate(k int) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  UPDATE ctl SET catalog=catalog+1 WHERE catalog=k;
  RETURN FOUND;
END $$;

CREATE VIEW snapshot AS SELECT json_build_array(
  (SELECT json_agg(ARRAY[cell,epoch] ORDER BY bucket) FROM route),
  catalog,version,(SELECT json_agg(unit ORDER BY ord DESC) FROM rights),high,
  (SELECT json_agg(ARRAY[bucket,unit,cell,epoch,pin,version,attempt] ORDER BY ord DESC)
     FROM job JOIN receipt USING(attempt)),
  (SELECT json_agg(attempt ORDER BY ord DESC) FROM receipt)) AS image FROM ctl;
