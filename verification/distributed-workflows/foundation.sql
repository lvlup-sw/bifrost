-- Disposable verification schema. One installed scope, one immutable binding
-- table, a single three-arm barrier and one revision per logical command.
CREATE ROLE submitter;
CREATE TABLE installation(singleton bool PRIMARY KEY CHECK(singleton),
    epoch int NOT NULL, term int NOT NULL, opened bool NOT NULL);
INSERT INTO installation VALUES (true,1,1,true);
CREATE TABLE binding(selector int PRIMARY KEY, domain_id int NOT NULL);
INSERT INTO binding VALUES (1,10),(2,10),(3,11);
CREATE TABLE job(
    id int PRIMARY KEY, op int NOT NULL CHECK(op BETWEEN 1 AND 17),
    scope int NOT NULL DEFAULT 1, aux int NOT NULL DEFAULT 2,
    negative_key int NOT NULL DEFAULT 1, cancel_key int NOT NULL DEFAULT 2,
    grammar int NOT NULL DEFAULT 5, target_rank int NOT NULL DEFAULT 1,
    generation int NOT NULL DEFAULT 1, revision int NOT NULL DEFAULT 0,
    nonce int NOT NULL DEFAULT 7, expiry timestamptz NOT NULL DEFAULT 'infinity');
INSERT INTO job(id,op) SELECT i,i FROM generate_series(1,17) i;
INSERT INTO job(id,op) VALUES (18,8),(19,8),(20,3),(21,7),(22,12),(23,6),
    (24,13),(25,6),(26,3),(27,3),(28,3),(29,3),(30,3),(31,3);
UPDATE job SET aux=3 WHERE id=21;
UPDATE job SET negative_key=3 WHERE id=22;
UPDATE job SET cancel_key=3 WHERE id=23;
UPDATE job SET target_rank=2 WHERE id=24;
UPDATE job SET grammar=4 WHERE id=25;
UPDATE job SET aux=4 WHERE id=26;
UPDATE job SET expiry='-infinity' WHERE id=27;
UPDATE job SET nonce=8 WHERE id=28;
UPDATE job SET generation=2 WHERE id=29;

CREATE TABLE receipt(id int PRIMARY KEY REFERENCES job, slot int NOT NULL,
    sample timestamptz NOT NULL);
CREATE TABLE obligation(id int PRIMARY KEY REFERENCES receipt, kind int NOT NULL);
CREATE INDEX pending ON obligation(kind,id);
CREATE TABLE outbox(id int PRIMARY KEY REFERENCES receipt, kind int NOT NULL);
CREATE TABLE ledger(id int PRIMARY KEY REFERENCES receipt, kind int NOT NULL);
CREATE TABLE barrier(id int PRIMARY KEY, remaining int NOT NULL CHECK(remaining>=0));
INSERT INTO barrier VALUES (1,3);
CREATE TABLE parent(id int PRIMARY KEY, rev int NOT NULL);
INSERT INTO parent VALUES (1,0);
-- A foreign key to the busy parent would take FOR KEY SHARE and block.
CREATE TABLE wake(id int PRIMARY KEY REFERENCES barrier);
CREATE TABLE journal(id int PRIMARY KEY, term int NOT NULL, fingerprint text NOT NULL);

CREATE FUNCTION eligible(sample timestamptz, expiry timestamptz) RETURNS bool
LANGUAGE sql IMMUTABLE STRICT AS 'SELECT $1 < $2';

-- Volatile at READ COMMITTED. After gate acquisition a new statement
-- reads the installation, including on the missing-row path.
CREATE FUNCTION drain(ids int[], route int, ticket int, caller bool DEFAULT false,
                       claimed int DEFAULT 10, manifest int DEFAULT 5)
RETURNS TABLE(ordinal int, outcome text)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE
    held int[];
    t timestamptz;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'requires READ COMMITTED';
    END IF;
    IF cardinality(ids) NOT BETWEEN 1 AND 128 OR array_ndims(ids) <> 1
        OR array_position(ids,NULL) IS NOT NULL OR ids IS NULL THEN
        RAISE EXCEPTION 'invalid input';
    END IF;
    PERFORM pg_advisory_xact_lock_shared(40601);
    IF NOT EXISTS (SELECT FROM installation WHERE opened AND epoch=route AND term=ticket) THEN
        RETURN QUERY SELECT i::int,'route' FROM generate_series(1,cardinality(ids)) i;
        RETURN;
    END IF;
    SELECT coalesce(array_agg(id),'{}') INTO held FROM
        (SELECT id FROM job WHERE id=ANY(ids) ORDER BY id FOR UPDATE SKIP LOCKED) l;
    IF EXISTS (SELECT FROM job WHERE id=ANY(held) AND op=8) THEN
        PERFORM FROM barrier WHERE id=1 FOR UPDATE;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing barrier'; END IF;
    END IF;
    t := clock_timestamp();
    RETURN QUERY
    WITH src AS (
        SELECT k, pos::int AS n, min(pos) OVER (PARTITION BY k) AS first
        FROM unnest(ids) WITH ORDINALITY a(k,pos)
    ), accepted AS (
        UPDATE job j SET revision=revision+1
        FROM binding root, binding auxkey, binding neg, binding cancel
        WHERE j.id=ANY(held) AND j.generation=1 AND revision=0 AND nonce=7
          AND root.selector=j.scope AND root.domain_id=claimed AND claimed=10
          AND auxkey.selector=j.aux AND neg.selector=j.negative_key
          AND cancel.selector=j.cancel_key
          AND auxkey.domain_id=root.domain_id AND neg.domain_id=root.domain_id
          AND cancel.domain_id=root.domain_id
          AND grammar=5 AND grammar=manifest AND (op<>13 OR target_rank<2)
          AND eligible(t,expiry) AND (NOT caller OR op=3)
        RETURNING j.id,j.op
    ), saved AS (
        INSERT INTO receipt SELECT id,CASE op WHEN 1 THEN 1 WHEN 2 THEN 2
                    WHEN 17 THEN 3 ELSE 0 END,t FROM accepted RETURNING id
    ), pending AS (
        INSERT INTO obligation SELECT id, CASE
            WHEN op IN (1,2) THEN 1 WHEN op=3 THEN 2 WHEN op=4 THEN 3 WHEN op=5 THEN 4
            WHEN op IN (6,13) THEN 5 WHEN op=7 THEN 6 WHEN op=8 THEN 7
            WHEN op IN (9,10) THEN 8 WHEN op IN (12,14) THEN 9
            WHEN op=15 THEN 10 WHEN op=17 THEN 11 END
        FROM accepted WHERE op NOT IN (11,16)
    ), messages AS (
        INSERT INTO outbox SELECT id,op-11 FROM accepted WHERE op IN (12,13,14)
    ), effects AS (
        INSERT INTO ledger SELECT id,op-8 FROM accepted WHERE op IN (9,10)
    ), delta AS (
        SELECT count(*) AS arms FROM accepted WHERE op=8
    ), changed AS (
        UPDATE barrier SET remaining=remaining-delta.arms FROM delta
        WHERE id=1 AND delta.arms>0 RETURNING id,remaining
    ), notify_parent AS (
        INSERT INTO wake SELECT id FROM changed WHERE remaining=0
    )
    SELECT n,CASE WHEN saved.id IS NOT NULL AND n=first THEN 'ok'
                  WHEN NOT (k=ANY(held)) AND EXISTS (SELECT FROM job WHERE id=k) THEN 'busy'
                  ELSE 'stale' END FROM src LEFT JOIN saved ON saved.id=k ORDER BY n;

END $$;
REVOKE ALL ON FUNCTION drain(int[],int,int,bool,int,int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION drain(int[],int,int,bool,int,int) TO submitter;

-- Only the trusted runtime may choose the fast path. An enlisted caller
-- cannot opt into direct grants by changing the caller flag.
CREATE ROLE enlisted;
CREATE FUNCTION enqueue_only(ids int[], route int, ticket int)
RETURNS TABLE(ordinal int, outcome text)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp
AS 'SELECT * FROM public.drain($1,$2,$3,true)';
REVOKE ALL ON FUNCTION enqueue_only(int[],int,int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION enqueue_only(int[],int,int) TO enlisted;
