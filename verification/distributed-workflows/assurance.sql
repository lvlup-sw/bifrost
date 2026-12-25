\ir foundation.sql
-- One deployment plan. Voters are controller identities. The protected
-- directory serializes their ballots and the install CAS, not the clients.
CREATE TABLE council(singleton bool PRIMARY KEY CHECK(singleton), config int NOT NULL,
    term int NOT NULL, boot bigint, winner int, system_id bigint, timeline int, required pg_lsn);
INSERT INTO council VALUES(true,0,1,NULL,NULL,NULL,NULL,NULL);
CREATE TABLE ballot(config int, term int, voter int CHECK(voter BETWEEN 1 AND 4),
    motion int NOT NULL, PRIMARY KEY(config,term,voter));
CREATE TABLE cut(config int PRIMARY KEY, signers int[] NOT NULL);
CREATE TABLE exclusion(config int, term int, boot bigint, system_id bigint, timeline int, replayed pg_lsn,
    PRIMARY KEY(config,term,boot));
-- Immutable election evidence, independent of later supervisor observations.
CREATE TABLE elected(config int, term int, boot bigint NOT NULL, candidate int NOT NULL,
    system_id bigint NOT NULL, timeline int NOT NULL, required pg_lsn NOT NULL,
    replayed pg_lsn NOT NULL CHECK(replayed>=required), signers int[] NOT NULL,
    PRIMARY KEY(config,term));
CREATE ROLE voter_1 LOGIN;
CREATE ROLE voter_2 LOGIN;
CREATE ROLE voter_3 LOGIN;
CREATE ROLE voter_4 LOGIN;
CREATE FUNCTION vote(e int, t int, who int, choice int) RETURNS bool
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
BEGIN
    IF session_user IS DISTINCT FROM ('voter_'||who)::name THEN RETURN false; END IF;
    PERFORM FROM council WHERE config=e AND term=t AND winner IS NULL
      AND ((e<2 AND choice=0) OR (e=2 AND who IN (2,3,4) AND choice IN (4,5))) FOR SHARE;
    IF NOT FOUND THEN RETURN false; END IF;
    INSERT INTO ballot VALUES(e,t,who,choice) ON CONFLICT DO NOTHING;
    RETURN FOUND;
END $$;
CREATE FUNCTION decide(e int, t int, choice int) RETURNS bool
LANGUAGE plpgsql AS $$
DECLARE old_count int; new_count int; signers int[];
BEGIN
    PERFORM FROM council WHERE config=e AND term=t AND winner IS NULL FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    SELECT count(*) FILTER(WHERE voter IN (1,2,3)),count(*) FILTER(WHERE voter IN (2,3,4)),
           array_agg(voter ORDER BY voter)
      INTO old_count,new_count,signers FROM ballot
      WHERE config=e AND term=t AND motion=choice;
    IF new_count<2 THEN RETURN false; END IF;
    IF e<2 THEN
        IF old_count<2 OR choice<>0 THEN RETURN false; END IF;
        INSERT INTO cut VALUES(e,signers);
        UPDATE council SET config=e+1;
    ELSE
        -- Physical attestation is supplied by the trusted supervisor only.
        INSERT INTO elected
          SELECT c.config,c.term,c.boot,choice,c.system_id,c.timeline,c.required,x.replayed,signers
          FROM council c CROSS JOIN exclusion x WHERE (x.config,x.term,x.boot,x.system_id,x.timeline)
             =(c.config,c.term,c.boot,c.system_id,c.timeline) AND choice=4
           AND x.replayed>=c.required;
        IF NOT FOUND THEN RETURN false; END IF;
        UPDATE council SET winner=choice, term=t+1;
    END IF;
    RETURN FOUND;
END $$;
REVOKE EXECUTE ON FUNCTION vote(int,int,int,int),decide(int,int,int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION vote(int,int,int,int) TO voter_1,voter_2,voter_3,voter_4;

-- Normalize immutable command bytes separately from the mutable checkpoint.
-- Command identity is tenant + scope + command. Fixtures include one
-- protected preimage per opcode and the last outstanding barrier arm.
UPDATE barrier SET remaining=1;
CREATE TABLE layout(tag int PRIMARY KEY, x int, y int, z int, inc int, body int);
INSERT INTO layout VALUES
(1, 21, 23, 8, 1, 0),
(2, 21, 23, 8, 0, 0),
(3, 22, 23, 8, 1, 0),
(4, 22, 18, 26, 0, 0),
(5, 22, 3, 26, 0, 1),
(6, 7, 25, 26, 0, 0),
(7, 3, 7, 4, 0, 1),
(8, 3, 24, 19, 0, 0),
(9, 24, 4, 11, 0, 1),
(10, 3, 7, 0, 1, 0),
(11, 24, 22, 18, 0, 0),
(12, 24, 19, 20, 0, 2),
(13, 3, 7, 0, 1, 0),
(14, 3, 4, 7, 0, 0),
(15, 18, 19, 20, 0, 2),
(16, 18, 19, 20, 0, 1),
(17, 3, 4, 5, 1, 2),
(18, 2, 3, 12, 0, 0),
(19, 12, 14, 16, 0, 2),
(20, 13, 14, 15, 0, 1),
(21, 13, 3, 4, 0, 2),
(22, 13, 14, 16, 0, 2),
(23, 13, 7, 4, 0, 2),
(24, 13, 7, 4, 0, 2),
(25, 3, 6, 26, 0, 1),
(26, 23, 8, 26, 0, 0);

CREATE TABLE descriptor(op int PRIMARY KEY, facts int[] NOT NULL, kinds int[] NOT NULL);
INSERT INTO descriptor VALUES
 (1,'{6,8}','{1}'),(2,'{6,8}','{2,3}'),(3,'{9,8}','{2,4}'),(4,'{10,8}','{2,5}'),
 (5,'{11}','{2,6}'),(6,'{12,11}','{2,6,7}'),(7,'{13,2,14,9}','{2,8,9,10,11}'),
 (8,'{13,14,9}','{2,12,13,14}'),(9,'{15,9}','{2,15,4}'),(10,'{15,9}','{2,16,4}'),
 (11,'{20}','{2,17}'),(12,'{16,19}','{2,17,18,19}'),(13,'{19,12}','{2,7,20}'),
 (14,'{18,19}','{2,17,21,22}'),(15,'{18,12,9}','{23,14}'),(16,'{18,20}','{24}'),
 (17,'{21,20}','{25,26}');
CREATE TABLE footprint(tag int PRIMARY KEY REFERENCES layout, facts int[] NOT NULL);
INSERT INTO footprint VALUES
 (1,'{6,8}'),(2,'{}'),(3,'{6,8}'),(4,'{9}'),(5,'{10,8}'),(6,'{11}'),(7,'{12}'),
 (8,'{13}'),(9,'{13,2}'),(10,'{14}'),(11,'{9}'),(12,'{13}'),(13,'{14}'),(14,'{9}'),
 (15,'{15}'),(16,'{15}'),(17,'{}'),(18,'{16}'),(19,'{19}'),(20,'{19}'),(21,'{18}'),
 (22,'{19}'),(23,'{18,12}'),(24,'{18}'),(25,'{21,20}'),(26,'{}');

CREATE TABLE proposal(id int PRIMARY KEY REFERENCES job, h bigint[] NOT NULL,
    input bytea NOT NULL, state bytea NOT NULL, result bytea NOT NULL,
    CHECK(array_length(h,1)=26 AND array_lower(h,1)=1 AND array_position(h,NULL) IS NULL));
CREATE TABLE committed(LIKE proposal INCLUDING ALL, FOREIGN KEY(id) REFERENCES receipt);
CREATE UNIQUE INDEX identity_key ON committed ((h[1]),(h[2]),(h[12]));
CREATE TABLE checkpoint(id int PRIMARY KEY REFERENCES committed, subject bigint NOT NULL,
    rev bigint NOT NULL, bytes bytea NOT NULL);
CREATE TABLE dependency(id int REFERENCES committed, position int, tag int REFERENCES layout,
    a bigint NOT NULL,b bigint NOT NULL,c bigint NOT NULL,bytes bytea NOT NULL,
    PRIMARY KEY(id,position));

CREATE FUNCTION apply_full(k int, hdr bigint[], arg bytea, next_state bytea,
    answer bytea, certificate int[]) RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE p proposal%ROWTYPE; d descriptor%ROWTYPE; inferred int[]; status text; n int;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(40601);
    SELECT * INTO STRICT p FROM proposal WHERE id=k;
    SELECT x.* INTO STRICT d FROM descriptor x JOIN job j ON j.op=x.op WHERE j.id=k;
    IF NOT EXISTS(SELECT FROM installation WHERE epoch=hdr[9] AND term=hdr[10] AND opened)
        THEN RETURN 'route'; END IF;
    IF (hdr,arg,next_state,answer) IS DISTINCT FROM (p.h,p.input,p.state,p.result)
        THEN RETURN 'conflict'; END IF;
    SELECT ARRAY(SELECT DISTINCT f FROM unnest(d.kinds) t
        JOIN footprint x ON x.tag=t CROSS JOIN LATERAL unnest(x.facts) f
        UNION SELECT unnest(CASE WHEN d.op=3 THEN ARRAY[8] WHEN d.op IN (11,16)
            THEN ARRAY[20] ELSE ARRAY[]::int[] END)) INTO inferred;
    IF certificate IS DISTINCT FROM d.facts OR NOT (inferred @> d.facts AND inferred <@ d.facts)
       OR (SELECT count(*) FROM footprint WHERE tag=ANY(d.kinds))<>cardinality(d.kinds)
       THEN RETURN 'descriptor'; END IF;
    IF EXISTS(SELECT FROM committed WHERE id=k) THEN RETURN 'replay'; END IF;
    IF NOT EXISTS(SELECT FROM job j JOIN binding b ON j.scope=b.selector
        WHERE j.id=k AND b.domain_id=hdr[2] AND j.generation=hdr[4] AND j.revision=hdr[5]
          AND j.nonce=hdr[8]) THEN RETURN 'stale'; END IF;
    SELECT outcome INTO STRICT status FROM drain(ARRAY[k],hdr[9]::int,hdr[10]::int);
    IF status<>'ok' THEN RETURN status; END IF;
    INSERT INTO committed VALUES(k,hdr,arg,next_state,answer);
    -- A late reply stores evidence only. Leave the live run unchanged.
    IF d.op<>16 THEN
        INSERT INTO checkpoint VALUES(k,CASE WHEN d.op=8 THEN hdr[24] ELSE hdr[3] END,
                                      hdr[5]+1,next_state);
    END IF;
    INSERT INTO dependency
        SELECT k,i,tag,hdr[x],hdr[y],coalesce(hdr[z],0)+inc,
            CASE body WHEN 1 THEN arg WHEN 2 THEN answer ELSE ''::bytea END
        FROM unnest(d.kinds) WITH ORDINALITY u(t,i) JOIN layout ON t=tag;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n<>cardinality(d.kinds) THEN RAISE EXCEPTION 'incomplete delta'; END IF;
    RETURN 'ok';
END $$;
REVOKE EXECUTE ON FUNCTION drain(int[],int,int,bool,int,int) FROM submitter;
REVOKE EXECUTE ON FUNCTION enqueue_only(int[],int,int) FROM enlisted;
REVOKE EXECUTE ON FUNCTION apply_full(int,bigint[],bytea,bytea,bytea,int[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION apply_full(int,bigint[],bytea,bytea,bytea,int[]) TO submitter;

CREATE FUNCTION octets(b bytea) RETURNS int[] LANGUAGE sql IMMUTABLE AS $$
    SELECT ARRAY(SELECT get_byte(b,i) FROM generate_series(0,length(b)-1) i ORDER BY i)
$$;
CREATE VIEW census AS SELECT c.id, jsonb_build_array(c.h,octets(c.input),
    octets(coalesce(p.bytes,c.state)),octets(c.result),
    jsonb_build_array(coalesce(p.subject,c.h[3]),coalesce(p.rev,c.h[5]),r.slot,
      coalesce(o.kind,0),coalesce(m.kind,0),coalesce(l.kind,0))) ||
    (SELECT jsonb_agg(ARRAY[tag,a,b,d.c]||octets(bytes) ORDER BY position)
       FROM dependency d WHERE d.id=c.id) AS image
    FROM committed c JOIN receipt r USING(id) LEFT JOIN checkpoint p USING(id)
    LEFT JOIN obligation o USING(id) LEFT JOIN outbox m USING(id) LEFT JOIN ledger l USING(id);
