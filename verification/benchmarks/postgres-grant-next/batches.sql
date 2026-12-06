-- Experimental native-worker path. Each invocation uses a fresh read-committed snapshot after
-- the pool lock. Call only in the fixture's homogeneous, authorized, keyed pool.
-- For positive seeds up to the compatibility generator's initial constant, the subtractive
-- recurrence is linear modulo 2^31-1. Interpolate its first three raw samples at seeds 0
-- and 1. The fixture checks every cursor against System.Random before timing.
CREATE FUNCTION strategos_allocation.bench_draw(seed_pos bigint)
RETURNS TABLE(a integer,b integer,origin integer) IMMUTABLE STRICT LANGUAGE sql AS $$
    SELECT (((1559595546 + seed_pos * 1121899819) % 2147483647)*4/2147483647)::integer,
           (((1755192844 + seed_pos * 630111683) % 2147483647)*4/2147483647)::integer,
           (((1649316166 + seed_pos * 1501065279) % 2147483647)*4/2147483647)::integer
    WHERE seed_pos BETWEEN 0 AND 161803398
$$;

CREATE FUNCTION strategos_allocation.bench_grant(pool_name text, wanted integer, pool_cap integer, tenant_cap integer, front boolean DEFAULT false)
RETURNS TABLE(invocation uuid, work uuid, lease uuid, payload text, expires_at timestamptz) LANGUAGE plpgsql AS $$
DECLARE
    rotation strategos_allocation.pool%ROWTYPE;
    prior_tenant text;
    prior_position bigint;
    active integer;
    room integer;
    picked record;
    candidate record;
    draws record;
    tenants text[] := '{}';
    keys text[] := '{}';
    visits uuid[] := '{}';
    positions bigint[] := '{}';
    times bigint[] := '{}';
    rows_written integer;
    valid_front boolean;
BEGIN
    IF wanted NOT BETWEEN 1 AND 4 OR pool_cap < 1 OR tenant_cap < 1 THEN RAISE EXCEPTION 'Invalid grant bounds'; END IF;
    SELECT * INTO STRICT rotation FROM strategos_allocation.pool p WHERE p.pool=pool_name FOR UPDATE;
    IF rotation.fairness_concurrency IS DISTINCT FROM 1 OR rotation.relaxed_version <> 1 OR rotation.relaxed_stripes <> 4 THEN
        RAISE EXCEPTION 'This grant experiment requires keyed relaxed ranking with one slot per key and four stripes';
    END IF;
    prior_tenant := rotation.last_workflow_tenant;
    prior_position := rotation.last_workflow_position;
    SELECT count(*) INTO active FROM strategos_allocation.intent i WHERE i.pool=pool_name AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL;
    room := least(wanted,pool_cap-active);
    FOR slot IN 1..room LOOP
        SELECT * INTO STRICT draws FROM strategos_allocation.bench_draw(prior_position);
        IF front THEN
            WITH active_keys AS MATERIALIZED (
                SELECT i.tenant,i.fairness_key,count(*) AS key_count,sum(count(*)) OVER(PARTITION BY i.tenant) AS tenant_count
                FROM strategos_allocation.intent i WHERE i.pool=pool_name AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL
                GROUP BY i.tenant,i.fairness_key
            )
            SELECT t.tenant,t.key,h.bench_deadline,h.bench_scope,h.bench_generation INTO picked
            FROM strategos_allocation.bench_turn t
            CROSS JOIN LATERAL (
                SELECT p.position,p.bench_deadline,p.bench_scope,p.bench_generation FROM strategos_allocation.workflow_pending p
                WHERE (p.pool,p.tenant,p.bench_key)=(t.pool,t.tenant,t.key) ORDER BY p.position LIMIT 1
            ) h
            WHERE t.pool=pool_name
                AND NOT EXISTS (SELECT 1 FROM unnest(tenants,keys) x(tenant,key) WHERE (x.tenant,x.key)=(t.tenant,t.key))
                AND NOT EXISTS (SELECT 1 FROM active_keys x WHERE (x.tenant,x.fairness_key)=(t.tenant,t.key))
                AND coalesce((SELECT x.tenant_count FROM active_keys x WHERE x.tenant=t.tenant LIMIT 1),0)
                    + (SELECT count(*) FROM unnest(tenants) x(tenant) WHERE x.tenant=t.tenant) < tenant_cap
            ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant>prior_tenant THEN 0 ELSE 1 END,
                t.tenant,greatest(h.position,t.last_turn) LIMIT 1;
            EXIT WHEN NOT FOUND;
            SELECT picked.bench_deadline>clock_timestamp() AND EXISTS (SELECT 1 FROM strategos_allocation.generation g
                WHERE (g.tenant,g.scope,g.generation)=(picked.tenant,picked.bench_scope,picked.bench_generation)) INTO valid_front;
            IF valid_front THEN
                SELECT h.*,bool_and(h.bench_deadline>clock_timestamp() AND EXISTS (SELECT 1 FROM strategos_allocation.generation g
                    WHERE (g.tenant,g.scope,g.generation)=(picked.tenant,h.bench_scope,h.bench_generation))) OVER () AS all_valid
                INTO STRICT candidate
                FROM generate_series(0,rotation.relaxed_stripes-1) stripe
                CROSS JOIN LATERAL (
                    SELECT p.invocation_id,p.position,p.bench_scope,p.bench_generation,p.bench_deadline,
                        coalesce(p.virtual_time,-p.priority::bigint) AS rank FROM strategos_allocation.workflow_pending p
                    WHERE (p.pool,p.tenant,p.bench_key,p.bench_stripe)=(pool_name,picked.tenant,picked.key,stripe)
                    ORDER BY coalesce(p.virtual_time,-p.priority::bigint),p.position LIMIT 1
                ) h
                ORDER BY CASE WHEN stripe IN (draws.a,draws.b) THEN 0 ELSE 1 END,
                    CASE WHEN stripe NOT IN (draws.a,draws.b) THEN (stripe-draws.origin+rotation.relaxed_stripes)%rotation.relaxed_stripes END,
                    h.rank,h.position LIMIT 1;
                valid_front := candidate.all_valid;
            END IF;
        END IF;
        IF NOT front OR NOT valid_front THEN
            SELECT t.tenant, t.key INTO picked
            FROM strategos_allocation.bench_turn t
            CROSS JOIN LATERAL (
                SELECT p.position FROM strategos_allocation.workflow_pending p
                WHERE (p.pool,p.tenant,p.bench_key)=(t.pool,t.tenant,t.key) AND p.bench_deadline>clock_timestamp()
                    AND EXISTS (SELECT 1 FROM strategos_allocation.generation g WHERE (g.tenant,g.scope,g.generation)=(p.tenant,p.bench_scope,p.bench_generation))
                ORDER BY p.position LIMIT 1
            ) head
            WHERE t.pool=pool_name
                AND NOT EXISTS (SELECT 1 FROM unnest(tenants,keys) s(tenant,key) WHERE (s.tenant,s.key)=(t.tenant,t.key))
                AND NOT EXISTS (SELECT 1 FROM strategos_allocation.intent i WHERE (i.pool,i.tenant,i.fairness_key)=(t.pool,t.tenant,t.key)
                    AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL)
                AND (SELECT count(*) FROM strategos_allocation.intent i WHERE (i.pool,i.tenant)=(t.pool,t.tenant)
                        AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL)
                    + (SELECT count(*) FROM unnest(tenants) a(tenant) WHERE a.tenant=t.tenant) < tenant_cap
            ORDER BY CASE WHEN prior_tenant IS NULL OR t.tenant>prior_tenant THEN 0 ELSE 1 END,
                t.tenant, greatest(head.position,t.last_turn)
            LIMIT 1;
            EXIT WHEN NOT FOUND;
            SELECT h.* INTO STRICT candidate FROM generate_series(0,rotation.relaxed_stripes-1) stripe
            CROSS JOIN LATERAL (
                SELECT p.invocation_id,p.position,p.bench_scope,p.bench_generation,coalesce(p.virtual_time,-p.priority::bigint) AS rank
                FROM strategos_allocation.workflow_pending p
                WHERE (p.pool,p.tenant,p.bench_key,p.bench_stripe)=(pool_name,picked.tenant,picked.key,stripe)
                    AND p.bench_deadline>clock_timestamp()
                    AND EXISTS (SELECT 1 FROM strategos_allocation.generation g WHERE (g.tenant,g.scope,g.generation)=(p.tenant,p.bench_scope,p.bench_generation))
                ORDER BY coalesce(p.virtual_time,-p.priority::bigint),p.position LIMIT 1
            ) h
            ORDER BY CASE WHEN stripe IN (draws.a,draws.b) THEN 0 ELSE 1 END,
                CASE WHEN stripe NOT IN (draws.a,draws.b) THEN (stripe-draws.origin+rotation.relaxed_stripes)%rotation.relaxed_stripes END,
                h.rank,h.position LIMIT 1;
        END IF;
        -- Never replace a busy fair winner with a runner-up.
        PERFORM 1 FROM strategos_allocation.generation g
        JOIN strategos_allocation.intent i USING(tenant,scope,generation)
        JOIN strategos_allocation.workflow_pending p USING(tenant,invocation_id)
        WHERE (g.tenant,g.scope,g.generation)=(picked.tenant,candidate.bench_scope,candidate.bench_generation)
          AND i.invocation_id=candidate.invocation_id AND i.pool=pool_name AND i.work_id IS NULL
          AND i.deadline>clock_timestamp() AND (i.first_grant_after IS NULL OR i.first_grant_after<=clock_timestamp())
          AND i.external_recheck_at IS NULL
        FOR UPDATE OF g,p SKIP LOCKED;
        EXIT WHEN NOT FOUND;
        tenants := array_append(tenants,picked.tenant);
        keys := array_append(keys,picked.key);
        visits := array_append(visits,candidate.invocation_id);
        positions := array_append(positions,candidate.position);
        times := array_append(times,nextval(pg_get_serial_sequence('strategos_allocation.workflow_pending','position')));
        prior_tenant := picked.tenant;
        prior_position := candidate.position;
    END LOOP;
    IF cardinality(visits)=0 THEN RETURN; END IF;
    RETURN QUERY
    WITH plan AS MATERIALIZED (
        SELECT *,gen_random_uuid() AS wid,gen_random_uuid() AS lid,clock_timestamp() AS admitted
        FROM unnest(tenants,keys,visits,positions,times) WITH ORDINALITY s(tenant,key,vid,pos,turn,ord)
    ), changed AS (
        UPDATE strategos_allocation.intent i SET work_id=p.wid,lease_id=p.lid,lease_expires_at=p.admitted+interval '5 minutes',
            admitted_at=p.admitted, supervisor_waiting=false
        FROM plan p WHERE i.tenant=p.tenant AND i.invocation_id=p.vid AND i.work_id IS NULL AND i.deadline>p.admitted
        RETURNING i.tenant,i.invocation_id,i.work_id,i.lease_id,i.admitted_at,i.payload,i.lease_expires_at
    ), log AS (
        INSERT INTO strategos_allocation.attempt_event(tenant,work_id,sequence,attempt,kind,recorded_at,lease_fingerprint)
        SELECT c.tenant,c.work_id,1,1,1,c.admitted_at,sha256(uuid_send(c.lease_id)) FROM changed c
    ), retire AS (
        DELETE FROM strategos_allocation.workflow_pending q USING changed c WHERE (q.tenant,q.invocation_id)=(c.tenant,c.invocation_id)
    ), rotate AS (
        UPDATE strategos_allocation.bench_turn t SET last_turn=p.turn FROM plan p WHERE (t.pool,t.tenant,t.key)=(pool_name,p.tenant,p.key)
    ), advance AS (
        UPDATE strategos_allocation.pool SET last_workflow_tenant=prior_tenant,last_workflow_position=prior_position WHERE pool=pool_name
    )
    SELECT c.invocation_id,c.work_id,c.lease_id,c.payload,c.lease_expires_at FROM changed c JOIN plan p ON (p.tenant,p.vid)=(c.tenant,c.invocation_id) ORDER BY p.ord;
    GET DIAGNOSTICS rows_written = ROW_COUNT;
    IF rows_written<>cardinality(visits) THEN RAISE EXCEPTION 'Grant eligibility changed' USING ERRCODE='40001'; END IF;
END
$$;

CREATE FUNCTION strategos_allocation.bench_complete(owner_tenant text, work_ids uuid[], lease_ids uuid[])
RETURNS SETOF uuid LANGUAGE sql VOLATILE AS $$
    WITH inputs AS MATERIALIZED (
        SELECT DISTINCT w,l FROM unnest(work_ids,lease_ids) a(w,l)
    ), fences AS MATERIALIZED (
        SELECT g.tenant,g.scope,g.generation FROM strategos_allocation.generation g
        WHERE g.tenant=owner_tenant AND EXISTS (SELECT 1 FROM inputs a JOIN strategos_allocation.intent i ON i.work_id=a.w
            WHERE (g.tenant,g.scope,g.generation)=(i.tenant,i.scope,i.generation))
        ORDER BY g.tenant,g.scope FOR UPDATE
    ), updated AS (
        UPDATE strategos_allocation.intent i SET external_recheck_at=NULL,outcome_kind=1,revision=i.revision+1,lease_id=NULL,lease_expires_at=NULL
        FROM inputs a,fences g WHERE (g.tenant,g.scope,g.generation)=(i.tenant,i.scope,i.generation)
            AND i.work_id=a.w AND i.lease_id=a.l AND i.outcome_kind IS NULL AND i.lease_expires_at>clock_timestamp()
        RETURNING i.tenant,i.work_id,i.revision,a.l AS lease,clock_timestamp() AS ts
    ), written AS (
        INSERT INTO strategos_allocation.outcome(tenant,work_id,revision,outcome_kind,result_reference,lease_id,recorded_at)
        SELECT tenant,work_id,revision,1,'done',lease,ts FROM updated RETURNING *
    ), journal AS (
        INSERT INTO strategos_allocation.attempt_event(tenant,work_id,sequence,attempt,kind,recorded_at,outcome_revision)
        SELECT w.tenant,w.work_id,a.sequence+1,a.attempt,3,w.recorded_at,w.revision FROM written w
        CROSS JOIN LATERAL (SELECT e.sequence,e.attempt,e.lease_fingerprint FROM strategos_allocation.attempt_event e
            WHERE (e.tenant,e.work_id)=(w.tenant,w.work_id) ORDER BY e.sequence DESC LIMIT 1) a
        WHERE a.lease_fingerprint=sha256(uuid_send(w.lease_id))
    ) SELECT work_id FROM written
$$;

-- Release and replace in a single commit. Only completions this call actually fenced
-- may request replacement slots; a replay therefore cannot mint additional grants.
CREATE FUNCTION strategos_allocation.bench_handoff(owner_tenant text, pool_name text, work_ids uuid[], lease_ids uuid[],
    pool_cap integer, tenant_cap integer, front boolean DEFAULT false)
RETURNS TABLE(finished boolean, invocation uuid, work uuid, lease uuid, payload text, expires_at timestamptz) LANGUAGE plpgsql AS $$
DECLARE accepted uuid[];
BEGIN
    IF cardinality(work_ids) NOT BETWEEN 1 AND 4 OR cardinality(lease_ids) IS DISTINCT FROM cardinality(work_ids)
        THEN RAISE EXCEPTION 'Invalid handoff width'; END IF;
    IF EXISTS (SELECT 1 FROM strategos_allocation.intent i WHERE i.tenant=owner_tenant AND i.work_id=ANY(work_ids) AND i.pool<>pool_name)
        THEN RAISE EXCEPTION 'Wrong pool for handoff'; END IF;
    SELECT array_agg(id) INTO accepted FROM strategos_allocation.bench_complete(owner_tenant,work_ids,lease_ids) id;
    IF accepted IS NULL THEN RETURN; END IF;
    RETURN QUERY SELECT true,NULL::uuid,id,NULL::uuid,NULL::text,NULL::timestamptz FROM unnest(accepted) id;
    RETURN QUERY SELECT false,g.invocation,g.work,g.lease,g.payload,g.expires_at FROM strategos_allocation.bench_grant(pool_name,cardinality(accepted),pool_cap,tenant_cap,front) g;
END
$$;
