-- Isolated experiment. Install on an empty, migrated allocator database before seeding.
CREATE TABLE strategos_allocation.bench_turn (
    pool text COLLATE "C", tenant text COLLATE "C", key text COLLATE "C", last_turn bigint,
    PRIMARY KEY (pool, tenant, key));
ALTER TABLE strategos_allocation.workflow_pending ADD COLUMN bench_key text COLLATE "C", ADD COLUMN bench_stripe integer,
    ADD COLUMN bench_scope text COLLATE "C", ADD COLUMN bench_generation bigint, ADD COLUMN bench_deadline timestamptz;
CREATE INDEX bench_key_position ON strategos_allocation.workflow_pending(pool, tenant, bench_key, position);
CREATE INDEX bench_stripe_rank ON strategos_allocation.workflow_pending(pool, tenant, bench_key, bench_stripe,
    (coalesce(virtual_time, -priority::bigint)), position);
CREATE INDEX bench_active ON strategos_allocation.intent(pool, tenant, fairness_key)
    WHERE work_id IS NOT NULL AND outcome_kind IS NULL;

-- Compute the same unsigned SplitMix64 finalizer as RelaxedDispatchTopology.
-- PostgreSQL's bigint multiply traps overflow. Reduce the unsigned product modulo 2^64.
CREATE FUNCTION strategos_allocation.bench_multiply(bits bit(64), multiplier numeric) RETURNS bit(64)
IMMUTABLE STRICT LANGUAGE sql AS $$
    SELECT ((mod((bits::bigint::numeric + CASE WHEN get_bit(bits,0)=1 THEN 18446744073709551616 ELSE 0 END) * multiplier
        + 9223372036854775808,18446744073709551616)-9223372036854775808)::bigint)::bit(64)
$$;
CREATE FUNCTION strategos_allocation.bench_seed_turn() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE h bit(64) := NEW.position::bit(64);
DECLARE stripes integer;
BEGIN
    SELECT i.fairness_key, p.relaxed_stripes, i.scope, i.generation, i.deadline
        INTO STRICT NEW.bench_key, stripes, NEW.bench_scope, NEW.bench_generation, NEW.bench_deadline FROM strategos_allocation.intent i
        JOIN strategos_allocation.pool p ON p.pool=i.pool WHERE i.tenant=NEW.tenant AND i.invocation_id=NEW.invocation_id;
    IF NEW.bench_key IS NULL THEN RETURN NEW; END IF;
    h := strategos_allocation.bench_multiply(h # (h >> 30),13787848793156543929);
    h := strategos_allocation.bench_multiply(h # (h >> 27),10723151780598845931);
    NEW.bench_stripe := ((h # (h >> 31))::bigint & greatest(0,stripes-1))::integer;
    INSERT INTO strategos_allocation.bench_turn VALUES(NEW.pool, NEW.tenant, NEW.bench_key, NULL) ON CONFLICT DO NOTHING;
    RETURN NEW;
END
$$;
CREATE TRIGGER bench_seed_turn BEFORE INSERT ON strategos_allocation.workflow_pending
    FOR EACH ROW EXECUTE FUNCTION strategos_allocation.bench_seed_turn();
CREATE FUNCTION strategos_allocation.bench_retire_turn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM strategos_allocation.bench_turn t
    WHERE (t.pool,t.tenant,t.key)=(OLD.pool,OLD.tenant,OLD.bench_key)
        AND NOT EXISTS (SELECT 1 FROM strategos_allocation.workflow_pending p
            WHERE (p.pool,p.tenant,p.bench_key)=(OLD.pool,OLD.tenant,OLD.bench_key));
    RETURN NULL;
END
$$;
CREATE TRIGGER bench_retire_turn AFTER DELETE ON strategos_allocation.workflow_pending
    FOR EACH ROW WHEN (OLD.bench_key IS NOT NULL) EXECUTE FUNCTION strategos_allocation.bench_retire_turn();
