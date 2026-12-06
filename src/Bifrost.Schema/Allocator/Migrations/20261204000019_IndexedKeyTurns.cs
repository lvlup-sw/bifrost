using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000019_IndexedKeyTurns")]
internal sealed class IndexedKeyTurns : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE strategos_allocation.workflow_key_turn (
                pool text COLLATE "C", tenant text COLLATE "C", key text COLLATE "C", last_turn bigint,
                PRIMARY KEY (pool, tenant, key));
            ALTER TABLE strategos_allocation.workflow_pending ADD COLUMN dispatch_key text COLLATE "C", ADD COLUMN dispatch_stripe integer,
                ADD COLUMN dispatch_scope text COLLATE "C", ADD COLUMN dispatch_generation bigint, ADD COLUMN dispatch_deadline timestamptz;
            CREATE INDEX dispatch_key_position ON strategos_allocation.workflow_pending(pool, tenant, dispatch_key, position);
            CREATE INDEX dispatch_stripe_rank ON strategos_allocation.workflow_pending(pool, tenant, dispatch_key, dispatch_stripe,
                (coalesce(virtual_time, -priority::bigint)), position);
            CREATE INDEX live_dispatch_keys ON strategos_allocation.intent(pool, tenant, fairness_key)
                WHERE work_id IS NOT NULL AND outcome_kind IS NULL;

            -- Compute the same unsigned SplitMix64 finalizer as RelaxedDispatchTopology.
            -- PostgreSQL's bigint multiply traps overflow. Reduce the unsigned product modulo 2^64.
            CREATE FUNCTION strategos_allocation.dispatch_multiply(bits bit(64), multiplier numeric) RETURNS bit(64)
            IMMUTABLE STRICT LANGUAGE sql AS $$
                SELECT ((mod((bits::bigint::numeric + CASE WHEN get_bit(bits,0)=1 THEN 18446744073709551616 ELSE 0 END) * multiplier
                    + 9223372036854775808,18446744073709551616)-9223372036854775808)::bigint)::bit(64)
            $$;
            CREATE FUNCTION strategos_allocation.seed_key_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE h bit(64) := NEW.position::bit(64);
            DECLARE stripes integer;
            BEGIN
                SELECT i.fairness_key, p.relaxed_stripes, i.scope, i.generation, i.deadline
                    INTO STRICT NEW.dispatch_key, stripes, NEW.dispatch_scope, NEW.dispatch_generation, NEW.dispatch_deadline FROM strategos_allocation.intent i
                    JOIN strategos_allocation.pool p ON p.pool=i.pool WHERE i.tenant=NEW.tenant AND i.invocation_id=NEW.invocation_id;
                IF NEW.dispatch_key IS NULL THEN RETURN NEW; END IF;
                h := strategos_allocation.dispatch_multiply(h # (h >> 30),13787848793156543929);
                h := strategos_allocation.dispatch_multiply(h # (h >> 27),10723151780598845931);
                NEW.dispatch_stripe := ((h # (h >> 31))::bigint & greatest(0,stripes-1))::integer;
                INSERT INTO strategos_allocation.workflow_key_turn VALUES(NEW.pool, NEW.tenant, NEW.dispatch_key, NULL) ON CONFLICT (pool,tenant,key) DO UPDATE SET last_turn=EXCLUDED.last_turn WHERE false;
                RETURN NEW;
            END
            $$;
            CREATE TRIGGER seed_key_turn BEFORE INSERT OR UPDATE OF priority ON strategos_allocation.workflow_pending
                FOR EACH ROW EXECUTE FUNCTION strategos_allocation.seed_key_turn();
            CREATE FUNCTION strategos_allocation.retire_key_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM 1 FROM strategos_allocation.workflow_key_turn t
                WHERE (t.pool,t.tenant,t.key)=(OLD.pool,OLD.tenant,OLD.dispatch_key) FOR UPDATE;
                DELETE FROM strategos_allocation.workflow_key_turn t
                WHERE (t.pool,t.tenant,t.key)=(OLD.pool,OLD.tenant,OLD.dispatch_key)
                    AND NOT EXISTS (SELECT 1 FROM strategos_allocation.workflow_pending p
                        WHERE (p.pool,p.tenant,p.dispatch_key)=(OLD.pool,OLD.tenant,OLD.dispatch_key));
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER retire_key_turn AFTER DELETE ON strategos_allocation.workflow_pending
                FOR EACH ROW WHEN (OLD.dispatch_key IS NOT NULL) EXECUTE FUNCTION strategos_allocation.retire_key_turn();

            UPDATE strategos_allocation.workflow_pending SET priority=priority;
            UPDATE strategos_allocation.workflow_key_turn t SET last_turn=q.last_turn
            FROM (SELECT pool,tenant,dispatch_key,max(key_turn) AS last_turn
                  FROM strategos_allocation.workflow_pending WHERE dispatch_key IS NOT NULL GROUP BY pool,tenant,dispatch_key) q
            WHERE (t.pool,t.tenant,t.key)=(q.pool,q.tenant,q.dispatch_key);
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 19, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
