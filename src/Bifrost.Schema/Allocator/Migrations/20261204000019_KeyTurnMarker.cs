using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000019_KeyTurnMarker")]
internal sealed class KeyTurnMarker : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.workflow_pending ADD COLUMN rotates_keys boolean NOT NULL DEFAULT false;
            ALTER TABLE strategos_allocation.workflow_pending ALTER COLUMN rotates_keys DROP DEFAULT;
            UPDATE strategos_allocation.workflow_pending p SET rotates_keys = true
            FROM strategos_allocation.intent i, strategos_allocation.pool pool
            WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id AND pool.pool = p.pool
                AND i.fairness_key IS NOT NULL AND
                    (COALESCE(pool.virtual_policy, '') = '' OR split_part(pool.virtual_policy, ':', 4) = '0');

            CREATE TABLE strategos_allocation.workflow_key_turn (
                pool text COLLATE "C" NOT NULL REFERENCES strategos_allocation.pool(pool),
                tenant text COLLATE "C" NOT NULL, fairness_key text COLLATE "C" NOT NULL,
                pending_count bigint NOT NULL CHECK (pending_count >= 0), last_turn bigint,
                PRIMARY KEY (pool, tenant, fairness_key));
            INSERT INTO strategos_allocation.workflow_key_turn(pool, tenant, fairness_key, pending_count, last_turn)
            SELECT p.pool, p.tenant, i.fairness_key, count(*), max(p.key_turn)
            FROM strategos_allocation.workflow_pending p JOIN strategos_allocation.intent i USING (tenant, invocation_id)
            WHERE p.rotates_keys GROUP BY p.pool, p.tenant, i.fairness_key;
            ALTER TABLE strategos_allocation.workflow_pending DROP COLUMN key_turn;

            CREATE FUNCTION strategos_allocation.track_key_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO strategos_allocation.workflow_key_turn AS k(pool, tenant, fairness_key, pending_count)
                SELECT NEW.pool, NEW.tenant, i.fairness_key, 1 FROM strategos_allocation.intent i
                WHERE i.tenant = NEW.tenant AND i.invocation_id = NEW.invocation_id
                ON CONFLICT (pool, tenant, fairness_key) DO UPDATE SET pending_count = k.pending_count + 1;
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER track_key_reservation AFTER INSERT ON strategos_allocation.workflow_pending
                FOR EACH ROW WHEN (NEW.rotates_keys)
                EXECUTE FUNCTION strategos_allocation.track_key_reservation();

            CREATE FUNCTION strategos_allocation.release_key_reservations() RETURNS trigger LANGUAGE plpgsql AS $$
            DECLARE retired record;
            DECLARE remaining bigint;
            BEGIN
                FOR retired IN
                    SELECT p.pool, p.tenant, i.fairness_key, count(*) AS removed FROM removed_reservations p
                    JOIN strategos_allocation.intent i USING (tenant, invocation_id)
                    WHERE p.rotates_keys GROUP BY p.pool, p.tenant, i.fairness_key ORDER BY p.pool, p.tenant, i.fairness_key
                LOOP
                    UPDATE strategos_allocation.workflow_key_turn SET pending_count = pending_count - retired.removed
                    WHERE pool = retired.pool AND tenant = retired.tenant AND fairness_key = retired.fairness_key
                    RETURNING pending_count INTO STRICT remaining;
                    IF remaining = 0 THEN
                        DELETE FROM strategos_allocation.workflow_key_turn
                        WHERE pool = retired.pool AND tenant = retired.tenant AND fairness_key = retired.fairness_key;
                    END IF;
                END LOOP;
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER release_key_reservations AFTER DELETE ON strategos_allocation.workflow_pending
                REFERENCING OLD TABLE AS removed_reservations FOR EACH STATEMENT
                EXECUTE FUNCTION strategos_allocation.release_key_reservations();
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 19, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
