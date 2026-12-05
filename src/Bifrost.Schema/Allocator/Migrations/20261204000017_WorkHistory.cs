using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000017_WorkHistory")]
internal sealed class WorkHistory : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE strategos_allocation.work_history (
                tenant text COLLATE "C" NOT NULL, work_id uuid NOT NULL, revision bigint NOT NULL CHECK (revision > 0),
                kind text NOT NULL, recorded_at timestamptz NOT NULL, snapshot jsonb NOT NULL,
                from_admission boolean NOT NULL, decision_id uuid, actor text, evidence text,
                PRIMARY KEY (tenant, work_id, revision),
                FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent(tenant, work_id)
            );

            CREATE FUNCTION strategos_allocation.record_work_history(p_tenant text, p_work uuid, p_kind text,
                p_at timestamptz, p_change jsonb, p_failure boolean DEFAULT false, p_decision uuid DEFAULT NULL,
                p_actor text DEFAULT NULL, p_evidence text DEFAULT NULL) RETURNS void LANGUAGE plpgsql AS $$
            DECLARE previous strategos_allocation.work_history%ROWTYPE;
            DECLARE next_snapshot jsonb;
            BEGIN
                PERFORM 1 FROM strategos_allocation.intent WHERE tenant = p_tenant AND work_id = p_work FOR NO KEY UPDATE;
                IF NOT FOUND THEN RAISE EXCEPTION 'Work history requires an issued work receipt'; END IF;
                SELECT * INTO previous FROM strategos_allocation.work_history
                    WHERE tenant = p_tenant AND work_id = p_work ORDER BY revision DESC LIMIT 1;
                next_snapshot := coalesce(previous.snapshot, '{}'::jsonb) || p_change;
                IF previous.snapshot->>'terminal' = 'true' AND p_kind <> 'outcome' THEN
                    next_snapshot := next_snapshot || jsonb_build_object('state',previous.snapshot->'state','eligible',NULL);
                END IF;
                IF p_failure AND next_snapshot->>'failures' IS NOT NULL
                    AND (p_kind <> 'outcome' OR NOT (next_snapshot ? 'launch')) THEN
                    next_snapshot := next_snapshot || jsonb_build_object('failures', (next_snapshot->>'failures')::bigint + 1);
                END IF;
                INSERT INTO strategos_allocation.work_history VALUES (p_tenant, p_work, coalesce(previous.revision, 0) + 1,
                    p_kind, p_at, next_snapshot, coalesce(previous.from_admission, p_kind = 'admitted'), p_decision, p_actor, p_evidence);
            END
            $$;

            CREATE FUNCTION strategos_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id, 'admitted', NEW.admitted_at,
                    jsonb_build_object('state','pending','attempts',0,'failures',0,'waits',0,'permit',false,
                        'eligible',NEW.first_grant_after));
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER log_admitted_work AFTER UPDATE OF work_id ON strategos_allocation.intent FOR EACH ROW
                WHEN (OLD.work_id IS NULL AND NEW.work_id IS NOT NULL) EXECUTE FUNCTION strategos_allocation.log_admitted_work();
            CREATE TRIGGER log_inserted_work AFTER INSERT ON strategos_allocation.intent FOR EACH ROW
                WHEN (NEW.work_id IS NOT NULL) EXECUTE FUNCTION strategos_allocation.log_admitted_work();

            CREATE FUNCTION strategos_allocation.log_work_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id,
                    CASE NEW.kind WHEN 1 THEN 'lease-granted' ELSE 'lease-expired' END, NEW.recorded_at,
                    jsonb_build_object('attempts', NEW.attempt));
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER log_work_attempt AFTER INSERT ON strategos_allocation.attempt_event FOR EACH ROW
                WHEN (NEW.kind IN (1, 2)) EXECUTE FUNCTION strategos_allocation.log_work_attempt();

            CREATE FUNCTION strategos_allocation.log_work_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id, 'outcome', NEW.recorded_at,
                    jsonb_build_object('state', CASE NEW.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
                        WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
                        'terminal', true, 'eligible', NULL, 'failureCode', CASE WHEN NEW.outcome_kind = 2 THEN
                            CASE WHEN NEW.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
                    NEW.lease_id IS NOT NULL AND NEW.outcome_kind = 2 AND NEW.reason IS DISTINCT FROM 'DeadlineElapsed',
                    NEW.decision_id, NEW.actor, NEW.decision_reason);
                RETURN NULL;
            END
            $$;
            CREATE TRIGGER log_work_outcome AFTER INSERT ON strategos_allocation.outcome FOR EACH ROW
                EXECUTE FUNCTION strategos_allocation.log_work_outcome();
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 17, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
