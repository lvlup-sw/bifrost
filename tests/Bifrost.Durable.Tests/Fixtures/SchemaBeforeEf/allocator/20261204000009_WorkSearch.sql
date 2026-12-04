CREATE INDEX intent_retained_scope_search ON strategos_allocation.intent
    (tenant, scope, generation, admitted_at, work_id)
    WHERE work_id IS NOT NULL AND pruned_at IS NULL;

INSERT INTO strategos_allocation.migration(version) VALUES (9);
