CREATE INDEX intent_retained_scope_search ON bifrost_allocation.intent
    (tenant, scope, generation, admitted_at, work_id)
    WHERE work_id IS NOT NULL AND pruned_at IS NULL;

INSERT INTO bifrost_allocation.migration(version) VALUES (9);
