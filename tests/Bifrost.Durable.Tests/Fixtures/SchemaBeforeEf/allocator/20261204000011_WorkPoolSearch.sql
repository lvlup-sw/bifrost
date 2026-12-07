CREATE INDEX intent_retained_pool_search ON bifrost_allocation.intent
    (tenant, pool, admitted_at DESC, work_id DESC)
    WHERE work_id IS NOT NULL AND pruned_at IS NULL;

INSERT INTO bifrost_allocation.migration(version) VALUES (11);
