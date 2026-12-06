ALTER TABLE bifrost_allocation.pool
    ADD COLUMN workflow_capacity integer CHECK (workflow_capacity > 0),
    ADD COLUMN workflow_tenant_capacity integer CHECK (workflow_tenant_capacity > 0),
    ADD COLUMN last_workflow_tenant text COLLATE "C",
    ADD CHECK ((workflow_capacity IS NULL) = (workflow_tenant_capacity IS NULL));

CREATE TABLE bifrost_allocation.workflow_pending (
    tenant text COLLATE "C" NOT NULL,
    invocation_id uuid NOT NULL,
    pool text COLLATE "C" NOT NULL REFERENCES bifrost_allocation.pool (pool),
    priority integer NOT NULL,
    position bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (tenant, invocation_id),
    FOREIGN KEY (tenant, invocation_id) REFERENCES bifrost_allocation.intent (tenant, invocation_id)
);

CREATE INDEX workflow_pending_pool_order
    ON bifrost_allocation.workflow_pending (pool, tenant, priority DESC, position);

INSERT INTO bifrost_allocation.migration(version) VALUES (3);
