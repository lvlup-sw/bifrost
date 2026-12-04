using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000003_WorkflowPending")]
internal sealed class WorkflowPending : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.pool
                ADD COLUMN workflow_capacity integer CHECK (workflow_capacity > 0),
                ADD COLUMN workflow_tenant_capacity integer CHECK (workflow_tenant_capacity > 0),
                ADD COLUMN last_workflow_tenant text COLLATE "C",
                ADD CHECK ((workflow_capacity IS NULL) = (workflow_tenant_capacity IS NULL));

            CREATE TABLE strategos_allocation.workflow_pending (
                tenant text COLLATE "C" NOT NULL,
                invocation_id uuid NOT NULL,
                pool text COLLATE "C" NOT NULL REFERENCES strategos_allocation.pool (pool),
                priority integer NOT NULL,
                position bigint GENERATED ALWAYS AS IDENTITY,
                PRIMARY KEY (tenant, invocation_id),
                FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent (tenant, invocation_id)
            );

            CREATE INDEX workflow_pending_pool_order
                ON strategos_allocation.workflow_pending (pool, tenant, priority DESC, position);

            INSERT INTO strategos_allocation.migration(version) VALUES (3);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
