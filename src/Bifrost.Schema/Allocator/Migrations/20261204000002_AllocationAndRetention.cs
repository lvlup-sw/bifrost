using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000002_AllocationAndRetention")]
internal sealed class AllocationAndRetention : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_allocation");

        migrationBuilder.CreateTable(
            name: "migration", schema: "strategos_allocation",
            columns: table => new
            {
                version = table.Column<int>(type: "integer", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "migration_pkey", columns: x => x.version);
            });

        migrationBuilder.CreateTable(
            name: "generation", schema: "strategos_allocation",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                scope = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "generation_generation_check", sql: "(generation > 0)");
                table.PrimaryKey(name: "generation_pkey", columns: x => new { x.tenant, x.scope });
            });

        migrationBuilder.CreateTable(
            name: "pool", schema: "strategos_allocation",
            columns: table => new
            {
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "pool_pkey", columns: x => x.pool);
            });

        migrationBuilder.CreateTable(
            name: "intent", schema: "strategos_allocation",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
                scope = table.Column<string>(type: "text", nullable: false, collation: "C"),
                generation = table.Column<long>(type: "bigint", nullable: false),
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
                operation_key = table.Column<string>(type: "text", nullable: false, collation: "C"),
                request_fingerprint = table.Column<byte[]>(type: "bytea", nullable: false),
                payload = table.Column<string>(type: "text", nullable: true),
                deadline = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                work_id = table.Column<Guid>(type: "uuid", nullable: true),
                admitted_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                lease_id = table.Column<Guid>(type: "uuid", nullable: true),
                lease_expires_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                outcome_kind = table.Column<short>(type: "smallint", nullable: true),
                revision = table.Column<long>(type: "bigint", nullable: false, defaultValueSql: "0"),
                receipt_replay_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                pruned_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "intent_generation_check", sql: "(generation > 0)");
                table.CheckConstraint(name: "intent_request_fingerprint_check", sql: "(octet_length(request_fingerprint) = 32)");
                table.CheckConstraint(name: "intent_revision_check", sql: "(revision >= 0)");
                table.CheckConstraint(name: "intent_check", sql: "((work_id IS NULL) = (admitted_at IS NULL))");
                table.CheckConstraint(name: "intent_check1", sql: "((lease_id IS NULL) = (lease_expires_at IS NULL))");
                table.CheckConstraint(name: "intent_check2", sql: "((lease_id IS NULL) OR ((work_id IS NOT NULL) AND (outcome_kind IS NULL)))");
                table.CheckConstraint(name: "intent_check3", sql: "((outcome_kind IS NULL) = (revision = 0))");
                table.PrimaryKey(name: "intent_pkey", columns: x => new { x.tenant, x.invocation_id });
                table.UniqueConstraint(name: "intent_tenant_pool_scope_operation_key_key", columns: x => new { x.tenant, x.pool, x.scope, x.operation_key });
                table.UniqueConstraint(name: "intent_tenant_work_id_key", columns: x => new { x.tenant, x.work_id });
                table.ForeignKey(
                    name: "intent_tenant_scope_fkey",
                    columns: x => new { x.tenant, x.scope },
                    principalSchema: "strategos_allocation", principalTable: "generation",
                    principalColumns: ["tenant", "scope"]);
                table.CheckConstraint(name: "intent_outcome_kind", sql: "((outcome_kind IS NULL) OR ((work_id IS NOT NULL) AND ((outcome_kind >= 1) AND (outcome_kind <= 5))))");
                table.CheckConstraint(name: "intent_pruned_payload", sql: "((payload IS NULL) = (pruned_at IS NOT NULL))");
                table.CheckConstraint(name: "intent_pruned_receipt", sql: "((pruned_at IS NULL) OR ((work_id IS NOT NULL) AND (outcome_kind IS NOT NULL) AND (outcome_kind = ANY (ARRAY[1, 2, 3, 5])) AND (receipt_replay_until IS NOT NULL) AND (pruned_at >= receipt_replay_until)))");
            });

        migrationBuilder.CreateIndex(
            name: "intent_open_pool", schema: "strategos_allocation", table: "intent",
            columns: ["pool", "tenant"],
            filter: "((work_id IS NOT NULL) AND (outcome_kind IS NULL))");

        migrationBuilder.CreateTable(
            name: "outcome", schema: "strategos_allocation",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                work_id = table.Column<Guid>(type: "uuid", nullable: false),
                revision = table.Column<long>(type: "bigint", nullable: false),
                outcome_kind = table.Column<short>(type: "smallint", nullable: false),
                result_reference = table.Column<string>(type: "text", nullable: true),
                reason = table.Column<string>(type: "text", nullable: true),
                lease_id = table.Column<Guid>(type: "uuid", nullable: true),
                decision_id = table.Column<Guid>(type: "uuid", nullable: true),
                expected_revision = table.Column<long>(type: "bigint", nullable: true),
                actor = table.Column<string>(type: "text", nullable: true),
                decision_reason = table.Column<string>(type: "text", nullable: true),
                recorded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "outcome_revision_check", sql: "(revision > 0)");
                table.CheckConstraint(name: "outcome_check", sql: "((outcome_kind = 1) = (result_reference IS NOT NULL))");
                table.CheckConstraint(name: "outcome_check1", sql: "((decision_id IS NULL) = (expected_revision IS NULL))");
                table.CheckConstraint(name: "outcome_check2", sql: "((decision_id IS NULL) = (actor IS NULL))");
                table.CheckConstraint(name: "outcome_check3", sql: "((decision_id IS NULL) = (decision_reason IS NULL))");
                table.CheckConstraint(name: "outcome_check4", sql: "((lease_id IS NULL) OR (decision_id IS NULL))");
                table.PrimaryKey(name: "outcome_pkey", columns: x => new { x.tenant, x.work_id, x.revision });
                table.UniqueConstraint(name: "outcome_tenant_work_id_lease_id_key", columns: x => new { x.tenant, x.work_id, x.lease_id });
                table.UniqueConstraint(name: "outcome_tenant_work_id_decision_id_key", columns: x => new { x.tenant, x.work_id, x.decision_id });
                table.ForeignKey(
                    name: "outcome_tenant_work_id_fkey",
                    columns: x => new { x.tenant, x.work_id },
                    principalSchema: "strategos_allocation", principalTable: "intent",
                    principalColumns: ["tenant", "work_id"]);
                table.CheckConstraint(name: "outcome_kind_check", sql: "((outcome_kind >= 1) AND (outcome_kind <= 5))");
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 2, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
