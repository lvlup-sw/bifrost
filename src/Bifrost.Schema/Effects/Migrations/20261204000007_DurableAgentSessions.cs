using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

/// <summary>
/// Durable Microsoft Agent Framework conversation sessions (#476), fenced by monotonic revision and single-writer lease token.
/// </summary>
[DbContext(typeof(EffectsContext))]
[Migration("20261204000007_DurableAgentSessions")]
internal sealed class DurableAgentSessions : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "agent_session",
            schema: "bifrost_effects",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                session_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                revision = table.Column<long>(type: "bigint", nullable: false),
                payload = table.Column<string>(type: "json", nullable: true),
                lease_token = table.Column<Guid>(type: "uuid", nullable: true),
                lease_expires_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                updated_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "agent_session_pkey", columns: x => new { x.tenant, x.session_id });
                table.CheckConstraint(name: "agent_session_revision_check", sql: "(revision = 0 AND payload IS NULL) OR (revision > 0 AND payload IS NOT NULL)");
                table.CheckConstraint(name: "agent_session_lease_check", sql: "(lease_token IS NULL) = (lease_expires_at IS NULL)");
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 7, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
