using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Effects.Migrations;

/// <summary>
/// Thompson-sampling beliefs (#372). Beta(alpha, beta) updates are commutative increments, so one
/// atomic upsert per observation is enough and no lock is needed across nodes.
/// </summary>
[DbContext(typeof(EffectsContext))]
[Migration("20261204000006_AgentBelief")]
internal sealed class AgentBeliefs : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "agent_belief",
            schema: "bifrost_effects",
            columns: table => new
            {
                agent_id = table.Column<string>(type: "text", nullable: false, collation: "C"),
                task_category = table.Column<string>(type: "text", nullable: false, collation: "C"),
                alpha = table.Column<double>(type: "double precision", nullable: false),
                beta = table.Column<double>(type: "double precision", nullable: false),
                observation_count = table.Column<long>(type: "bigint", nullable: false),
                updated_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "agent_belief_pkey", columns: x => new { x.agent_id, x.task_category });
                table.CheckConstraint(name: "agent_belief_shape_check", sql: "alpha > 0 AND beta > 0 AND observation_count >= 0");
            });

        migrationBuilder.CreateIndex(
            name: "agent_belief_task_category_idx",
            schema: "bifrost_effects",
            table: "agent_belief",
            column: "task_category");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 6, schema: "bifrost_effects");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
