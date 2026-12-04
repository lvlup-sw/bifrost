using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Runner.Migrations;

[DbContext(typeof(RunnerContext))]
[Migration("20261204000001_InitialRunner")]
internal sealed class InitialRunner : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_worker_runner");

        migrationBuilder.CreateTable(
            name: "launch", schema: "strategos_worker_runner",
            columns: table => new
            {
                launch_id = table.Column<Guid>(type: "uuid", nullable: false),
                request = table.Column<string>(type: "jsonb", nullable: false),
                deployment = table.Column<string>(type: "jsonb", nullable: true),
                stopping = table.Column<bool>(type: "boolean", nullable: false, defaultValueSql: "false"),
                tombstone = table.Column<string>(type: "jsonb", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "launch_check", sql: "(stopping OR (deployment IS NOT NULL))");
                table.CheckConstraint(name: "launch_check1", sql: "((tombstone IS NULL) OR stopping)");
                table.PrimaryKey(name: "launch_pkey", columns: x => x.launch_id);
            });
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
