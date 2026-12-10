using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>Adds the in-database writer epoch of the managed PostgreSQL recovery profile.</summary>
/// <remarks>The row lives with the workload data, so a provider failover or restore moves it with that data.</remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000027_ManagedRecovery")]
internal sealed class ManagedRecovery : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "managed_epoch", schema: "bifrost_allocation",
            columns: table => new
            {
                installation = table.Column<string>(type: "text", nullable: false, collation: "C"),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                server_address = table.Column<string>(type: "text", nullable: true),
                server_port = table.Column<int>(type: "integer", nullable: true),
                system_identifier = table.Column<string>(type: "text", nullable: true),
                endpoint_generation = table.Column<string>(type: "text", nullable: true),
                acknowledgment = table.Column<short>(type: "smallint", nullable: false),
                automatic_failover = table.Column<bool>(type: "boolean", nullable: false),
                recovery_window = table.Column<TimeSpan>(type: "interval", nullable: true),
                require_lossless_failover = table.Column<bool>(type: "boolean", nullable: false),
                moved_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
                restored_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "managed_epoch_epoch_check", sql: "(epoch > 0)");
                table.CheckConstraint(name: "managed_epoch_acknowledgment_check", sql: "((acknowledgment >= 0) AND (acknowledgment <= 2))");
                table.PrimaryKey(name: "managed_epoch_pkey", columns: x => x.installation);
            });

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 27, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
