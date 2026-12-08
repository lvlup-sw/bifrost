using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Pins the relaxed shard dispatch functions to index plans.
/// </summary>
/// <remarks>
/// <para>
/// PostgreSQL caches the plan of every statement these functions run, and of every statement their triggers and
/// foreign-key checks run, for the life of the backend. After five executions the plan cache may switch to a generic
/// plan, which is planned once against the table sizes of that moment and reused until the next invalidation
/// (ANALYZE, autovacuum, DDL). Every statement on this path is a keyed lookup, so an index plan is right at every
/// size; a sequential scan is cheaper only while a table is a few pages long.
/// </para>
/// <para>
/// The failure this removes: the foreign-key check that <c>attempt_event_outcome</c> runs for each completion
/// (<c>SELECT 1 FROM ONLY outcome x WHERE tenant = $1 AND work_id = $2 AND revision = $3 FOR KEY SHARE</c>) plans a
/// sequential scan when <c>outcome</c> was analyzed at about 250 rows or fewer. That plan then stays in use while the
/// drain grows <c>outcome</c> by thousands of rows, so each completion scans the whole table. A 20,000-job relaxed
/// drain fell from about 12,500 to about 3,500 jobs/s in roughly half of the runs on a fresh database.
/// </para>
/// <para>
/// <c>enable_seqscan = off</c> applies only while one of these functions runs, including the triggers and
/// foreign-key checks it fires, and it changes only which plan is built, not how often. The plans stay cached and
/// generic, so no statement is replanned per call, as it would be under <c>plan_cache_mode = force_custom_plan</c>.
/// A statement that has no index path still gets its sequential scan.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000023_IndexPinnedRelaxedPlans")]
internal sealed class IndexPinnedRelaxedPlans : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER FUNCTION bifrost_allocation.grant_relaxed_shard_core(
                text, integer, integer, integer, integer, integer, interval, interval, boolean, interval)
                SET enable_seqscan = off;

            ALTER FUNCTION bifrost_allocation.grant_relaxed_shard_batch(
                text, integer, integer, integer, interval, interval, boolean, interval)
                SET enable_seqscan = off;

            ALTER FUNCTION bifrost_allocation.complete_relaxed_shard_batch(
                text[], uuid[], uuid[], smallint[], text[], text[], text)
                SET enable_seqscan = off;

            ALTER FUNCTION bifrost_allocation.handoff_relaxed_shard_batch(
                text[], uuid[], uuid[], smallint[], text[], text[], text, integer, integer, boolean, integer,
                interval, interval, boolean, interval)
                SET enable_seqscan = off;
            """);

        migrationBuilder.InsertData(
            table: "migration", column: "version", columnType: "integer", value: 23, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
