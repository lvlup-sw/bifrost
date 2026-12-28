// The getting-started scenario for LevelUp.Bifrost.Schema: plan and apply a store's migrations from a deployment job
// instead of the command-line tool. src/Bifrost.Schema/README.md quotes the snippet below.
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Scenarios.GettingStarted;

internal static class SchemaMigrations
{
    internal static async Task MigrateAllocatorAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;

        #region schema-migrate
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var plan = await SchemaMigrator.PlanAsync("allocator", transaction, cancellationToken);
        if (plan.State != "current")
        {
            await SchemaMigrator.ApplyAsync("allocator", plan.Target, transaction, cancellationToken);
        }
        #endregion

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }
}
