// The getting-started scenario for LevelUp.Bifrost.Schema: plan and apply a store's migrations from a deployment job
// instead of the command-line tool. src/Bifrost.Schema/README.md quotes the snippet below.
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Scenarios.GettingStarted;

internal static class SchemaMigrations
{
    internal static async Task MigrateAllocatorAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        // begin-snippet: schema-migrate
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var plan = await SchemaMigrator.PlanAsync("allocator", transaction, cancellationToken);
        if (plan.State != "current")
        {
            await SchemaMigrator.ApplyAsync("allocator", plan.Target, transaction, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        // end-snippet
    }
}
