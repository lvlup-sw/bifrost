using Bifrost.Postgres;
using Bifrost.Schema;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed class StoreMigrationModelTests
{
    [Test]
    [Arguments("allocator")]
    [Arguments("effects")]
    [Arguments("scheduler")]
    [Arguments("control")]
    [Arguments("catalog")]
    [Arguments("runner")]
    [Arguments("workflow")]
    public async Task StoreModelMatchesItsMigrationSnapshotAndTarget(string store)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var connection = WorkflowConnectionScope.CreateForProvider(source);
        using var context = StoreDefinition.Get(store).Open(connection);
        await Assert.That(context.Database.HasPendingModelChanges()).IsFalse();
        await Assert.That(context.Database.GetMigrations().Last()).IsEqualTo(SchemaMigrator.CurrentTarget(store));
    }
}
