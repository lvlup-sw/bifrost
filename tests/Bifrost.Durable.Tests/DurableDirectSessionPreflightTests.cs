using Bifrost.Durable.Workflow;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies startup detection of direct PostgreSQL session requirements.</summary>
public sealed class DurableDirectSessionPreflightTests
{
    [Test]
    public async Task DirectPostgresSessionPassesListenNotifyPreflight()
    {
        var connectionString = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            Skip.Test("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL database");
        }

        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await DurableSchemaPreflight.VerifyDirectSessionAsync(dataSource, TimeSpan.FromSeconds(5), CancellationToken.None);
    }

    [Test]
    public async Task SingleConnectionPoolPassesListenNotifyPreflight()
    {
        var connectionString = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            Skip.Test("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL database");
        }

        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = true,
            MaxPoolSize = 1,
        };
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);
        await DurableSchemaPreflight.VerifyDirectSessionAsync(dataSource, TimeSpan.FromSeconds(5), CancellationToken.None);
    }

    [Test]
    public async Task TransactionPoolerFailureMessageNamesPoolersAndRemediation()
    {
        var error = DurableSchemaPreflight.CreateTransactionPoolerException(null);
        await Assert.That(error.Message).Contains("direct PostgreSQL session");
        await Assert.That(error.Message).Contains("Hyperdrive");
        await Assert.That(error.Message).Contains("PgBouncer");
        await Assert.That(error.Message).Contains("LISTEN/NOTIFY");
    }
}
