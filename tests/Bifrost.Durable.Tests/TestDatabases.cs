using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>Sizes a test's connection pool to what the test holds at the same time.</summary>
/// <remarks>
/// The configured connection string sets a small pool on CI. A test that holds more connections at
/// once than that pool allows waits for the pool timeout and fails, whatever the speed of the host.
/// </remarks>
internal static class TestDatabases
{
    /// <summary>Returns <paramref name="connectionString"/> with a pool of at least <paramref name="connections"/>.</summary>
    /// <param name="connectionString">The configured connection string.</param>
    /// <param name="connections">The most connections the test holds at the same time.</param>
    /// <returns>The connection string with a large enough pool.</returns>
    public static string WithMinimumPoolSize(string connectionString, int connections)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        if (!builder.Pooling || builder.MaxPoolSize >= connections)
        {
            return connectionString;
        }

        builder.MaxPoolSize = connections;
        return builder.ConnectionString;
    }
}
