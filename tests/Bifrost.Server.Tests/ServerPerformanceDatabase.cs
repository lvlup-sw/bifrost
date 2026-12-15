namespace Bifrost.Server.Tests;

/// <summary>
/// WAL positions and heap pruning depend on other sessions, even across databases.
/// Use the isolated CI instance for non-parallel measurements, or a quiet local server.
/// </summary>
internal static class ServerPerformanceDatabase
{
    internal static string GetConnectionString()
    {
        var connection = Environment.GetEnvironmentVariable("BIFROST_SERVER_PERF_TEST_CONN")
            ?? Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(connection), "Set BIFROST_SERVER_PERF_TEST_CONN to a disposable PostgreSQL server.");
        return connection!;
    }
}
