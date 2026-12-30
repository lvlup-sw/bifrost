namespace Bifrost.Durable.Tests;

/// <summary>The same Debian PostgreSQL image used for the CI migration and recovery checks.</summary>
internal static class PostgresTestImage
{
    public static string Native { get; } = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "postgres-image.txt")).Trim();
}
