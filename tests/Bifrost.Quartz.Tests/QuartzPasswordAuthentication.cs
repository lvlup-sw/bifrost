// =============================================================================
// <copyright file="QuartzPasswordAuthentication.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Quartz.Tests;

/// <summary>
/// The password-authenticated PostgreSQL fixture in <c>BIFROST_PASSWORD_AUTH_TEST_CONN</c>, which
/// <c>scripts/ci/durable-validation.sh</c> starts with SCRAM required. The workload fixture trusts every login,
/// so a test of password sign-in passes there without the password ever being read (bifrost#434).
/// </summary>
internal static class QuartzPasswordAuthentication
{
    internal const string Variable = "BIFROST_PASSWORD_AUTH_TEST_CONN";

    /// <summary>Creates a database on the fixture that is dropped on dispose.</summary>
    internal static async Task<OwnedDatabase> CreateDatabaseAsync(CancellationToken cancellationToken)
    {
        var bootstrap = Environment.GetEnvironmentVariable(Variable) ?? throw new InvalidOperationException($"Set {Variable}.");
        var name = $"bifrost_quartz_pw_{Guid.NewGuid():N}";
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bootstrap, cancellationToken);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
        return new OwnedDatabase(bootstrap, name);
    }

    /// <summary>Returns whether the server refuses a login that carries no password.</summary>
    internal static async Task<bool> RefusesWithoutPasswordAsync(string connectionString, CancellationToken cancellationToken)
    {
        var passwordless = new NpgsqlConnectionStringBuilder(connectionString) { Password = null, Pooling = false };
        try
        {
            await using var connection = await WorkflowConnectionScope.OpenDedicatedAsync(passwordless.ConnectionString, cancellationToken);
            return false;
        }
        catch (PostgresException error) when (error.SqlState is PostgresErrorCodes.InvalidPassword or PostgresErrorCodes.InvalidAuthorizationSpecification)
        {
            return true;
        }
        catch (NpgsqlException error) when (error.Message.Contains("password", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
    }

    /// <summary>A database on the fixture, dropped on dispose.</summary>
    internal sealed class OwnedDatabase(string bootstrap, string name) : IAsyncDisposable
    {
        internal string ConnectionString { get; } =
            new NpgsqlConnectionStringBuilder(bootstrap) { Database = name, Pooling = false }.ConnectionString;

        public async ValueTask DisposeAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bootstrap);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand($"DROP DATABASE {PgIdentifier.Quote(name)} WITH (FORCE)", connection);
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>Skips a test unless the password-authenticated fixture is configured.</summary>
    internal sealed class RequiredAttribute()
        : SkipAttribute($"Set {Variable} to a password-authenticated PostgreSQL fixture")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(Variable)));
    }
}
