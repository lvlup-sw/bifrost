// =============================================================================
// <copyright file="ServerTemplateDatabase.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Tests.Shared;

namespace Bifrost.Server.Tests;

/// <summary>
/// Clones isolated per-test databases from a pre-migrated <c>server-core-stores-v1</c> template database so server
/// tests skip re-running all 81 store migrations on every private database.
/// </summary>
internal static class ServerTemplateDatabase
{
    internal const string CoreStoresTemplateKey = "server-core-stores-v1";

    /// <summary>Creates a fresh isolated database cloned from the pre-migrated server stores template.</summary>
    /// <param name="baseConnectionString">Base PostgreSQL connection string for the target server.</param>
    /// <param name="databasePrefix">Short lowercase prefix for the created database identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The created database name, its connection string, and the admin connection string.</returns>
    internal static Task<(string DatabaseName, string ConnectionString, string AdminConnectionString)> CreateMigratedAsync(
        string baseConnectionString,
        string databasePrefix,
        CancellationToken cancellationToken = default) =>
        PostgresTestTemplateDatabase.CreateFromTemplateAsync(
            baseConnectionString,
            CoreStoresTemplateKey,
            databasePrefix,
            InstallCoreStoresAsync,
            cancellationToken);

    /// <summary>Leases a pre-migrated server stores database from the process pool, resetting it via <c>TRUNCATE</c> on disposal.</summary>
    /// <param name="baseConnectionString">Base PostgreSQL connection string for the target server.</param>
    /// <param name="databasePrefix">Short lowercase prefix for the database identifier on pool miss.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An exclusively leased database handle.</returns>
    internal static Task<PostgresTestTemplateDatabase.LeasedTestDatabase> LeaseMigratedAsync(
        string baseConnectionString,
        string databasePrefix,
        CancellationToken cancellationToken = default) =>
        PostgresTestTemplateDatabase.LeaseFromTemplateAsync(
            baseConnectionString,
            CoreStoresTemplateKey,
            databasePrefix,
            InstallCoreStoresAsync,
            cancellationToken);

    /// <summary>Installs all core Bifrost server stores into a fresh template database.</summary>
    /// <param name="templateConnectionString">Connection string targeting the template database.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task representing the asynchronous store installation.</returns>
    internal static async Task InstallCoreStoresAsync(string templateConnectionString, CancellationToken cancellationToken)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(templateConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source, cancellationToken);
    }
}
