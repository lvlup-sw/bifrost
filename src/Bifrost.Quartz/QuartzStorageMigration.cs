// =============================================================================
// <copyright file="QuartzStorageMigration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Durable.Workflow;

namespace Bifrost.Quartz;

/// <summary>Creates the PostgreSQL schema that a provisioned Quartz wake names in its table prefix.</summary>
/// <remarks>
/// Quartz creates its tables when the scheduler starts, but not the schema that holds them. The workflow storage
/// migration runs this step, so a new database needs no host code. It uses the same connection as Quartz.
/// </remarks>
internal sealed class QuartzStorageMigration(QuartzWakeOptions options) : IDurableStorageMigration
{
    /// <summary>Returns the schema part of a validated table prefix, or <see langword="null"/> for the default schema.</summary>
    /// <param name="tablePrefix">A prefix that <see cref="QuartzWakeRegistration.ValidPrefix"/> accepted.</param>
    /// <returns>The lowercase schema name, or <see langword="null"/>.</returns>
    internal static string? Schema(string tablePrefix)
    {
        int dot = tablePrefix.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? null : tablePrefix[..dot];
    }

    /// <inheritdoc/>
    public async ValueTask ApplyAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        var schema = Schema(options.TablePrefix) ?? throw new InvalidOperationException("The Quartz table prefix names no schema.");
        await using var connection = options.UsesDataSource
            ? services.GetRequiredService<QuartzWakeDataSource>().Value.CreateConnection()
            : new NpgsqlConnection(options.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await using var create = new NpgsqlCommand($"CREATE SCHEMA IF NOT EXISTS {QuoteIdentifier(schema)}", connection);
        await create.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Quotes a PostgreSQL identifier and doubles each embedded quote.</summary>
    /// <param name="value">The identifier.</param>
    /// <returns>The quoted identifier.</returns>
    internal static string QuoteIdentifier(string value) => $"\"{value.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
}
