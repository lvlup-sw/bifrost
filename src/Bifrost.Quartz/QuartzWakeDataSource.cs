// =============================================================================
// <copyright file="QuartzWakeDataSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data.Common;

using Npgsql;
using Quartz.Impl.AdoJobStore.Common;

namespace Bifrost.Quartz;

/// <summary>Holds the data source that a Quartz wake host opens its connections from, and disposes it when Bifrost built it.</summary>
internal sealed class QuartzWakeDataSource : IAsyncDisposable
{
    private readonly bool owned;

    private QuartzWakeDataSource(NpgsqlDataSource value, bool owned)
    {
        this.Value = value;
        this.owned = owned;
    }

    internal NpgsqlDataSource Value { get; }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => this.owned ? this.Value.DisposeAsync() : ValueTask.CompletedTask;

    internal static QuartzWakeDataSource Create(QuartzWakeOptions options, IServiceProvider services)
    {
        if (options.DataSourceFactory is { } factory)
        {
            return new(factory(services) ?? throw new InvalidOperationException("The Quartz data source factory returned null."), owned: false);
        }

        var raw = new DbConnectionStringBuilder { ConnectionString = options.ConnectionString };
        var builder = new NpgsqlDataSourceBuilder(options.ConnectionString);
        if (!raw.ContainsKey("No Reset On Close") && !raw.ContainsKey("NoResetOnClose"))
        {
            builder.ConnectionStringBuilder.NoResetOnClose = true;
        }

        options.ConfigureDataSource!(services, builder);
        return new(builder.Build(), owned: true);
    }
}

/// <summary>Gives Quartz connections from an <see cref="NpgsqlDataSource"/>, so the data source supplies the credential.</summary>
/// <remarks>Quartz's own Npgsql description supplies the driver metadata and commands. Only connection creation differs.</remarks>
internal sealed class QuartzDataSourceProvider(NpgsqlDataSource dataSource, string connectionString) : IDbProvider
{
    private readonly DbProvider description = new("Npgsql", connectionString);

    /// <inheritdoc/>
    public DbMetadata Metadata => this.description.Metadata;

    /// <inheritdoc/>
    public string ConnectionString
    {
        get => dataSource.ConnectionString;
        set => throw new NotSupportedException("The data source owns the Quartz connection string.");
    }

    /// <inheritdoc/>
    public DbCommand CreateCommand() => this.description.CreateCommand();

    /// <inheritdoc/>
    public DbConnection CreateConnection() => dataSource.CreateConnection();

    /// <inheritdoc/>
    public void Shutdown()
    {
    }
}
