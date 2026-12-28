// =============================================================================
// <copyright file="BifrostNpgsqlDataSourceDefaults.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Data.Common;
using Npgsql;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Canonical <see cref="NpgsqlDataSourceBuilder"/> defaults across all Bifrost PostgreSQL packages (BFI020).
/// Pins <c>MaxAutoPrepare = 64</c>, <c>AutoPrepareMinUsages = 2</c>, and <c>NoResetOnClose = true</c> on pooled
/// workload data sources, and forces <c>Pooling = false</c> / <c>NoResetOnClose = false</c> on dedicated session sources.
/// </summary>
[ResourcePrimitive]
internal static class BifrostNpgsqlDataSourceDefaults
{
    /// <summary>Default maximum auto-prepared statements per physical connection.</summary>
    public const int DefaultMaxAutoPrepare = 64;

    /// <summary>Default execution count before Npgsql auto-prepares a statement.</summary>
    public const int DefaultAutoPrepareMinUsages = 2;

    /// <summary>Applies canonical pooled-workload settings (<c>MaxAutoPrepare</c>, <c>AutoPrepareMinUsages</c>, <c>NoResetOnClose</c>) unless overridden in the connection string.</summary>
    /// <param name="builder">The data source builder to configure.</param>
    /// <param name="maxAutoPrepare">Default <c>MaxAutoPrepare</c> when unset (<c>0</c>) on the connection string.</param>
    /// <param name="autoPrepareMinUsages">Default <c>AutoPrepareMinUsages</c> when at Npgsql's default (<c>5</c>).</param>
    /// <param name="enableNoResetOnClose">Whether to enable <c>NoResetOnClose = true</c> on pooled connections.</param>
    /// <returns>The configured <paramref name="builder"/>.</returns>
    public static NpgsqlDataSourceBuilder ConfigurePooledWorkload(
        NpgsqlDataSourceBuilder builder,
        int maxAutoPrepare = DefaultMaxAutoPrepare,
        int autoPrepareMinUsages = DefaultAutoPrepareMinUsages,
        bool enableNoResetOnClose = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ApplyDefaults(builder.ConnectionStringBuilder, maxAutoPrepare, autoPrepareMinUsages, enableNoResetOnClose);
        return builder;
    }

    /// <summary>Applies workload defaults without overwriting an explicit setting, including a zero or false value.</summary>
    internal static void ApplyDefaults(
        NpgsqlConnectionStringBuilder settings,
        int maxAutoPrepare = DefaultMaxAutoPrepare,
        int autoPrepareMinUsages = DefaultAutoPrepareMinUsages,
        bool enableNoResetOnClose = true)
    {
        ArgumentNullException.ThrowIfNull(settings);
        var explicitSettings = new DbConnectionStringBuilder { ConnectionString = settings.ConnectionString };
        if (maxAutoPrepare > 0 && !explicitSettings.ContainsKey("Max Auto Prepare") && !explicitSettings.ContainsKey("MaxAutoPrepare"))
        {
            settings.MaxAutoPrepare = maxAutoPrepare;
        }

        if (settings.MaxAutoPrepare > 0 && autoPrepareMinUsages > 0
            && !explicitSettings.ContainsKey("Auto Prepare Min Usages") && !explicitSettings.ContainsKey("AutoPrepareMinUsages"))
        {
            settings.AutoPrepareMinUsages = autoPrepareMinUsages;
        }

        if (enableNoResetOnClose && settings.Pooling && !explicitSettings.ContainsKey("No Reset On Close")
            && !explicitSettings.ContainsKey("NoResetOnClose"))
        {
            settings.NoResetOnClose = true;
        }
    }

    /// <summary>Returns a workload connection string before pool sizing or application-specific configuration.</summary>
    internal static string Normalize(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var settings = new NpgsqlConnectionStringBuilder(connectionString);
        ApplyDefaults(settings);
        return settings.ConnectionString;
    }

    /// <summary>
    /// Starts caller configuration of a data source from the pooled-workload defaults, preserving all supplied
    /// settings. A dedicated session replaces the defaults with <see cref="ConfigureDedicatedSession"/>.
    /// </summary>
    internal static NpgsqlDataSourceBuilder CreateBuilder(string connectionString) => ConfigurePooledWorkload(new(connectionString));

    /// <summary>Builds a data source after its owner has supplied all settings and credential providers.</summary>
    internal static NpgsqlDataSource BuildConfigured(NpgsqlDataSourceBuilder builder) => builder.Build();

    /// <summary>Configures <paramref name="builder"/> for dedicated unpooled sessions (<c>LISTEN</c>, session advisory locks).</summary>
    /// <param name="builder">The data source builder to configure.</param>
    /// <returns>The configured <paramref name="builder"/>.</returns>
    public static NpgsqlDataSourceBuilder ConfigureDedicatedSession(NpgsqlDataSourceBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ApplyDedicatedSession(builder.ConnectionStringBuilder);
        return builder;
    }

    /// <summary>Session state must live on one physical socket that closes with the owner.</summary>
    internal static void ApplyDedicatedSession(NpgsqlConnectionStringBuilder settings)
    {
        settings.Multiplexing = false;
        settings.Pooling = false;
        settings.NoResetOnClose = false;
        settings.MaxAutoPrepare = 0;
    }

    /// <summary>Builds a pooled data source without changing the caller's settings object.</summary>
    internal static NpgsqlDataSource CreatePooled(NpgsqlConnectionStringBuilder settings) =>
        CreatePooled(settings.ConnectionString);

    /// <summary>Builds a canonical pooled-workload <see cref="NpgsqlDataSource"/>.</summary>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <param name="configure">Optional extension hook (e.g. <c>UseVector()</c> or logging).</param>
    /// <param name="maxAutoPrepare">Default <c>MaxAutoPrepare</c> when unset.</param>
    /// <param name="autoPrepareMinUsages">Default <c>AutoPrepareMinUsages</c> when unset.</param>
    /// <param name="enableNoResetOnClose">Whether to set <c>NoResetOnClose = true</c> when pooling is enabled.</param>
    /// <returns>A built <see cref="NpgsqlDataSource"/>.</returns>
    public static NpgsqlDataSource CreatePooled(
        string connectionString,
        Action<NpgsqlDataSourceBuilder>? configure = null,
        int maxAutoPrepare = DefaultMaxAutoPrepare,
        int autoPrepareMinUsages = DefaultAutoPrepareMinUsages,
        bool enableNoResetOnClose = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        ConfigurePooledWorkload(builder, maxAutoPrepare, autoPrepareMinUsages, enableNoResetOnClose);
        configure?.Invoke(builder);
        return builder.Build();
    }

    /// <summary>Builds a dedicated unpooled <see cref="NpgsqlDataSource"/> for session-stateful operations.</summary>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <param name="configure">Optional builder customization.</param>
    /// <returns>An unpooled <see cref="NpgsqlDataSource"/>.</returns>
    public static NpgsqlDataSource CreateDedicated(
        string connectionString,
        Action<NpgsqlDataSourceBuilder>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        configure?.Invoke(builder);
        ConfigureDedicatedSession(builder);
        return builder.Build();
    }
}
