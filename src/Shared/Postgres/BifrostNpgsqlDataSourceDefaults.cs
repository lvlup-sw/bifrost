// =============================================================================
// <copyright file="BifrostNpgsqlDataSourceDefaults.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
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
        var csb = builder.ConnectionStringBuilder;
        if (csb.MaxAutoPrepare == 0 && maxAutoPrepare > 0)
        {
            csb.MaxAutoPrepare = maxAutoPrepare;
        }

        if (csb.AutoPrepareMinUsages == 5 && autoPrepareMinUsages > 0)
        {
            csb.AutoPrepareMinUsages = autoPrepareMinUsages;
        }

        if (enableNoResetOnClose && csb.Pooling)
        {
            csb.NoResetOnClose = true;
        }

        return builder;
    }

    /// <summary>Configures <paramref name="builder"/> for dedicated unpooled sessions (<c>LISTEN</c>, session advisory locks).</summary>
    /// <param name="builder">The data source builder to configure.</param>
    /// <returns>The configured <paramref name="builder"/>.</returns>
    public static NpgsqlDataSourceBuilder ConfigureDedicatedSession(NpgsqlDataSourceBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var csb = builder.ConnectionStringBuilder;
        csb.Pooling = false;
        csb.NoResetOnClose = false;
        return builder;
    }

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
        ConfigureDedicatedSession(builder);
        configure?.Invoke(builder);
        return builder.Build();
    }
}
