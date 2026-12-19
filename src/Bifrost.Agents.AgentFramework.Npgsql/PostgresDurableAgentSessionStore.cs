// =============================================================================
// <copyright file="PostgresDurableAgentSessionStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Data.Common;
using System.Text.Json;

using Bifrost.Schema;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// Options controlling turn lease duration on <see cref="PostgresDurableAgentSessionStore"/>.
/// </summary>
public sealed class PostgresDurableAgentSessionStoreOptions
{
    /// <summary>Gets or sets the single-writer turn lease duration before an abandoned check-out can be reclaimed.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromMinutes(5);
}

/// <summary>
/// Dependency-injection extensions registering <see cref="PostgresDurableAgentSessionStore"/> as <see cref="IDurableAgentSessionStore"/>.
/// </summary>
public static class PostgresDurableAgentSessionStoreRegistration
{
    /// <summary>
    /// Registers a <see cref="PostgresDurableAgentSessionStore"/> backed by <paramref name="dataSource"/> as <see cref="IDurableAgentSessionStore"/>,
    /// replacing any session store registered earlier.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="dataSource">The PostgreSQL data source for the workload database.</param>
    /// <param name="configure">Optional callback configuring <see cref="PostgresDurableAgentSessionStoreOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddPostgresDurableAgentSessionStore(
        this IServiceCollection services,
        NpgsqlDataSource dataSource,
        Action<PostgresDurableAgentSessionStoreOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSource);
        var options = ValidateOptions(configure);
        services.RemoveAll<PostgresDurableAgentSessionStore>();
        services.AddSingleton(_ => new PostgresDurableAgentSessionStore(dataSource, options, ownsDataSource: false));
        services.RemoveAll<IDurableAgentSessionStore>();
        services.AddSingleton<IDurableAgentSessionStore>(provider => provider.GetRequiredService<PostgresDurableAgentSessionStore>());
        return services;
    }

    /// <summary>
    /// Registers a <see cref="PostgresDurableAgentSessionStore"/> backed by a Bifrost-configured <see cref="NpgsqlDataSource"/>
    /// created from <paramref name="connectionString"/>, replacing any session store registered earlier.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string for the workload database.</param>
    /// <param name="configure">Optional callback configuring <see cref="PostgresDurableAgentSessionStoreOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddPostgresDurableAgentSessionStore(
        this IServiceCollection services,
        string connectionString,
        Action<PostgresDurableAgentSessionStoreOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var options = ValidateOptions(configure);
        string normalized = ApplyDefaultDataSourceSettings(connectionString);
        services.RemoveAll<PostgresDurableAgentSessionStore>();
        services.AddSingleton(_ => new PostgresDurableAgentSessionStore(NpgsqlDataSource.Create(normalized), options, ownsDataSource: true));
        services.RemoveAll<IDurableAgentSessionStore>();
        services.AddSingleton<IDurableAgentSessionStore>(provider => provider.GetRequiredService<PostgresDurableAgentSessionStore>());
        return services;
    }

    /// <summary>
    /// Registers a <see cref="PostgresDurableAgentSessionStore"/> backed by the <see cref="NpgsqlDataSource"/> resolved from
    /// <paramref name="dataSourceFactory"/>, replacing any session store registered earlier.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="dataSourceFactory">Factory resolving the PostgreSQL data source from the service provider.</param>
    /// <param name="configure">Optional callback configuring <see cref="PostgresDurableAgentSessionStoreOptions"/>.</param>
    /// <returns>The same <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddPostgresDurableAgentSessionStore(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        Action<PostgresDurableAgentSessionStoreOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);
        var options = ValidateOptions(configure);
        services.RemoveAll<PostgresDurableAgentSessionStore>();
        services.AddSingleton(provider =>
        {
            var dataSource = dataSourceFactory(provider)
                ?? throw new InvalidOperationException("The durable agent session data source factory returned null.");
            return new PostgresDurableAgentSessionStore(dataSource, options, ownsDataSource: false);
        });
        services.RemoveAll<IDurableAgentSessionStore>();
        services.AddSingleton<IDurableAgentSessionStore>(provider => provider.GetRequiredService<PostgresDurableAgentSessionStore>());
        return services;
    }

    internal static PostgresDurableAgentSessionStoreOptions ValidateOptions(Action<PostgresDurableAgentSessionStoreOptions>? configure)
    {
        var options = new PostgresDurableAgentSessionStoreOptions();
        configure?.Invoke(options);
        ArgumentOutOfRangeException.ThrowIfLessThan(
            options.LeaseDuration,
            PostgresDurableAgentSessionStore.MinimumLeaseDuration,
            nameof(configure));
        return options;
    }

    private static string ApplyDefaultDataSourceSettings(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        var raw = new DbConnectionStringBuilder { ConnectionString = builder.ConnectionString };
        if (!raw.ContainsKey("No Reset On Close") && !raw.ContainsKey("NoResetOnClose"))
        {
            builder.NoResetOnClose = true;
        }

        if (!raw.ContainsKey("Max Auto Prepare") && !raw.ContainsKey("MaxAutoPrepare"))
        {
            builder.MaxAutoPrepare = 64;
        }

        if (!raw.ContainsKey("Auto Prepare Min Usages") && !raw.ContainsKey("AutoPrepareMinUsages") && builder.MaxAutoPrepare > 0)
        {
            builder.AutoPrepareMinUsages = 2;
        }

        return builder.ConnectionString;
    }
}

/// <summary>
/// PostgreSQL-backed <see cref="IDurableAgentSessionStore"/> storing serialized Microsoft Agent Framework <c>AgentSession</c>
/// snapshots in <c>bifrost_effects.agent_session</c> with expiring single-writer turn leases and optimistic revision fencing.
/// </summary>
public sealed class PostgresDurableAgentSessionStore : IRenewableAgentSessionStore, IAsyncDisposable
{
    private const string CheckOutSql = """
        WITH claimed AS (
            INSERT INTO bifrost_effects.agent_session AS s
                (tenant, session_id, revision, payload, lease_token, lease_expires_at, updated_at)
            VALUES ($1, $2, 0, NULL, $3, clock_timestamp() + $4, clock_timestamp())
            ON CONFLICT (tenant, session_id) DO UPDATE
            SET lease_token = EXCLUDED.lease_token,
                lease_expires_at = clock_timestamp() + $4,
                updated_at = clock_timestamp()
            WHERE s.lease_token IS NULL OR s.lease_expires_at <= clock_timestamp()
            RETURNING s.revision, s.payload::text
        )
        SELECT
            EXISTS (SELECT 1 FROM claimed),
            (SELECT revision FROM claimed),
            (SELECT payload FROM claimed)
        """;

    /// <summary>
    /// Ends a turn: it stores the payload and clears the lease. The statement follows the ownership protocol of
    /// U-10. The first step locks the session row by its identity, revision and token. The second step samples
    /// <c>clock_timestamp()</c> once, after the lock. The update applies only when the expiry is later than that
    /// sample, so an expiry equal to the sample is stale, and a lease that expires during the lock wait writes
    /// nothing. A check of the expiry in the scan that finds the row runs before the lock and is not enough. The
    /// lock is the one that the update takes, so the statement holds no stronger lock than before.
    /// </summary>
    private const string CommitSql = """
        WITH locked AS MATERIALIZED (
            SELECT s.tenant, s.session_id, s.revision, s.lease_token, s.lease_expires_at
            FROM bifrost_effects.agent_session AS s
            WHERE s.tenant = $1
              AND s.session_id = $2
              AND s.revision = $3
              AND s.lease_token = $4
            FOR NO KEY UPDATE
        ),
        checked AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS observed_at FROM locked
        )
        UPDATE bifrost_effects.agent_session AS s
        SET payload = $5::json,
            revision = c.revision + 1,
            lease_token = NULL,
            lease_expires_at = NULL,
            updated_at = c.observed_at
        FROM checked AS c
        WHERE s.tenant = c.tenant
          AND s.session_id = c.session_id
          AND s.revision = c.revision
          AND s.lease_token = c.lease_token
          AND c.lease_expires_at > c.observed_at
        """;

    private const string ReleaseSql = """
        UPDATE bifrost_effects.agent_session AS s
        SET lease_token = NULL,
            lease_expires_at = NULL,
            updated_at = clock_timestamp()
        WHERE s.tenant = $1
          AND s.session_id = $2
          AND s.lease_token = $3
        """;

    /// <summary>
    /// Extends a live lease and never shortens it. The statement follows the same ownership protocol as
    /// <see cref="CommitSql"/>: it locks the session row, then samples <c>clock_timestamp()</c> once, and derives
    /// the new expiry from that same sample. A lease that expired before the sample, also during the lock wait,
    /// is stale and stays as it is.
    /// </summary>
    private const string RenewSql = """
        WITH locked AS MATERIALIZED (
            SELECT s.tenant, s.session_id, s.revision, s.lease_token, s.lease_expires_at
            FROM bifrost_effects.agent_session AS s
            WHERE s.tenant = $1
              AND s.session_id = $2
              AND s.revision = $3
              AND s.lease_token = $4
            FOR NO KEY UPDATE
        ),
        checked AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS observed_at FROM locked
        )
        UPDATE bifrost_effects.agent_session AS s
        SET lease_expires_at = GREATEST(c.lease_expires_at, c.observed_at + $5),
            updated_at = c.observed_at
        FROM checked AS c
        WHERE s.tenant = c.tenant
          AND s.session_id = c.session_id
          AND s.revision = c.revision
          AND s.lease_token = c.lease_token
          AND c.lease_expires_at > c.observed_at
        """;

    private const string ReadSnapshotSql = """
        SELECT revision, payload::text
        FROM bifrost_effects.agent_session
        WHERE tenant = $1 AND session_id = $2
        """;

    internal static readonly TimeSpan MinimumLeaseDuration = TimeSpan.FromMilliseconds(30);

    private static readonly JsonDocumentOptions SnapshotOptions = new() { MaxDepth = 64 };

    private readonly NpgsqlDataSource dataSource;
    private readonly TimeSpan leaseDuration;
    private readonly bool ownsDataSource;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgresDurableAgentSessionStore"/> class over <paramref name="dataSource"/>.
    /// </summary>
    /// <param name="dataSource">PostgreSQL data source for the workload database.</param>
    /// <param name="configure">Optional callback configuring <see cref="PostgresDurableAgentSessionStoreOptions"/>.</param>
    public PostgresDurableAgentSessionStore(
        NpgsqlDataSource dataSource,
        Action<PostgresDurableAgentSessionStoreOptions>? configure = null)
        : this(
            dataSource ?? throw new ArgumentNullException(nameof(dataSource)),
            PostgresDurableAgentSessionStoreRegistration.ValidateOptions(configure),
            ownsDataSource: false)
    {
    }

    internal PostgresDurableAgentSessionStore(
        NpgsqlDataSource dataSource,
        PostgresDurableAgentSessionStoreOptions options,
        bool ownsDataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.LeaseDuration, MinimumLeaseDuration, nameof(options));
        this.dataSource = dataSource;
        this.leaseDuration = options.LeaseDuration;
        this.ownsDataSource = ownsDataSource;
    }

    /// <summary>Applies the current <c>effects</c> store migrations, which own <c>bifrost_effects.agent_session</c>.</summary>
    /// <param name="cancellationToken">Cancellation token for the migration.</param>
    /// <returns>A task that completes when the <c>effects</c> schema is current.</returns>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await this.InitializeAsync(transaction, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>Applies the current <c>effects</c> store migrations inside the caller's read-committed migration transaction.</summary>
    /// <param name="transaction">The caller's migration transaction.</param>
    /// <param name="cancellationToken">Cancellation token for the migration.</param>
    /// <returns>A task that completes when the <c>effects</c> schema is current.</returns>
    public Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), transaction, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<AgentSessionLease> CheckOutAsync(
        AgentSessionIdentity session,
        CancellationToken cancellationToken = default)
    {
        session.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        Guid token = Guid.CreateVersion7();

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(CheckOutSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = session.Tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = session.SessionId });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = token });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.leaseDuration });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || !reader.GetBoolean(0))
        {
            throw new InvalidOperationException($"Session '{session}' already has an active turn lease.");
        }

        long version = reader.GetInt64(1);
        JsonElement? snapshot = null;
        if (!await reader.IsDBNullAsync(2, cancellationToken))
        {
            using var document = JsonDocument.Parse(reader.GetString(2), SnapshotOptions);
            snapshot = document.RootElement.Clone();
        }

        return new AgentSessionLease(session, token, version, snapshot);
    }

    /// <inheritdoc />
    public async ValueTask CommitAsync(
        AgentSessionLease lease,
        JsonElement updatedSession,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        lease.Session.Validate();
        if (updatedSession.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            throw new ArgumentException("Updated session state must be a non-null JSON value.", nameof(updatedSession));
        }

        cancellationToken.ThrowIfCancellationRequested();
        string rawJson = updatedSession.GetRawText();
        try
        {
            using var readable = JsonDocument.Parse(rawJson, SnapshotOptions);
        }
        catch (JsonException error)
        {
            throw new ArgumentException(
                $"Updated session state is nested deeper than the {SnapshotOptions.MaxDepth} levels that the store reads back.",
                nameof(updatedSession),
                error);
        }

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(CommitSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.Tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.SessionId });
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = lease.Version });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = lease.LeaseToken });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = rawJson });

        int affected = await command.ExecuteNonQueryAsync(cancellationToken);
        if (affected == 0)
        {
            throw new InvalidOperationException(
                $"The session lease for '{lease.Session}' at revision {lease.Version} is stale or no longer active.");
        }
    }

    /// <inheritdoc />
    public async ValueTask ReleaseAsync(
        AgentSessionLease lease,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        lease.Session.Validate();
        cancellationToken.ThrowIfCancellationRequested();

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(ReleaseSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.Tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.SessionId });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = lease.LeaseToken });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <inheritdoc/>
    public TimeSpan LeaseDuration => this.leaseDuration;

    /// <summary>
    /// Extends an active <paramref name="lease"/> by the store's configured <see cref="PostgresDurableAgentSessionStoreOptions.LeaseDuration"/>
    /// when both the session revision and lease token still match.
    /// </summary>
    /// <param name="lease">The active lease to renew.</param>
    /// <param name="cancellationToken">Cancellation token for the renewal command.</param>
    /// <returns>A task that completes when the lease expiration has been extended.</returns>
    public async ValueTask RenewLeaseAsync(
        AgentSessionLease lease,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        lease.Session.Validate();
        cancellationToken.ThrowIfCancellationRequested();

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(RenewSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.Tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = lease.Session.SessionId });
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = lease.Version });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = lease.LeaseToken });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.leaseDuration });

        int affected = await command.ExecuteNonQueryAsync(cancellationToken);
        if (affected == 0)
        {
            throw new InvalidOperationException(
                $"The session lease for '{lease.Session}' at revision {lease.Version} is stale or no longer active.");
        }
    }

    /// <summary>Reads the latest committed session revision and snapshot for <paramref name="session"/> without acquiring a lease.</summary>
    /// <param name="session">The tenant-partitioned session identity.</param>
    /// <param name="cancellationToken">Cancellation token for the read query.</param>
    /// <returns>The committed revision and cloned JSON snapshot, or <c>(0, null)</c> when no turn has committed.</returns>
    public async ValueTask<(long Version, JsonElement? SerializedSession)> ReadSnapshotAsync(
        AgentSessionIdentity session,
        CancellationToken cancellationToken = default)
    {
        session.Validate();
        cancellationToken.ThrowIfCancellationRequested();

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(ReadSnapshotSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = session.Tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = session.SessionId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (0L, null);
        }

        long version = reader.GetInt64(0);
        if (await reader.IsDBNullAsync(1, cancellationToken))
        {
            return (version, null);
        }

        using var document = JsonDocument.Parse(reader.GetString(1), SnapshotOptions);
        return (version, document.RootElement.Clone());
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (this.ownsDataSource)
        {
            await this.dataSource.DisposeAsync();
        }
    }
}
