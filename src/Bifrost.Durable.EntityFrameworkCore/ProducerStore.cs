using System.Collections.Concurrent;
using System.Transactions;

using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>Runs application writes and durable submissions on a single trusted tenant data source.</summary>
[Bifrost.Conventions.ProviderCapability(
    "efcore-transactional-producer",
    RequiredMember = nameof(InstallAsync),
    TestBinding = "Bifrost.Durable.Tests.ProducerTests")]
public sealed partial class ProducerStore
{
    private static readonly ConcurrentDictionary<string, byte> AmbientScopes = new(StringComparer.Ordinal);
    private readonly NpgsqlDataSource source;
    private readonly Type owner;
    private readonly string tenant;

    /// <summary>Creates a tenant binding. The application owns the data source and selects the outbox context type.</summary>
    public ProducerStore(string tenant, NpgsqlDataSource source, Type owner)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(owner);
        if (!typeof(DbContext).IsAssignableFrom(owner) || owner.IsAbstract)
        {
            throw new ArgumentException("Choose a concrete EF Core outbox owner.", nameof(owner));
        }

        this.tenant = tenant;
        this.source = source;
        this.owner = owner;
    }

    /// <summary>Installs the producer schema before enabling writers.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var command = new NpgsqlCommand("""
            SELECT pg_advisory_xact_lock(581001);
            CREATE SCHEMA IF NOT EXISTS bifrost_producer;
            CREATE TABLE IF NOT EXISTS bifrost_producer.command (
                tenant text NOT NULL, command_id uuid NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (tenant, command_id));
            CREATE TABLE IF NOT EXISTS bifrost_producer.delivery (
                sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tenant text NOT NULL, command_id uuid NOT NULL,
                delivery_id uuid NOT NULL UNIQUE, ordering_key text NOT NULL, destination text NOT NULL,
                origin text NOT NULL, occurrence text, policy_revision bigint, payload text NOT NULL,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                state text NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0,
                eligible_at timestamptz NOT NULL DEFAULT clock_timestamp(), lease_id uuid, lease_until timestamptz,
                FOREIGN KEY (tenant, command_id) REFERENCES bifrost_producer.command);
            ALTER TABLE bifrost_producer.delivery ADD COLUMN IF NOT EXISTS partition_sequence bigint;
            CREATE TABLE IF NOT EXISTS bifrost_producer.partition_sequence (
                tenant text NOT NULL, ordering_key text NOT NULL, position bigint NOT NULL CHECK (position > 0),
                PRIMARY KEY (tenant, ordering_key));
            CREATE UNIQUE INDEX IF NOT EXISTS producer_partition_sequence
                ON bifrost_producer.delivery(tenant, ordering_key, partition_sequence) WHERE partition_sequence IS NOT NULL;
            CREATE INDEX IF NOT EXISTS producer_pending_key ON bifrost_producer.delivery (tenant, ordering_key, sequence)
                WHERE state <> 'delivered';
            """, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }

    /// <summary>Executes once per tenant and command ID. Returns false for an already recorded command.</summary>
    /// <remarks>In a TransactionScope, true means staged. The outer scope decides commit or rollback.</remarks>
    public async Task<bool> ExecuteAsync(string authenticatedTenant, Guid commandId, Func<ProducerSession, Task> write,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfEqual(commandId, Guid.Empty);
        if (!string.Equals(authenticatedTenant, this.tenant, StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException("The authenticated tenant cannot use this producer.");
        }

        if (InsideScopedWrite.Value)
        {
            throw new InvalidOperationException("Use the active producer session instead of opening a nested transaction.");
        }

        if (Transaction.Current is { } ambient)
        {
            return await this.EnlistAmbientAsync(ambient, commandId, write, cancellationToken);
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        var session = new ProducerSession(this.tenant, commandId, this.owner, connection, transaction);
        var inserted = await session.StageAsync(write, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        await session.ConfirmAsync();
        return inserted;
    }

    /// <summary>Retries a deterministic command only after PostgreSQL reports a deadlock victim. An uncertain commit must be reconciled by ID.</summary>
    public Task<bool> ExecuteWithRetryAsync(string authenticatedTenant, Guid commandId, int maxAttempts,
        Func<ProducerSession, Task> write, CancellationToken cancellationToken = default) =>
        this.ExecuteAttemptsAsync(authenticatedTenant, commandId, maxAttempts, write, System.Data.IsolationLevel.ReadCommitted, cancellationToken);

    private async Task<bool> EnlistAmbientAsync(Transaction ambient, Guid commandId, Func<ProducerSession, Task> write,
        CancellationToken cancellationToken)
    {
        using var vote = new TransactionScope(TransactionScopeOption.Required, TransactionScopeAsyncFlowOption.Enabled);
        var info = ambient.TransactionInformation;
        var identity = info.LocalIdentifier;
        if (info.DistributedIdentifier != Guid.Empty || !new NpgsqlConnectionStringBuilder(this.source.ConnectionString).Enlist ||
            !AmbientScopes.TryAdd(identity, 0))
        {
            throw new InvalidOperationException("Use one enlisted producer session for the entire ambient transaction.");
        }

        ambient.TransactionCompleted += (_, _) => AmbientScopes.TryRemove(identity, out _);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        connection.EnlistTransaction(ambient);
        var session = new ProducerSession(this.tenant, commandId, this.owner, connection, null);
        var inserted = await session.StageAsync(write, cancellationToken);
        ambient.TransactionCompleted += (_, args) =>
        {
            if (args.Transaction?.TransactionInformation.Status == TransactionStatus.Committed)
            {
                session.ConfirmEvents();
            }
        };
        vote.Complete();
        return inserted;
    }
}
