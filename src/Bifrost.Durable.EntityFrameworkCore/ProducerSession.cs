using System.Globalization;
using System.Security.Claims;

using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>A serialized domain event captured after flushing generated fields.</summary>
public sealed record ProducerEvent(string Destination, string OrderingKey, string Origin, string Payload,
    string? Occurrence = null, long? PolicyRevision = null)
{
    /// <summary>Assign a gapless committed position within this tenant and key. Use one cooperating receiver ledger per key.</summary>
    public bool StrictOrder { get; init; }

    /// <summary>The earliest database time to publish this event. Later items on this key remain behind it.</summary>
    public DateTimeOffset? NotBefore { get; init; }
}

/// <summary>One command on the producer connection. Use within the supplied callback only.</summary>
public sealed class ProducerSession
{
    private readonly string tenant;
    private readonly Guid commandId;
    private readonly Type owner;
    private readonly NpgsqlTransaction? transaction;
    private readonly List<Action> confirmations = [];
    private readonly List<CallerTransactionCommit> commits = [];
    private DbContext? publisher;
    private int ordinal;
    private bool active;
    private bool conflicted;

    internal ProducerSession(string tenant, Guid commandId, Type owner, NpgsqlConnection connection, NpgsqlTransaction? transaction)
    {
        this.tenant = tenant;
        this.commandId = commandId;
        this.owner = owner;
        this.Connection = connection;
        this.transaction = transaction;
    }

    /// <summary>The open connection to pass to each module's UseNpgsql call without transferring ownership.</summary>
    public NpgsqlConnection Connection { get; }

    /// <summary>Attaches one module to the producer transaction before repository calls.</summary>
    public async Task EnlistAsync(DbContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        this.RequireActive();
        if (!context.Database.IsNpgsql() || !ReferenceEquals(context.Database.GetDbConnection(), this.Connection) ||
            context.Database.CurrentTransaction is not null)
        {
            throw new InvalidOperationException("Use an unbound PostgreSQL context on the producer connection.");
        }

        if (this.transaction is not null)
        {
            await VerifyEnlistmentAsync(context, await context.Database.UseTransactionAsync(this.transaction, cancellationToken));
        }

        if (context.GetType() == this.owner)
        {
            this.publisher = this.publisher is null ? context : throw new InvalidOperationException("Only one outbox owner can enlist.");
        }
    }

    /// <summary>Stages insert-only activity history in bounded EF batches within the command transaction.</summary>
    /// <remarks>Supply a fresh, dedicated context on the session connection. Each successful chunk detaches its
    /// entities. Failure invalidates the whole producer session, including previously flushed chunks.</remarks>
    public async Task<int> SaveActivitiesAsync<TActivity>(DbContext context, IEnumerable<TActivity> activities, int batchSize,
        CancellationToken cancellationToken = default)
        where TActivity : class
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(activities);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(batchSize, 4096);
        this.RequireActive();
        if (this.transaction is null || context.ChangeTracker.Entries().Any())
            throw new InvalidOperationException("Use an explicit producer transaction and a dedicated empty activity context.");

        await this.EnlistAsync(context, cancellationToken);
        try
        {
            int count = 0;
            foreach (var chunk in activities.Chunk(batchSize))
            {
                cancellationToken.ThrowIfCancellationRequested();
                await context.Set<TActivity>().AddRangeAsync(chunk, cancellationToken);
                if (await context.SaveChangesAsync(cancellationToken) != chunk.Length)
                    throw new InvalidOperationException("Each activity must map to one new history entry.");
                context.ChangeTracker.Clear();
                count = checked(count + chunk.Length);
            }

            return count;
        }
        catch
        {
            this.conflicted = true;
            throw;
        }
    }

    /// <summary>Stages a caller-owned workflow operation and retains its post-commit wake.</summary>
    public async Task StageWorkflowAsync(Func<NpgsqlTransaction, Task<CallerTransactionCommit>> stage)
    {
        ArgumentNullException.ThrowIfNull(stage);
        this.RequireActive();
        this.commits.Add(await stage(this.transaction ??
            throw new InvalidOperationException("Use a durable intent inside an ambient transaction.")));
    }

    /// <summary>Stages a calendar instance with the business write on the selected tenant's store.</summary>
    public async Task<CalendarReceipt> ScheduleAsync(PostgresWorkflowScheduleJournal journal, PostgresScheduleBindings bindings,
        ClaimsPrincipal actor, RuntimeCalendarCommand command, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(actor);
        this.RequireActive();
        if (actor.Identity is not ClaimsIdentity identity || identity.FindFirst("tenant")?.Value != this.tenant)
        {
            throw new UnauthorizedAccessException("The calendar belongs to another tenant.");
        }

        var current = this.transaction ?? throw new InvalidOperationException("Calendar writes require an explicit transaction.");
        return await journal.StageCalendarAsync(current, bindings, actor, command, now, cancellationToken);
    }

    /// <summary>Appends an application event only if the current stream version matches the caller's expectation.</summary>
    /// <remarks>False aborts the command. Respond with a conflict and reload the stream before submitting another command.
    /// The application's event store supplies both callbacks. They run on the producer transaction while this session
    /// holds the stream lock: <paramref name="readVersion"/> returns the current version, or zero for no stream, and
    /// <paramref name="append"/> writes the event at the next version.</remarks>
    public async Task<bool> TryAppendAsync(Guid streamId, long expectedVersion,
        Func<NpgsqlTransaction, CancellationToken, Task<long>> readVersion,
        Func<NpgsqlTransaction, CancellationToken, Task> append,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(readVersion);
        ArgumentNullException.ThrowIfNull(append);
        ArgumentOutOfRangeException.ThrowIfEqual(streamId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegative(expectedVersion);
        this.RequireActive();
        var current = this.transaction ?? throw new InvalidOperationException("Stream writes require an explicit transaction.");
        await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 581003))", this.Connection, current);
        PgParamBuilder.For(gate.Parameters).Text(streamId.ToString("N"));
        await gate.ExecuteNonQueryAsync(cancellationToken);
        if (await readVersion(current, cancellationToken) != expectedVersion)
        {
            this.conflicted = true;
            return false;
        }

        await append(current, cancellationToken);
        return true;
    }

    /// <summary>Completes the issuing tenant's lease. Refused or previously applied outcomes abort the new business write.</summary>
    public async Task CompleteAsync(DurableOutcomeWriter writer, DispatchAddress address, Guid workId, Guid leaseId,
        AllocationOutcome outcome, DurableTypedResult? result = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(writer);
        ArgumentNullException.ThrowIfNull(address);
        if (address.Tenant != this.tenant)
        {
            throw new UnauthorizedAccessException("The lease belongs to another tenant.");
        }

        await this.StageWorkflowAsync(async transaction =>
        {
            var completion = await writer.CompleteAsync(transaction, address, workId, leaseId, outcome, result, cancellationToken);
            if (completion.Outcome.Status != OutcomeStatus.Applied)
            {
                throw new InvalidOperationException($"Outcome was not applied ({completion.Outcome.Status}).");
            }

            return completion.Commit;
        });
    }

    /// <summary>Registers a synchronous event cleanup action after confirmed commit.</summary>
    public void OnCommitted(Action confirm)
    {
        ArgumentNullException.ThrowIfNull(confirm);
        this.RequireActive();
        this.confirmations.Add(confirm);
    }

    /// <summary>Stages one immutable delivery with a stable identity derived from command and event order.</summary>
    public async Task<Guid> PublishAsync(DbContext ownerContext, ProducerEvent message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ownerContext);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.Destination);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.OrderingKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.Origin);
        ArgumentNullException.ThrowIfNull(message.Payload);
        this.RequireActive();
        if (!ReferenceEquals(ownerContext, this.publisher) || !ReferenceEquals(ownerContext.Database.GetDbConnection(), this.Connection))
        {
            throw new InvalidOperationException("Only the enlisted owner may write the outbox.");
        }

        var identity = string.Create(CultureInfo.InvariantCulture, $"{this.tenant}/{this.commandId:N}/{this.ordinal++}");
        var deliveryId = Utf8Sha256.DeterministicGuid(identity);
        await using var command = new NpgsqlCommand("""
            WITH locked AS MATERIALIZED (SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $4, 581002))),
            numbered AS (
                INSERT INTO bifrost_producer.partition_sequence AS s(tenant, ordering_key, position)
                SELECT $1, $4, 1 FROM locked WHERE $10
                ON CONFLICT (tenant, ordering_key) DO UPDATE SET position = s.position + 1
                RETURNING position
            )
            INSERT INTO bifrost_producer.delivery
                (tenant, command_id, delivery_id, ordering_key, destination, origin, payload, occurrence, policy_revision,
                 partition_sequence, eligible_at)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, (SELECT position FROM numbered), coalesce($11, clock_timestamp())
            FROM locked
            """, this.Connection, this.transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Uuid(this.commandId)
            .Uuid(deliveryId)
            .Text(message.OrderingKey)
            .Text(message.Destination)
            .Text(message.Origin)
            .Text(message.Payload)
            .Text(message.Occurrence)
            .BigInt(message.PolicyRevision)
            .Bool(message.StrictOrder)
            .TimestampTz(message.NotBefore?.ToUniversalTime());
        await command.ExecuteNonQueryAsync(cancellationToken);
        return deliveryId;
    }

    internal async Task<bool> StageAsync(Func<ProducerSession, Task> write, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO bifrost_producer.command (tenant, command_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
            """, this.Connection, this.transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Uuid(this.commandId);
        if (await command.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            return false;
        }

        using var callback = new ActiveCallback(this);
        await write(this);
        this.RequireActive();
        return true;
    }

    [ResourcePrimitive]
    private readonly struct ActiveCallback : IDisposable
    {
        private readonly ProducerSession session;

        internal ActiveCallback(ProducerSession session)
        {
            this.session = session;
            session.active = true;
        }

        public void Dispose() => this.session.active = false;
    }

    /// <summary>EF owns the adapter for the external transaction for the lifetime of the context.</summary>
    private static async ValueTask VerifyEnlistmentAsync(DbContext context, IDbContextTransaction? adapter)
    {
        if (adapter is null)
        {
            throw new InvalidOperationException("The context did not enlist the producer transaction.");
        }

        if (ReferenceEquals(context.Database.CurrentTransaction, adapter))
        {
            return;
        }

        await adapter.DisposeAsync();
        throw new InvalidOperationException("The context replaced the producer transaction during enlistment.");
    }

    internal bool HasCommits => this.commits.Count > 0;

    internal async Task ConfirmAsync()
    {
        this.ConfirmEvents();
        await this.ConfirmCommitsAsync();
    }

    internal async Task ConfirmCommitsAsync()
    {
        foreach (var commit in this.commits)
        {
            await commit.AfterCommitAsync();
        }
    }

    internal void ConfirmEvents()
    {
        foreach (var action in this.confirmations)
        {
            action();
        }
    }

    private void RequireActive()
    {
        if (!this.active || this.conflicted)
        {
            throw new InvalidOperationException("The producer callback ended or encountered a conflict.");
        }
    }
}
