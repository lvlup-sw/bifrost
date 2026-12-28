using System.Diagnostics;
using System.Transactions;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>The durable admission result. Only overload means the command was never attempted.</summary>
public enum ProducerAdmissionResult
{
    /// <summary>The transaction committed.</summary>
    Committed,
    /// <summary>A receipt was already present.</summary>
    Duplicate,
    /// <summary>No connection was requested. Retry with the same identity.</summary>
    Overloaded,
}

/// <summary>Bounds concurrent writers and waiting callers across tenants using a single PostgreSQL pool.</summary>
/// <remarks>Share one instance across all producers using the data source. Dispose after producers drain.</remarks>
public sealed class ProducerAdmission : IDisposable
{
    private static readonly Lazy<ActivitySource> ProducerTrace = new(static () => new ActivitySource("Bifrost.Durable.Producer"));
    private readonly SemaphoreSlim writers;
    private readonly int capacity;
    private int outstanding;

    /// <summary>Reserves pool slots for renewal and recovery. At most queueLimit additional writers may wait.</summary>
    public ProducerAdmission(NpgsqlDataSource source, int reservedConnections, int queueLimit)
    {
        ArgumentNullException.ThrowIfNull(source);
        var settings = new NpgsqlConnectionStringBuilder(source.ConnectionString);
        if (!settings.Pooling || settings.Multiplexing)
            throw new ArgumentException("Admission needs a pooled data source with exclusive connections.", nameof(source));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(reservedConnections);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(reservedConnections, settings.MaxPoolSize);
        ArgumentOutOfRangeException.ThrowIfNegative(queueLimit);
        var slots = settings.MaxPoolSize - reservedConnections;
        this.capacity = checked(slots + queueLimit);
        this.writers = new(slots, slots);
        this.Source = source;
    }

    internal static ActivitySource Trace => ProducerTrace.Value;

    internal NpgsqlDataSource Source { get; }

    /// <summary>Checks the known peak replica count, including any rollout overlap, against the database budget.</summary>
    public void ValidateDeployment(int peakReplicas, int otherConnections, int databaseLimit)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(peakReplicas);
        ArgumentOutOfRangeException.ThrowIfNegative(otherConnections);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(databaseLimit);
        var pool = new NpgsqlConnectionStringBuilder(this.Source.ConnectionString).MaxPoolSize;
        if (((long)peakReplicas * pool) + otherConnections > databaseLimit)
            throw new InvalidOperationException("The configured PostgreSQL pools exceed the deployment connection budget.");
    }

    /// <inheritdoc/>
    public void Dispose() => this.writers.Dispose();

    private async Task<bool> EnterAsync(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (Interlocked.Increment(ref this.outstanding) > this.capacity)
        {
            Interlocked.Decrement(ref this.outstanding);
            return false;
        }

        try
        {
            await this.writers.WaitAsync(token);
            return true;
        }
        catch
        {
            Interlocked.Decrement(ref this.outstanding);
            throw;
        }
    }

    internal async ValueTask<Permit> AcquireAsync(CancellationToken token)
    {
        using var acquisition = Trace.StartActivity("producer.acquire");
        try
        {
            if (await this.EnterAsync(token))
            {
                return new Permit(this);
            }

            acquisition?.SetTag("outcome", "overloaded");
            return default;
        }
        catch (OperationCanceledException)
        {
            acquisition?.SetStatus(ActivityStatusCode.Error, "cancelled");
            throw;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Permit(ProducerAdmission? owner) : IDisposable
    {
        internal bool Granted => owner is not null;

        public void Dispose() => owner?.Exit();
    }

    private void Exit()
    {
        this.writers.Release();
        Interlocked.Decrement(ref this.outstanding);
    }
}

public sealed partial class ProducerStore
{
    /// <summary>Runs one explicit command within a shared writer budget. Rejects overload before opening a connection.</summary>
    /// <remarks>On loss of commit confirmation reconcile with the command ID. No callback is retried automatically.</remarks>
    public async Task<ProducerAdmissionResult> ExecuteBoundedAsync(ProducerAdmission admission, string authenticatedTenant,
        Guid commandId, Func<ProducerSession, Task> write, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(admission);
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfEqual(commandId, Guid.Empty);
        if (authenticatedTenant != this.tenant) throw new UnauthorizedAccessException();
        if (!ReferenceEquals(this.source, admission.Source))
            throw new ArgumentException("The writer budget belongs to another data source.", nameof(admission));
        if (InsideScopedWrite.Value || Transaction.Current is not null)
            throw new InvalidOperationException("Bounded producers require an independent transaction.");

        ProducerSession session;
        bool inserted;
        using (var permit = await admission.AcquireAsync(cancellationToken))
        {
            if (!permit.Granted)
            {
                return ProducerAdmissionResult.Overloaded;
            }

            (session, inserted) = await this.WriteBoundedAsync(commandId, write, cancellationToken);
        }

        await session.ConfirmAsync();
        return inserted ? ProducerAdmissionResult.Committed : ProducerAdmissionResult.Duplicate;
    }

    private async Task<(ProducerSession Session, bool Inserted)> WriteBoundedAsync(
        Guid commandId,
        Func<ProducerSession, Task> write,
        CancellationToken cancellationToken)
    {
        using var opening = ProducerAdmission.Trace.StartActivity("producer.connect");
        await using var scope = await ObserveOpenAsync(WorkflowConnectionScope.OpenAsync(this.source, cancellationToken), opening);
        opening?.Stop();
        var connection = scope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        var session = new ProducerSession(this.tenant, commandId, this.owner, connection, transaction);
        bool inserted;
        using (var execution = ProducerAdmission.Trace.StartActivity("producer.execute"))
        {
            execution?.SetTag("db.postgresql.backend_pid", connection.ProcessID);
            using var current = new ScopedWrite();
            try
            {
                inserted = await session.StageAsync(write, cancellationToken);
            }
            catch (Exception error)
            {
                RecordFailure(execution, error);
                throw;
            }
        }

        using var commit = ProducerAdmission.Trace.StartActivity("producer.commit");
        try
        {
            await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
            return (session, inserted);
        }
        catch (Exception error)
        {
            RecordFailure(commit, error);
            throw;
        }
    }

    private static async ValueTask<WorkflowConnectionScope> ObserveOpenAsync(
        ValueTask<WorkflowConnectionScope> pending, Activity? opening)
    {
        try
        {
            return await pending;
        }
        catch (Exception error)
        {
            RecordFailure(opening, error);
            throw;
        }
    }

    private static void RecordFailure(Activity? activity, Exception error)
    {
        if (activity is null) return;
        var cause = error.GetBaseException();
        if (cause is PostgresException postgres) activity.SetTag("db.response.status_code", postgres.SqlState);
        activity.SetStatus(ActivityStatusCode.Error, cause switch
        {
            OperationCanceledException => "cancelled",
            TimeoutException => "timeout",
            _ => "failed",
        });
    }
}
