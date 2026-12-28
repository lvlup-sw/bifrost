// =============================================================================
// <copyright file="PostgresTransientRetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;
using Bifrost.Schema.Transport;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;
using Bifrost.Transport;

namespace Bifrost.Postgres;
#endif

/// <summary>Closed outcome of a fenced PostgreSQL transaction commit attempt (BFI009, BFI020).</summary>
[ClosedOutcome]
internal enum PgCommitOutcome
{
    /// <summary>The <c>COMMIT</c> acknowledgment arrived cleanly from PostgreSQL.</summary>
    Committed,

    /// <summary>PostgreSQL explicitly rejected and rolled back the transaction (e.g. <c>40001</c> or <c>40P01</c>).</summary>
    RolledBack,

    /// <summary><c>COMMIT</c> was sent, and transport/session loss left the server-side commit outcome uncertain.</summary>
    Uncertain,
}

/// <summary>
/// Zero-allocation RAII wrapper over <see cref="NpgsqlTransaction"/> that intentionally omits a direct
/// <c>CommitAsync</c> method so commits must pass through <see cref="FencedCommit"/>, recording commit-attempt
/// uncertainty across value copies via a pooled state box (BFI011, BFI020, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal readonly struct ScopedPgTransaction : IAsyncDisposable
{
    private readonly TransactionStateBox? box;
    private readonly long generation;

    internal ScopedPgTransaction(NpgsqlTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        this.box = TransactionStateBox.Rent(transaction, out this.generation);
    }

    /// <summary>Gets the underlying <see cref="NpgsqlTransaction"/> for enlistment until commit or rollback starts.</summary>
    public NpgsqlTransaction Transaction => this.Owner.ReadTransaction(this.generation);

    /// <summary>Gets a value indicating whether <c>COMMIT</c> was attempted on this transaction.</summary>
    public bool CommitAttempted => this.Stage is Phase.Sending or Phase.Committed or Phase.Rejected or Phase.Uncertain;

    /// <summary>Gets a value indicating whether a <c>COMMIT</c> attempt has an ambiguous server-side state.</summary>
    public bool IsCommitUncertain => this.Stage is Phase.Sending or Phase.Uncertain;

    internal bool RetrySafe => this.Stage is Phase.Open or Phase.RollingBack or Phase.NoCommit or Phase.Rejected;

    private Phase? Stage => this.box?.ReadPhase(this.generation);

    private TransactionStateBox Owner => this.box ?? throw new ObjectDisposedException(nameof(ScopedPgTransaction));

    /// <summary>Rolls back the transaction before a commit attempt.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the rollback operation.</returns>
    public async ValueTask RollbackAsync(CancellationToken cancellationToken = default)
    {
        using var rollback = new Completion(this, commit: false);
        await rollback.Transaction.RollbackAsync(cancellationToken);
    }

    /// <summary>Disposes the underlying transaction after any outstanding commit or rollback.</summary>
    /// <returns>A task representing asynchronous disposal.</returns>
    public ValueTask DisposeAsync() => this.box?.DisposeAndReturnAsync(this.generation) ?? default;

    private enum Phase
    {
        Open,
        Sending,
        Committed,
        Rejected,
        Uncertain,
        RollingBack,
        NoCommit,
    }

    /// <summary>
    /// A single copy wins the right to finish a transaction. Disposing a pending commit records
    /// uncertainty unless the server supplied a definitive result.
    /// </summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Completion : IDisposable
    {
        private readonly ScopedPgTransaction owner;

        internal Completion(ScopedPgTransaction owner, bool commit)
        {
            this.owner = owner;
            owner.Owner.Begin(owner.generation, commit);
        }

        internal NpgsqlTransaction Transaction => this.owner.Owner.ReadTransaction(this.owner.generation, finishing: true);

        internal void Confirm() => this.owner.Owner.Finish(this.owner.generation, Phase.Committed);

        internal void Reject() => this.owner.Owner.Finish(this.owner.generation, Phase.Rejected);

        public void Dispose() => this.owner.box?.Finish(this.owner.generation, Phase.Uncertain);
    }

    /// <summary>
    /// The generation check and the operation it protects share the same lock. A stale copy can
    /// neither authorize work on the next rental nor retire it after an asynchronous handoff.
    /// </summary>
    private sealed class TransactionStateBox
    {
        [ThreadStatic]
        private static TransactionStateBox? cached;

        private readonly Lock gate = new();
        private NpgsqlTransaction? transaction;
        private long generation;
        private Phase phase;
        private bool disposing;
        private TaskCompletionSource? waitForCompletion;

        public static TransactionStateBox Rent(NpgsqlTransaction transaction, out long generation)
        {
            var instance = cached ?? new TransactionStateBox();
            cached = null;
            lock (instance.gate)
            {
                generation = ++instance.generation;
                instance.transaction = transaction;
                instance.phase = Phase.Open;
                instance.disposing = false;
            }

            return instance;
        }

        public Phase? ReadPhase(long generation)
        {
            lock (this.gate)
            {
                return this.generation == generation ? this.phase : null;
            }
        }

        public NpgsqlTransaction ReadTransaction(long generation, bool finishing = false)
        {
            lock (this.gate)
            {
                bool available = finishing
                    ? this.phase is Phase.Sending or Phase.RollingBack
                    : !this.disposing && this.phase == Phase.Open;
                return available && this.generation == generation && this.transaction is { } active
                    ? active
                    : throw new ObjectDisposedException(nameof(ScopedPgTransaction));
            }
        }

        public void Begin(long generation, bool commit)
        {
            lock (this.gate)
            {
                ObjectDisposedException.ThrowIf(this.generation != generation || this.disposing, typeof(ScopedPgTransaction));
                if (this.phase != Phase.Open)
                {
                    throw new InvalidOperationException("Cannot finish a transaction more than once.");
                }

                this.phase = commit ? Phase.Sending : Phase.RollingBack;
            }
        }

        public void Finish(long generation, Phase outcome)
        {
            TaskCompletionSource? release;
            lock (this.gate)
            {
                if (this.generation != generation || this.phase is not (Phase.Sending or Phase.RollingBack))
                {
                    return;
                }

                this.phase = this.phase == Phase.RollingBack ? Phase.NoCommit : outcome;
                release = this.waitForCompletion;
                this.waitForCompletion = null;
            }

            release?.TrySetResult();
        }

        public async ValueTask DisposeAndReturnAsync(long generation)
        {
            NpgsqlTransaction tx;
            Task ready;
            lock (this.gate)
            {
                if (this.generation != generation || this.disposing || this.transaction is null)
                {
                    return;
                }

                this.disposing = true;
                tx = this.transaction;
                ready = this.phase is Phase.Sending or Phase.RollingBack
                    ? (this.waitForCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously)).Task
                    : Task.CompletedTask;
            }

            await ready;
            await tx.DisposeAsync();
            this.transaction = null;
            if (generation < long.MaxValue)
            {
                cached ??= this;
            }
        }
    }
}

/// <summary>
/// Canonical PostgreSQL commit boundary that records commit-attempt state on <see cref="ScopedPgTransaction"/>
/// *before* sending <c>COMMIT</c>, preventing <see cref="PostgresTransientRetry"/> from blindly re-executing
/// non-idempotent mutations after an ambiguous transport drop during commit (BFI020).
/// </summary>
[ResourcePrimitive]
internal static class FencedCommit
{
    /// <summary>Performs the synchronous commit required by a single-phase transaction participant.</summary>
    internal static void CommitOnce(NpgsqlTransaction transaction) => transaction.Commit();

    /// <summary>
    /// Sends one commit on a caller-owned transaction. Any failure propagates to the caller unchanged.
    /// Repeatable attempts use <see cref="CommitAsync(ScopedPgTransaction, CancellationToken)"/> instead.
    /// </summary>
    internal static Task CommitOnceAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default) =>
        transaction.CommitAsync(cancellationToken);

    /// <summary>
    /// Commits <paramref name="transaction"/>, marking definite server rollbacks (<c>40001</c>/<c>40P01</c>) as
    /// retry-safe while marking transport/unknown commit drops as commit-uncertain before rethrowing.
    /// </summary>
    /// <param name="transaction">The scoped transaction to commit.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when <c>COMMIT</c> is acknowledged.</returns>
    public static async ValueTask CommitAsync(
        ScopedPgTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        using var commit = new ScopedPgTransaction.Completion(transaction, commit: true);
        try
        {
            await commit.Transaction.CommitAsync(cancellationToken);
            commit.Confirm();
        }
        catch (PostgresException pgEx) when (PostgresTransientRetry.IsDefiniteServerRollbackSqlState(pgEx.SqlState))
        {
            commit.Reject();
            throw;
        }
    }

    /// <summary>
    /// Attempts to commit <paramref name="transaction"/> and returns a closed <see cref="PgCommitOutcome"/>
    /// alongside any caught fault without throwing on transient rollback or commit uncertainty.
    /// </summary>
    /// <param name="transaction">The scoped transaction to commit.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The closed <see cref="PgCommitOutcome"/> and any caught exception.</returns>
    public static async ValueTask<(PgCommitOutcome Outcome, Exception? Fault)> TryCommitAsync(
        ScopedPgTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        using var commit = new ScopedPgTransaction.Completion(transaction, commit: true);
        try
        {
            await commit.Transaction.CommitAsync(cancellationToken);
            commit.Confirm();
            return (PgCommitOutcome.Committed, null);
        }
        catch (PostgresException pgEx) when (PostgresTransientRetry.IsDefiniteServerRollbackSqlState(pgEx.SqlState))
        {
            commit.Reject();
            return (PgCommitOutcome.RolledBack, pgEx);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return (PgCommitOutcome.Uncertain, ex);
        }
    }
}

/// <summary>
/// Zero-delegate, <see cref="TimeProvider"/>-driven PostgreSQL transient fault (<c>40001</c>, <c>40P01</c>,
/// <c>53300</c>, <c>55P03</c>, pre-commit transient <see cref="NpgsqlException"/>) retry policy (BFI020, BFI026).
/// Refuses to retry when <see cref="ScopedPgTransaction.IsCommitUncertain"/> is <see langword="true"/>.
/// </summary>
[RetryPolicy]
[ResourcePrimitive]
internal struct PostgresTransientRetry
{
    private static readonly TimeSpan DefaultInitialBackoff = TimeSpan.FromMilliseconds(15);
    private static readonly TimeSpan DefaultMaxBackoff = TimeSpan.FromMilliseconds(250);

    private readonly int maxAttempts;
    private readonly TimeSpan initialBackoff;
    private readonly TimeSpan maxBackoff;
    private readonly TimeProvider timeProvider;
    private readonly Random? random;
    private int attempt;

    private PostgresTransientRetry(
        int maxAttempts,
        TimeSpan initialBackoff,
        TimeSpan maxBackoff,
        TimeProvider timeProvider,
        Random? random)
    {
        this.maxAttempts = maxAttempts;
        this.initialBackoff = initialBackoff;
        this.maxBackoff = maxBackoff;
        this.timeProvider = timeProvider;
        this.random = random;
        this.attempt = 1;
    }

    /// <summary>Gets the 1-based index of the current attempt.</summary>
    public readonly int Attempt => this.attempt;

    /// <summary>Gets the configured maximum number of attempts.</summary>
    public readonly int MaxAttempts => this.maxAttempts;

    /// <summary>Starts a zero-delegate transient PostgreSQL retry driver.</summary>
    /// <param name="maxAttempts">Maximum total attempts (<c>&gt;= 1</c>).</param>
    /// <param name="timeProvider">Optional clock provider (defaults to <see cref="TimeProvider.System"/>).</param>
    /// <param name="initialBackoff">Optional initial retry backoff window.</param>
    /// <param name="maxBackoff">Optional maximum retry backoff window.</param>
    /// <param name="random">Optional source of retry jitter. Defaults to the shared generator.</param>
    /// <returns>A stack-allocated <see cref="PostgresTransientRetry"/> policy.</returns>
    public static PostgresTransientRetry Start(
        int maxAttempts = 4,
        TimeProvider? timeProvider = null,
        TimeSpan? initialBackoff = null,
        TimeSpan? maxBackoff = null,
        Random? random = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAttempts, 1);
        TimeSpan init = initialBackoff ?? DefaultInitialBackoff;
        TimeSpan max = maxBackoff ?? DefaultMaxBackoff;
        if (init <= TimeSpan.Zero)
        {
            init = TimeSpan.FromMilliseconds(1);
        }

        if (max < init)
        {
            max = init;
        }

        return new PostgresTransientRetry(maxAttempts, init, max, timeProvider ?? TimeProvider.System, random);
    }

    /// <summary>Determines whether <paramref name="sqlState"/> proves PostgreSQL aborted and rolled back the transaction.</summary>
    /// <param name="sqlState">The SQLSTATE string.</param>
    /// <returns><see langword="true"/> for serialization failure (<c>40001</c>) or deadlock (<c>40P01</c>).</returns>
    public static bool IsDefiniteServerRollbackSqlState(string? sqlState) =>
        sqlState is PostgresErrorCodes.SerializationFailure or PostgresErrorCodes.DeadlockDetected;

    /// <summary>Determines whether <paramref name="exception"/> is a retryable transient PostgreSQL error prior to an uncertain commit.</summary>
    /// <param name="exception">The caught exception.</param>
    /// <returns><see langword="true"/> when transient; otherwise <see langword="false"/>.</returns>
    public static bool IsTransientFault(Exception exception)
    {
        if (exception is PostgresException pgEx)
        {
            return pgEx.SqlState is PostgresErrorCodes.SerializationFailure
                or PostgresErrorCodes.DeadlockDetected
                or PostgresErrorCodes.TooManyConnections
                or PostgresErrorCodes.LockNotAvailable
                || pgEx.IsTransient;
        }

        return exception is NpgsqlException { IsTransient: true };
    }

    /// <summary>
    /// Evaluates whether the current attempt should retry <paramref name="exception"/>, rejecting retries when
    /// <paramref name="transaction"/> entered an uncertain commit state or <see cref="MaxAttempts"/> was reached.
    /// </summary>
    /// <param name="exception">The caught exception.</param>
    /// <param name="transaction">The optional scoped transaction used in the attempt.</param>
    /// <returns><see langword="true"/> when the caller should call <see cref="DelayNextAsync(CancellationToken)"/> and retry.</returns>
    public readonly bool ShouldRetry(Exception exception, ScopedPgTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (this.attempt >= this.maxAttempts)
        {
            return false;
        }

        if (transaction is { RetrySafe: false })
        {
            return false;
        }

        return IsTransientFault(exception);
    }

    /// <summary>
    /// A single statement can include an implicit commit. After dispatch, a connection fault
    /// cannot distinguish an aborted write from a lost acknowledgement. Only PostgreSQL's
    /// explicit rollback response makes that statement safe to send again.
    /// </summary>
    public readonly bool ShouldRetry(Exception exception, bool autocommit) =>
        this.ShouldRetry(exception) && (!autocommit ||
            exception is PostgresException error && IsDefiniteServerRollbackSqlState(error.SqlState));

    /// <summary>Advances the attempt counter and awaits jittered exponential backoff on the configured <see cref="TimeProvider"/>.</summary>
    /// <param name="cancellationToken">The caller cancellation token.</param>
    /// <returns>A task that completes after the retry backoff window.</returns>
    public ValueTask DelayNextAsync(CancellationToken cancellationToken = default) =>
        this.DelayNextAsync(RetryTiming.Delay(this.attempt, this.initialBackoff, this.maxBackoff, this.random), cancellationToken);

    /// <summary>Uses a caller's existing jitter distribution with the same attempt counter and clock.</summary>
    internal ValueTask DelayNextAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        this.attempt++;
        return new ValueTask(Task.Delay(delay, this.timeProvider, cancellationToken));
    }

    /// <summary>
    /// Executes a transactional body on <paramref name="dataSource"/> with automatic transient retry and
    /// fenced commit-uncertainty protection (for cold or administrative paths).
    /// </summary>
    public static async ValueTask<TResult> RunTransactionalAsync<TState, TResult>(
        NpgsqlDataSource dataSource,
        TState state,
        Func<WorkflowConnectionScope, ScopedPgTransaction, TState, CancellationToken, ValueTask<TResult>> body,
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted,
        int maxAttempts = 4,
        TimeProvider? timeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(body);
        var retry = Start(maxAttempts, timeProvider);
        while (true)
        {
            ScopedPgTransaction? activeTx = null;
            try
            {
                await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
                await using var tx = await scope.BeginRepeatableAttemptAsync(isolationLevel, cancellationToken);
                activeTx = tx;
                TResult result = await body(scope, tx, state, cancellationToken);
                await FencedCommit.CommitAsync(tx, cancellationToken);
                return result;
            }
            catch (Exception ex) when (retry.ShouldRetry(ex, activeTx))
            {
                await retry.DelayNextAsync(cancellationToken);
            }
        }
    }
}
