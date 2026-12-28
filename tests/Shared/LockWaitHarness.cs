using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>Says how the holder session ends its transaction when the lease has expired.</summary>
internal enum LockWaitRelease
{
    /// <summary>The holder commits, so the changes it made while it held the lock become visible.</summary>
    Commit,

    /// <summary>The holder rolls back, so the rows stay as they were.</summary>
    Rollback,
}

/// <summary>The harness could not prove its claim, so the case fails. It never means a pass or a skip.</summary>
internal class LockWaitHarnessException(string message) : Exception(message)
{
}

/// <summary>
/// The write was never seen blocked by the holder: it ended first, or the deadline passed first.
/// A case that does not block proves nothing about a lease that expires during a lock wait.
/// </summary>
internal sealed class LockWaitNotObservedException(string message) : LockWaitHarnessException(message)
{
}

/// <summary>One lock-wait case: who holds the lock, when the lease ends, and the write to run.</summary>
/// <typeparam name="TOutcome">The result of the write under test.</typeparam>
internal sealed record LockWaitCase<TOutcome>
{
    /// <summary>Gets a name for the case. It goes into failure messages and into the ledger.</summary>
    public required string Name { get; init; }

    /// <summary>Gets the connection string of the holder session and of the observer session.</summary>
    public required string ConnectionString { get; init; }

    /// <summary>
    /// Gets the SQL that the holder runs in its open transaction. It must take the row lock that the write
    /// waits for, and it may also change rows, for example to replace the owner of the lease.
    /// </summary>
    public required string HolderSql { get; init; }

    /// <summary>
    /// Gets the instant at which the lease ends, in database time. The write starts before it.
    /// Set this or <see cref="LeaseExpirySql"/>, not both.
    /// </summary>
    public DateTimeOffset? LeaseExpiry { get; init; }

    /// <summary>
    /// Gets SQL that returns the lease expiry as one <c>timestamptz</c>. The holder runs it in its transaction
    /// after <see cref="HolderSql"/>. Use it when the product renews the lease: the row lock of the holder stops
    /// each renewal, so the value that the holder reads cannot change before the release.
    /// </summary>
    public string? LeaseExpirySql { get; init; }

    /// <summary>
    /// Gets a part of the SQL text of the write under test. When it is set, only a session whose current
    /// statement contains it counts as blocked, so the case proves that the intended statement waits.
    /// PostgreSQL keeps the first 1024 bytes of a statement, so the part must come from there.
    /// </summary>
    public string? BlockedStatement { get; init; }

    /// <summary>
    /// Gets an optional session that waits for the same row lock behind the write. Use it when the product
    /// continues to work after the write, to read the rows before the next owner changes them. A committed
    /// takeover creates a new tuple with its own lock queue. The replacement lease keeps other owners out
    /// while the follower waits for the blocked transactions to end before locking that tuple.
    /// </summary>
    public LockWaitFollower? Follower { get; init; }

    /// <summary>
    /// Gets SQL that the holder runs in its transaction after the lease expired and immediately before it ends
    /// the transaction. Use it with <see cref="LockWaitRelease.Commit"/> to model a takeover: the holder is the
    /// new owner, and it changes the row while the write still waits.
    /// </summary>
    public string? HolderSqlBeforeRelease { get; init; }

    /// <summary>
    /// Gets a value indicating whether the write starts only after database time passed the lease expiry. This
    /// is the case of a lease that is expired at entry. The row lock of the holder stops each renewal, so the
    /// expiry cannot move. Only a write that locks the row before it checks the lease blocks in this case, and
    /// the case fails for a write that does not block. The case must make sure that no other session can queue
    /// for the row before the write, for example with a pool that has no free place.
    /// </summary>
    public bool StartAfterExpiry { get; init; }

    /// <summary>
    /// Gets the write under test. It starts at a public entry point of the product and runs on its own
    /// connection. The harness starts it once and cancels the token only when the case fails.
    /// </summary>
    public required Func<CancellationToken, Task<TOutcome>> Write { get; init; }

    /// <summary>Gets how the holder ends its transaction. The default is <see cref="LockWaitRelease.Commit"/>.</summary>
    public LockWaitRelease Release { get; init; } = LockWaitRelease.Commit;

    /// <summary>Gets the longest time that one phase may take on the reference host. Other hosts scale it.</summary>
    public TimeSpan PhaseDeadline { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>What a finished lock-wait case saw. The case reads the stored rows itself after this.</summary>
/// <typeparam name="TOutcome">The result of the write under test.</typeparam>
internal sealed record LockWaitResult<TOutcome>
{
    /// <summary>Gets the result of the write, or the default value when the write threw.</summary>
    public TOutcome? Outcome { get; init; }

    /// <summary>Gets the exception that the write threw, or <see langword="null"/> when it returned.</summary>
    public Exception? Fault { get; init; }

    /// <summary>Gets the process id of the holder session.</summary>
    public required int HolderProcessId { get; init; }

    /// <summary>Gets the process ids that <c>pg_blocking_pids</c> showed as blocked by the holder.</summary>
    public required IReadOnlyList<int> BlockedProcessIds { get; init; }

    /// <summary>Gets the SQL text of each blocked session, in the order of <see cref="BlockedProcessIds"/>.</summary>
    public required IReadOnlyList<string> BlockedStatements { get; init; }

    /// <summary>Gets the instant at which the lease ended, in database time.</summary>
    public required DateTimeOffset LeaseExpiry { get; init; }

    /// <summary>Gets the database time at which the block was seen. It is before the lease expiry.</summary>
    public required DateTimeOffset BlockObservedAt { get; init; }

    /// <summary>Gets the database time at which the expiry was seen to be past. The holder releases after it.</summary>
    public required DateTimeOffset ExpiryPassedAt { get; init; }

    /// <summary>Returns the outcome of the write, or throws the exception that the write threw.</summary>
    /// <returns>The outcome.</returns>
    public TOutcome RequireOutcome() =>
        Fault is null ? Outcome! : throw new LockWaitHarnessException(
            $"The write under test threw {Fault.GetType().Name}: {Fault.Message}");
}

/// <summary>
/// One forced interleaving of two writes. A holder session takes a row lock. The first write starts and is seen
/// blocked by the holder. Before the holder releases the lock, the second write must either block on its named
/// statement or complete from its snapshot, as specified by the case.
/// </summary>
internal sealed record LockInterleavingCase
{
    /// <summary>Gets a name for the case. It goes into failure messages and into the ledger.</summary>
    public required string Name { get; init; }

    /// <summary>Gets the connection string of the holder session and of the observer session.</summary>
    public required string ConnectionString { get; init; }

    /// <summary>Gets the SQL that the holder runs in its open transaction. It must take the row lock that the first write waits for.</summary>
    public required string HolderSql { get; init; }

    /// <summary>Gets the first write. It starts at an entry point of the product and runs on its own connection.</summary>
    public required Func<CancellationToken, Task<string>> First { get; init; }

    /// <summary>Gets a part of the SQL text of the first write that must be seen blocked by the holder.</summary>
    public required string FirstStatement { get; init; }

    /// <summary>Gets the second write. It starts only after the first write was seen blocked.</summary>
    public required Func<CancellationToken, Task<string>> Second { get; init; }

    /// <summary>Gets the SQL to observe blocked, or null when the second operation must finish before the holder releases.</summary>
    public required string? SecondStatement { get; init; }

    /// <summary>Gets how the holder ends its transaction. The default is <see cref="LockWaitRelease.Rollback"/>.</summary>
    public LockWaitRelease Release { get; init; } = LockWaitRelease.Rollback;

    /// <summary>Gets the longest time that one phase may take on the reference host. Other hosts scale it.</summary>
    public TimeSpan PhaseDeadline { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>What a forced interleaving saw: the result or the fault of each write, and who blocked the second write.</summary>
internal sealed record LockInterleavingResult
{
    /// <summary>Gets the result of the first write, or <see langword="null"/> when it threw.</summary>
    public string? First { get; init; }

    /// <summary>Gets the exception that the first write threw, or <see langword="null"/>.</summary>
    public Exception? FirstFault { get; init; }

    /// <summary>Gets the result of the second write, or <see langword="null"/> when it threw.</summary>
    public string? Second { get; init; }

    /// <summary>Gets the exception that the second write threw, or <see langword="null"/>.</summary>
    public Exception? SecondFault { get; init; }

    /// <summary>Gets the process id of the holder session.</summary>
    public required int HolderProcessId { get; init; }

    /// <summary>Gets the process id of the blocked session of the first write.</summary>
    public required int FirstProcessId { get; init; }

    /// <summary>Gets the sessions that <c>pg_blocking_pids</c> showed as blockers of the second write.</summary>
    public required IReadOnlyList<int> SecondBlockedBy { get; init; }

    /// <summary>Gets a value indicating whether PostgreSQL ended one of the writes with a deadlock (SQLSTATE 40P01).</summary>
    public bool Deadlocked => LockWaitHarness.IsDeadlock(this.FirstFault) || LockWaitHarness.IsDeadlock(this.SecondFault);

    /// <summary>Describes what the case saw, for a failure message.</summary>
    /// <returns>The description.</returns>
    public override string ToString() =>
        $"holder {this.HolderProcessId}, first {this.FirstProcessId}: {this.First ?? this.FirstFault?.GetType().Name + " " + this.FirstFault?.Message}; " +
        $"second blocked by [{string.Join(",", this.SecondBlockedBy)}]: {this.Second ?? this.SecondFault?.GetType().Name + " " + this.SecondFault?.Message}";
}

/// <summary>
/// Proves that a write does not act on a lease that expired while the write waited for a row lock.
/// </summary>
/// <remarks>
/// One session (the holder) takes a row lock. The write under test starts while the lease is still live and
/// blocks on that lock. The harness sees the block through <c>pg_blocking_pids</c>, waits until database time
/// (<c>clock_timestamp()</c>) is past the lease expiry, and only then releases the holder. Each wait ends on an
/// observed event. The deadline only stops a hang: a case that reaches it fails, and it never skips or passes.
/// </remarks>
[Bifrost.Conventions.LockWaitTimingControl]
internal static class LockWaitHarness
{
    /// <summary>The environment variable that names a file where each finished case adds one line.</summary>
    public const string LedgerVariable = "BIFROST_LOCK_WAIT_LEDGER";

    /// <summary>The environment variable that holds the connection string of the test database.</summary>
    public const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";

    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(10);
    private static readonly TimeSpan CleanupDeadline = TimeSpan.FromSeconds(30);
    private static readonly Lock LedgerLock = new();

    /// <summary>Returns the connection string of the test database, or fails the case when it is not set.</summary>
    /// <returns>The connection string.</returns>
    public static string RequireConnectionString()
    {
        string? connection = Environment.GetEnvironmentVariable(DatabaseVariable);
        return string.IsNullOrWhiteSpace(connection)
            ? throw new LockWaitHarnessException(
                $"A lock-wait case needs a PostgreSQL database. Set {DatabaseVariable}, for example with scripts/ci/test-services.sh.")
            : connection;
    }

    /// <summary>Reads <c>clock_timestamp()</c> from the database. A case uses it to choose a lease expiry.</summary>
    /// <param name="connectionString">The connection string of the database.</param>
    /// <param name="cancellationToken">The token that cancels the read.</param>
    /// <returns>The database time.</returns>
    public static async Task<DateTimeOffset> DatabaseTimeAsync(string connectionString, CancellationToken cancellationToken = default)
    {
        await using NpgsqlConnection connection = await OpenAsync(connectionString, cancellationToken);
        return await DatabaseTimeAsync(connection, cancellationToken);
    }

    /// <summary>Runs one lock-wait case.</summary>
    /// <typeparam name="TOutcome">The result of the write under test.</typeparam>
    /// <param name="lockWaitCase">The case.</param>
    /// <param name="cancellationToken">The token that cancels the whole case.</param>
    /// <returns>What the case saw. It is returned only after the block was seen and the expiry had passed.</returns>
    /// <exception cref="LockWaitNotObservedException">The write was never seen blocked by the holder.</exception>
    /// <exception cref="LockWaitHarnessException">The case could not prove its claim for another reason.</exception>
    public static async Task<LockWaitResult<TOutcome>> RunAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lockWaitCase);
        if (lockWaitCase.LeaseExpiry.HasValue == lockWaitCase.LeaseExpirySql is not null)
        {
            throw new LockWaitHarnessException(
                $"{lockWaitCase.Name}: set LeaseExpiry or LeaseExpirySql, and not both.");
        }

        TimeSpan deadline = TestTiming.Deadline(lockWaitCase.PhaseDeadline);
        using CancellationTokenSource writeCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        await using NpgsqlConnection observer = await OpenAsync(lockWaitCase.ConnectionString, cancellationToken);
        await using NpgsqlConnection holder = await OpenAsync(lockWaitCase.ConnectionString, cancellationToken);
        await using NpgsqlTransaction holderTransaction = await holder.BeginTransactionAsync(cancellationToken);
        Task<TOutcome>? write = null;
        bool holderEnded = false;
        try
        {
            await ExecuteAsync(holder, holderTransaction, lockWaitCase.HolderSql, cancellationToken);
            int holderProcessId = await ScalarAsync<int>(holder, holderTransaction, "SELECT pg_backend_pid()", cancellationToken);
            DateTimeOffset leaseExpiry = lockWaitCase.LeaseExpiry
                ?? await ReadLeaseExpiryAsync(lockWaitCase, holder, holderTransaction, cancellationToken);

            DateTimeOffset startedAt = await DatabaseTimeAsync(observer, cancellationToken);
            if (lockWaitCase.StartAfterExpiry)
            {
                await WaitForExpiryAsync(lockWaitCase, leaseExpiry, observer, holderProcessId, null, deadline, cancellationToken);
            }
            else if (startedAt >= leaseExpiry)
            {
                throw new LockWaitHarnessException(
                    $"{lockWaitCase.Name}: the lease had already expired when the write was to start. Database time {Format(startedAt)}, expiry {Format(leaseExpiry)}. Use a longer lease.");
            }

            write = Task.Run(() => lockWaitCase.Write(writeCancellation.Token), CancellationToken.None);
            (IReadOnlyList<int> blocked, IReadOnlyList<string> statements, DateTimeOffset blockObservedAt) = await ObserveBlockAsync(
                lockWaitCase, leaseExpiry, observer, holderProcessId, write, deadline, cancellationToken);
            if (lockWaitCase is { Follower: { } takeoverFollower, HolderSqlBeforeRelease: not null, Release: LockWaitRelease.Commit })
            {
                await takeoverFollower.StartAsync(lockWaitCase.ConnectionString, cancellationToken, blocked);
            }
            else if (lockWaitCase.Follower is { } follower)
            {
                await QueueFollowerAsync(lockWaitCase, follower, leaseExpiry, observer, deadline, cancellationToken);
            }

            DateTimeOffset expiryPassedAt = await WaitForExpiryAsync(
                lockWaitCase, leaseExpiry, observer, holderProcessId, write, deadline, cancellationToken);
            if (lockWaitCase.HolderSqlBeforeRelease is { } beforeRelease)
            {
                await ExecuteAsync(holder, holderTransaction, beforeRelease, cancellationToken);
            }

            holderEnded = true;
            if (lockWaitCase.Release == LockWaitRelease.Commit)
            {
                await FencedCommit.CommitOnceAsync(holderTransaction, cancellationToken);
            }
            else
            {
                await holderTransaction.RollbackAsync(cancellationToken);
            }

            LockWaitResult<TOutcome> result = await CollectAsync(
                lockWaitCase, write, holderProcessId, blocked, statements, leaseExpiry, blockObservedAt, expiryPassedAt, deadline, cancellationToken);
            Record(lockWaitCase.Name);
            return result;
        }
        catch
        {
            await AbandonAsync(holderTransaction, holderEnded, write, writeCancellation, lockWaitCase.Follower);
            throw;
        }
    }

    /// <summary>Returns true when <paramref name="fault"/> or one of its inner exceptions is a deadlock (SQLSTATE 40P01).</summary>
    /// <param name="fault">The exception, or <see langword="null"/>.</param>
    /// <returns>True for a deadlock.</returns>
    public static bool IsDeadlock(Exception? fault)
    {
        for (Exception? current = fault; current is not null; current = current.InnerException)
        {
            if (current is PostgresException { SqlState: PostgresErrorCodes.DeadlockDetected })
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Runs one forced interleaving. Each named statement must be seen blocked through <c>pg_blocking_pids</c>.
    /// A snapshot answer must arrive while the holder is still blocking the first write.
    /// </summary>
    /// <param name="interleaving">The case.</param>
    /// <param name="cancellationToken">The token that cancels the whole case.</param>
    /// <returns>What the case saw, after both writes ended.</returns>
    /// <exception cref="LockWaitNotObservedException">A write was never seen blocked.</exception>
    public static async Task<LockInterleavingResult> InterleaveAsync(
        LockInterleavingCase interleaving,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(interleaving);
        TimeSpan deadline = TestTiming.Deadline(interleaving.PhaseDeadline);
        using CancellationTokenSource writeCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        await using NpgsqlConnection observer = await OpenAsync(interleaving.ConnectionString, cancellationToken);
        await using NpgsqlConnection holder = await OpenAsync(interleaving.ConnectionString, cancellationToken);
        await using NpgsqlTransaction holderTransaction = await holder.BeginTransactionAsync(cancellationToken);
        Task<string>? first = null;
        Task<string>? second = null;
        bool holderEnded = false;
        try
        {
            await ExecuteAsync(holder, holderTransaction, interleaving.HolderSql, cancellationToken);
            int holderProcessId = await ScalarAsync<int>(holder, holderTransaction, "SELECT pg_backend_pid()", cancellationToken);
            first = Task.Run(() => interleaving.First(writeCancellation.Token), CancellationToken.None);
            int firstProcessId = await ObserveInterleavedBlockAsync(
                interleaving.Name, "first", observer, holderProcessId, interleaving.FirstStatement, exclude: 0, first, deadline, cancellationToken);
            second = Task.Run(() => interleaving.Second(writeCancellation.Token), CancellationToken.None);
            IReadOnlyList<int> secondBlockedBy = await ObserveSecondWriteAsync(
                interleaving, observer, firstProcessId, second, deadline, cancellationToken);

            holderEnded = true;
            if (interleaving.Release == LockWaitRelease.Commit)
            {
                await FencedCommit.CommitOnceAsync(holderTransaction, cancellationToken);
            }
            else
            {
                await holderTransaction.RollbackAsync(cancellationToken);
            }

            (string? firstOutcome, Exception? firstFault) = await SettleAsync(interleaving.Name, first, deadline, cancellationToken);
            (string? secondOutcome, Exception? secondFault) = await SettleAsync(interleaving.Name, second, deadline, cancellationToken);
            Record(interleaving.Name);
            return new LockInterleavingResult
            {
                First = firstOutcome,
                FirstFault = firstFault,
                Second = secondOutcome,
                SecondFault = secondFault,
                HolderProcessId = holderProcessId,
                FirstProcessId = firstProcessId,
                SecondBlockedBy = secondBlockedBy,
            };
        }
        catch
        {
            await AbandonAsync(holderTransaction, holderEnded, first, writeCancellation, follower: null);
            if (second is not null)
            {
                await HandleWaitAsync(second);
            }

            throw;
        }

        static async ValueTask HandleWaitAsync(Task<string> second)
        {
            try
            {
                await second.WaitAsync(CleanupDeadline, CancellationToken.None);
            }
            catch (Exception)
            {
            }
        }
    }

    private static async Task<int> ObserveInterleavedBlockAsync(
        string name,
        string which,
        NpgsqlConnection observer,
        int holderProcessId,
        string statement,
        int exclude,
        Task<string> write,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource phase = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phase.CancelAfter(deadline);
        try
        {
            return await HandleBlockedByAsync(name, which, observer, holderProcessId, statement, exclude, write, phase);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new LockWaitNotObservedException(
                $"{name}: no session that runs \"{statement}\" was blocked by session {holderProcessId} within {deadline}. {Describe(write)}");
        }

        static async ValueTask<int> HandleBlockedByAsync(
            string name,
            string which,
            NpgsqlConnection observer,
            int holderProcessId,
            string statement,
            int exclude,
            Task<string> write,
            CancellationTokenSource phase)
        {
            while (true)
            {
                (IReadOnlyList<int> blocked, _) = await BlockedByAsync(observer, holderProcessId, statement, phase.Token);
                foreach (int pid in blocked)
                {
                    if (pid != exclude)
                    {
                        return pid;
                    }
                }

                if (write.IsCompleted)
                {
                    throw new LockWaitNotObservedException(
                        $"{name}: the {which} write ended and no session that runs \"{statement}\" was blocked by session {holderProcessId}. {Describe(write)}");
                }

                await Task.Delay(PollInterval, phase.Token);
            }
        }
    }

    private static async Task<IReadOnlyList<int>> ObserveSecondWriteAsync(
        LockInterleavingCase interleaving,
        NpgsqlConnection observer,
        int firstProcessId,
        Task<string> write,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        if (interleaving.SecondStatement is null)
        {
            await write.WaitAsync(deadline, cancellationToken);
            return [];
        }

        using CancellationTokenSource phase = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phase.CancelAfter(deadline);
        try
        {
            return await ProcessIntAsync(interleaving, observer, firstProcessId, write, phase);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new LockWaitNotObservedException(
                $"{interleaving.Name}: no session that runs \"{interleaving.SecondStatement}\" was seen blocked within {deadline}. {Describe(write)}");
        }

        static async ValueTask<IReadOnlyList<int>> ProcessIntAsync(
            LockInterleavingCase interleaving,
            NpgsqlConnection observer,
            int firstProcessId,
            Task<string> write,
            CancellationTokenSource phase)
        {
            while (true)
            {
                await using (NpgsqlCommand command = new(
                    "SELECT pg_blocking_pids(pid) FROM pg_stat_activity " +
                    "WHERE pid <> pg_backend_pid() AND pid <> @first AND datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0 " +
                    "AND position(@statement::text in query) > 0 ORDER BY pid LIMIT 1",
                    observer))
                {
                    PgParamBuilder.For(command.Parameters)
                        .Int("first", firstProcessId)
                        .Text("statement", interleaving.SecondStatement);
                    if (await command.ExecuteScalarAsync(phase.Token) is int[] blockers)
                    {
                        return blockers;
                    }
                }

                if (write.IsCompleted)
                {
                    throw new LockWaitNotObservedException(
                        $"{interleaving.Name}: the second write ended and no session that runs \"{interleaving.SecondStatement}\" was seen blocked. {Describe(write)}");
                }

                await Task.Delay(PollInterval, phase.Token);
            }
        }
    }

    private static async Task<(string? Outcome, Exception? Fault)> SettleAsync(
        string name,
        Task<string> write,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        try
        {
            return (await write.WaitAsync(deadline, cancellationToken), null);
        }
        catch (TimeoutException)
        {
            throw new LockWaitHarnessException($"{name}: a write did not end within {deadline} after the holder released.");
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return (null, exception);
        }
    }

    private static async Task<DateTimeOffset> ReadLeaseExpiryAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        NpgsqlConnection holder,
        NpgsqlTransaction holderTransaction,
        CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = new(lockWaitCase.LeaseExpirySql, holder, holderTransaction);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || PgRowReader.Over(reader).IsNull(0))
        {
            throw new LockWaitHarnessException(
                $"{lockWaitCase.Name}: the holder found no lease expiry. The row has no live lease, so the case proves nothing.");
        }

        return reader.GetFieldValue<DateTimeOffset>(0);
    }

    private static async Task QueueFollowerAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        LockWaitFollower follower,
        DateTimeOffset leaseExpiry,
        NpgsqlConnection observer,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource phase = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phase.CancelAfter(deadline);
        try
        {
            int followerProcessId = await follower.StartAsync(lockWaitCase.ConnectionString, phase.Token);
            while (true)
            {
                await using NpgsqlCommand command = new("SELECT cardinality(pg_blocking_pids(@follower)) > 0", observer);
                PgParamBuilder.For(command.Parameters).Int("follower", followerProcessId);
                if (await command.ExecuteScalarAsync(phase.Token) is true)
                {
                    break;
                }

                if (follower.Rows.IsCompleted)
                {
                    throw new LockWaitHarnessException(
                        $"{lockWaitCase.Name}: the follower session ended before the holder released, so it did not wait behind the write.");
                }

                await Task.Delay(PollInterval, phase.Token);
            }

            DateTimeOffset queuedAt = await DatabaseTimeAsync(observer, phase.Token);
            if (queuedAt >= leaseExpiry && !lockWaitCase.StartAfterExpiry)
            {
                throw new LockWaitHarnessException(
                    $"{lockWaitCase.Name}: the follower session was queued after the lease had expired, so another owner may be ahead of it. Database time {Format(queuedAt)}, expiry {Format(leaseExpiry)}. Use a longer lease.");
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new LockWaitHarnessException(
                $"{lockWaitCase.Name}: the follower session was not seen waiting within {deadline}.");
        }
    }

    private static async Task<(IReadOnlyList<int> Blocked, IReadOnlyList<string> Statements, DateTimeOffset ObservedAt)> ObserveBlockAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        DateTimeOffset leaseExpiry,
        NpgsqlConnection observer,
        int holderProcessId,
        Task<TOutcome> write,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource phase = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phase.CancelAfter(deadline);
        try
        {
            return await HandleBlockedByAsync(lockWaitCase, leaseExpiry, observer, holderProcessId, write, phase);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new LockWaitNotObservedException(
                $"{lockWaitCase.Name}: no session{Intended(lockWaitCase.BlockedStatement)} was blocked by session {holderProcessId} within {deadline}. The write is still running: {Describe(write)}");
        }

        static async ValueTask<(IReadOnlyList<int> Blocked, IReadOnlyList<string> Statements, DateTimeOffset ObservedAt)> HandleBlockedByAsync(
            LockWaitCase<TOutcome> lockWaitCase,
            DateTimeOffset leaseExpiry,
            NpgsqlConnection observer,
            int holderProcessId,
            Task<TOutcome> write,
            CancellationTokenSource phase)
        {
            while (true)
            {
                (IReadOnlyList<int> blocked, IReadOnlyList<string> statements) = await BlockedByAsync(
                    observer, holderProcessId, lockWaitCase.BlockedStatement, phase.Token);
                if (blocked.Count > 0)
                {
                    DateTimeOffset observedAt = await DatabaseTimeAsync(observer, phase.Token);
                    if (observedAt >= leaseExpiry && !lockWaitCase.StartAfterExpiry)
                    {
                        throw new LockWaitHarnessException(
                            $"{lockWaitCase.Name}: the block was seen after the lease had expired, so the write may have started late. Database time {Format(observedAt)}, expiry {Format(leaseExpiry)}. Use a longer lease.");
                    }

                    return (blocked, statements, observedAt);
                }

                if (write.IsCompleted)
                {
                    throw new LockWaitNotObservedException(
                        $"{lockWaitCase.Name}: the write ended and no session{Intended(lockWaitCase.BlockedStatement)} was blocked by session {holderProcessId}. {Describe(write)}");
                }

                await Task.Delay(PollInterval, phase.Token);
            }
        }
    }

    private static async Task<DateTimeOffset> WaitForExpiryAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        DateTimeOffset leaseExpiry,
        NpgsqlConnection observer,
        int holderProcessId,
        Task<TOutcome>? write,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource phase = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phase.CancelAfter(deadline);
        try
        {
            return await HandleDescribeAsync(lockWaitCase, leaseExpiry, observer, holderProcessId, write, phase);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new LockWaitHarnessException(
                $"{lockWaitCase.Name}: database time did not pass the lease expiry within {deadline}.");
        }

        static async ValueTask<DateTimeOffset> HandleDescribeAsync(
            LockWaitCase<TOutcome> lockWaitCase,
            DateTimeOffset leaseExpiry,
            NpgsqlConnection observer,
            int holderProcessId,
            Task<TOutcome>? write,
            CancellationTokenSource phase)
        {
            while (true)
            {
                if (write is { IsCompleted: true })
                {
                    throw new LockWaitHarnessException(
                        $"{lockWaitCase.Name}: the write ended while the holder still held the lock. {Describe(write)}");
                }

                DateTimeOffset now = await DatabaseTimeAsync(observer, phase.Token);
                if (now > leaseExpiry)
                {
                    if (write is null)
                    {
                        return now;
                    }

                    (IReadOnlyList<int> blocked, _) = await BlockedByAsync(
                        observer, holderProcessId, lockWaitCase.BlockedStatement, phase.Token);
                    return blocked.Count > 0
                        ? now
                        : throw new LockWaitHarnessException(
                            $"{lockWaitCase.Name}: the write was no longer blocked by session {holderProcessId} before the holder released. {Describe(write)}");
                }

                await Task.Delay(PollInterval, phase.Token);
            }
        }
    }

    private static async Task<LockWaitResult<TOutcome>> CollectAsync<TOutcome>(
        LockWaitCase<TOutcome> lockWaitCase,
        Task<TOutcome> write,
        int holderProcessId,
        IReadOnlyList<int> blocked,
        IReadOnlyList<string> statements,
        DateTimeOffset leaseExpiry,
        DateTimeOffset blockObservedAt,
        DateTimeOffset expiryPassedAt,
        TimeSpan deadline,
        CancellationToken cancellationToken)
    {
        TOutcome? outcome = default;
        Exception? fault = null;
        try
        {
            outcome = await write.WaitAsync(deadline, cancellationToken);
        }
        catch (TimeoutException)
        {
            throw new LockWaitHarnessException(
                $"{lockWaitCase.Name}: the write did not end within {deadline} after the holder released.");
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            fault = exception;
        }

        return new LockWaitResult<TOutcome>
        {
            Outcome = outcome,
            Fault = fault,
            HolderProcessId = holderProcessId,
            BlockedProcessIds = blocked,
            BlockedStatements = statements,
            LeaseExpiry = leaseExpiry,
            BlockObservedAt = blockObservedAt,
            ExpiryPassedAt = expiryPassedAt,
        };
    }

    private static async Task AbandonAsync<TOutcome>(
        NpgsqlTransaction holderTransaction,
        bool holderEnded,
        Task<TOutcome>? write,
        CancellationTokenSource writeCancellation,
        LockWaitFollower? follower)
    {
        await writeCancellation.CancelAsync();
        if (follower is not null)
        {
            await follower.DisposeAsync();
        }

        if (!holderEnded)
        {
            try
            {
                await holderTransaction.RollbackAsync(CancellationToken.None);
            }
            catch (NpgsqlException)
            {
            }
            catch (InvalidOperationException)
            {
            }
        }

        if (write is null)
        {
            return;
        }

        try
        {
            await write.WaitAsync(CleanupDeadline, CancellationToken.None);
        }
        catch (Exception)
        {
        }
    }

    private static string Describe<TOutcome>(Task<TOutcome> write)
    {
        if (!write.IsCompleted)
        {
            return "It has not ended.";
        }

        return write.IsFaulted
            ? $"It threw {write.Exception!.GetBaseException().GetType().Name}: {write.Exception.GetBaseException().Message}"
            : write.IsCanceled
                ? "It was cancelled."
                : $"It returned {write.Result}.";
    }

    private static string Format(DateTimeOffset value) => value.ToString("O", CultureInfo.InvariantCulture);

    private static string Intended(string? blockedStatement) =>
        blockedStatement is null ? string.Empty : $" that runs \"{blockedStatement}\"";

    private static void Record(string caseName)
    {
        string? path = Environment.GetEnvironmentVariable(LedgerVariable);
        if (string.IsNullOrWhiteSpace(path))
        {
            return;
        }

        string assembly = typeof(LockWaitHarness).Assembly.GetName().Name ?? "unknown";
        string line = string.Create(CultureInfo.InvariantCulture, $"{assembly}\t{caseName.ReplaceLineEndings(" ").Replace('\t', ' ')}{Environment.NewLine}");
        lock (LedgerLock)
        {
            File.AppendAllText(path, line);
        }
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken cancellationToken)
    {
        NpgsqlConnectionStringBuilder builder = new(connectionString) { Pooling = false };
        NpgsqlConnection connection = new(builder.ConnectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task<DateTimeOffset> DatabaseTimeAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = new("SELECT clock_timestamp()", connection);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return reader.GetFieldValue<DateTimeOffset>(0);
    }

    /// <summary>
    /// A supervisor renewal can queue on the same row before the write. PostgreSQL then reports the renewal as
    /// the write's blocker. Follow the chain back to the holder, retaining the original writer and its SQL.
    /// The union visits each writer and blocker pair once, even if the server is resolving a deadlock.
    /// </summary>
    private static async Task<(IReadOnlyList<int> ProcessIds, IReadOnlyList<string> Statements)> BlockedByAsync(
        NpgsqlConnection connection,
        int holderProcessId,
        string? blockedStatement,
        CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = new(
            """
            WITH RECURSIVE waits(pid, query, blocker) AS (
                SELECT pid, coalesce(query, ''), unnest(pg_blocking_pids(pid))
                FROM pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid() AND wait_event_type = 'Lock'
                  AND (@statement::text IS NULL OR position(@statement::text in query) > 0)
                UNION
                SELECT pid, query, unnest(pg_blocking_pids(blocker))
                FROM waits WHERE blocker > 0 AND blocker <> @holder
            )
            SELECT pid, query FROM waits WHERE blocker = @holder ORDER BY pid
            """,
            connection);
        PgParamBuilder.For(command.Parameters).Int("holder", holderProcessId);
        command.Parameters.Add(new NpgsqlParameter("statement", NpgsqlTypes.NpgsqlDbType.Text) { Value = (object?)blockedStatement ?? DBNull.Value });
        List<int> blocked = [];
        List<string> statements = [];
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            blocked.Add(reader.GetInt32(0));
            statements.Add(reader.GetString(1));
        }

        return (blocked, statements);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = new(sql, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = new(sql, connection, transaction);
        return (T)(await command.ExecuteScalarAsync(cancellationToken))!;
    }
}
