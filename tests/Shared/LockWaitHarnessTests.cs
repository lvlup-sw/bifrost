namespace Bifrost.Tests.Shared;

/// <summary>
/// Self-tests of <see cref="LockWaitHarness"/> against a small scratch table. The same file is linked into each
/// test project that has lock-wait cases, so each project runs them. They fail, and never skip, when the
/// database is missing.
/// </summary>
public sealed class LockWaitHarnessTests
{
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(1.5);

    [Test]
    public async Task TheBlockIsSeenAndReleasedAfterDatabaseTimePassesTheExpiry()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));

        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, lock first",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            Write = table.WriteLockingFirstAsync,
        });

        await Assert.That(result.BlockedProcessIds.Count).IsGreaterThan(0);
        await Assert.That(result.BlockedProcessIds).DoesNotContain(result.HolderProcessId);
        await Assert.That(result.BlockObservedAt).IsLessThan(table.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(table.LeaseExpiry);
        await Assert.That(result.RequireOutcome()).IsEqualTo("Stale");
        await Assert.That(await table.WritesAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task TheIntendedWriteIsSeenBehindAnEarlierWaiterOnTheSameRow()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));
        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, earlier waiter",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            BlockedStatement = table.LockRowSql,
            Write = table.WriteBehindAnotherWaiterAsync,
        });

        await Assert.That(result.BlockedStatements.Count).IsEqualTo(1);
        await Assert.That(result.BlockedStatements[0]).IsEqualTo(table.LockRowSql);
        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.RequireOutcome()).IsEqualTo("Stale");
        await Assert.That(await table.WritesAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task AWriteThatDecidesBeforeItLocksIsCaughtWritingAfterTheExpiry()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));

        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, decide before the lock",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            Write = table.WriteDecidingBeforeTheLockAsync,
        });

        await Assert.That(result.BlockedProcessIds.Count).IsGreaterThan(0);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(table.LeaseExpiry);
        await Assert.That(result.RequireOutcome()).IsEqualTo("Written");
        await Assert.That(await table.WritesAsync()).IsEqualTo(1);
    }

    [Test]
    public async Task AWriteThatNeverBlocksIsReportedAsAFailure()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));

        await Assert.That(async () => await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, never blocks",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            Write = table.WriteWithoutLockingAsync,
        })).Throws<LockWaitNotObservedException>();
    }

    [Test]
    public async Task ACaseThatReachesItsDeadlineBeforeTheBlockFails()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(TimeSpan.FromSeconds(60)));

        await Assert.That(async () => await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, deadline",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            Write = table.WriteSleepingAsync,
            PhaseDeadline = TimeSpan.FromSeconds(1),
        })).Throws<LockWaitNotObservedException>();
    }

    [Test]
    public async Task OnlyTheIntendedStatementCountsAsBlocked()
    {
        await using LockWaitScratchTable matching = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));
        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, intended statement",
            ConnectionString = matching.ConnectionString,
            HolderSql = matching.LockRowSql,
            LeaseExpirySql = matching.LeaseExpirySql,
            BlockedStatement = "lease WHERE id = 1 FOR UPDATE",
            Write = matching.WriteLockingFirstAsync,
        });

        await Assert.That(result.BlockedStatements.Count).IsEqualTo(1);
        await Assert.That(result.BlockedStatements[0]).Contains("lease WHERE id = 1 FOR UPDATE");
        await Assert.That(result.LeaseExpiry).IsEqualTo(matching.LeaseExpiry);
        await Assert.That(result.RequireOutcome()).IsEqualTo("Stale");

        await using LockWaitScratchTable other = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        await Assert.That(async () => await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, another statement",
            ConnectionString = other.ConnectionString,
            HolderSql = other.LockRowSql,
            LeaseExpiry = other.LeaseExpiry,
            BlockedStatement = "a statement that the write does not run",
            Write = other.WriteLockingFirstAsync,
            PhaseDeadline = TimeSpan.FromSeconds(1),
        })).Throws<LockWaitNotObservedException>();
    }

    [Test]
    public async Task AFollowerGetsTheRowAfterTheWriteAndTheHolderCanChangeTheRowBeforeItReleases()
    {
        await using LockWaitScratchTable table = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));
        await using LockWaitFollower follower = new(table.LockRowAndReadWritesSql);

        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, follower and takeover",
            ConnectionString = table.ConnectionString,
            HolderSql = table.LockRowSql,
            LeaseExpiry = table.LeaseExpiry,
            BlockedStatement = "SELECT 1 FROM",
            Follower = follower,
            HolderSqlBeforeRelease = table.RenewSql,
            Write = table.WriteLockingFirstAsync,
        });

        await Assert.That(result.RequireOutcome()).IsEqualTo("Written").Because("the holder made the lease live again before it committed");
        IReadOnlyList<IReadOnlyList<object?>> rows = await follower.Rows.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        await Assert.That(rows.Count).IsEqualTo(1);
        await Assert.That(rows[0][0]).IsEqualTo(1).Because("the follower got the row after the transaction of the write ended");
    }

    [Test]
    public async Task AWriteThatStartsAfterTheExpiryIsSeenBlockedOnlyWhenItLocksFirst()
    {
        await using LockWaitScratchTable locking = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));
        LockWaitResult<string> result = await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, expired at entry, lock first",
            ConnectionString = locking.ConnectionString,
            HolderSql = locking.LockRowSql,
            LeaseExpiry = locking.LeaseExpiry,
            StartAfterExpiry = true,
            Write = locking.WriteLockingFirstAsync,
        });

        await Assert.That(result.BlockObservedAt).IsGreaterThan(locking.LeaseExpiry);
        await Assert.That(result.RequireOutcome()).IsEqualTo("Stale");
        await Assert.That(await locking.WritesAsync()).IsEqualTo(0);

        await using LockWaitScratchTable deciding = await LockWaitScratchTable.CreateAsync(
            LockWaitHarness.RequireConnectionString(), TestTiming.Deadline(Lease));
        await Assert.That(async () => await LockWaitHarness.RunAsync(new LockWaitCase<string>
        {
            Name = "scratch table, expired at entry, decide before the lock",
            ConnectionString = deciding.ConnectionString,
            HolderSql = deciding.LockRowSql,
            LeaseExpiry = deciding.LeaseExpiry,
            StartAfterExpiry = true,
            Write = deciding.WriteDecidingBeforeTheLockAsync,
        })).Throws<LockWaitNotObservedException>();
    }
}
