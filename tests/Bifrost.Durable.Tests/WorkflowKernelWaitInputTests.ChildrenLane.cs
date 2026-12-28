// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.ChildrenLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Tests.Shared;
using Npgsql;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The composition lane: the forks of several parents share one commit, and no fork changes the result of another one.
/// Each case holds the row of the pool while the forks start, so the first fork is in flight and the others wait in the
/// lane. They then go out as one flush.
/// </summary>
public sealed partial class WorkflowKernelWaitInputTests
{
    private const string PoolRow = "SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'p1' FOR UPDATE";

    /// <summary>The state of each parent of a lane case, and its number of arms.</summary>
    private const string LaneState = """
        SELECT string_agg(wr.scope || '=' || wr.status || '/' || wr.revision || '/' || (
            SELECT count(*) FROM bifrost_server.workflow_run AS arm WHERE arm.scope LIKE wr.scope || '-arm-%'), ',' ORDER BY wr.scope COLLATE "C")
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.scope NOT LIKE '%-arm-%'
        """;

    /// <summary>
    /// Eight forks of one pool take two exchanges and two commits: the first fork goes out alone at once, and the seven that
    /// waited for it share the second commit. Without the lane there are eight of each.
    /// </summary>
    [Test]
    public async Task ForksThatWaitForThePoolRowShareOneCommit()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 8);
        long before = bench.Exchanges.Exchanges;

        ChildrenStartResult[] results = await Task.WhenAll(await StartInLaneAsync(bench, bench.Kernel, starts));

        await Assert.That(results.All(static result => result.Code == WaitInputCode.Applied && StartedOf(result).Started == 2)).IsTrue();
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(2);
        await Assert.That(await bench.TextAsync(
            "SELECT count(*) || '/' || count(DISTINCT xmin::text) FROM bifrost_server.workflow_run WHERE scope LIKE 'lane-%-arm-%'"))
            .IsEqualTo("16/2");
        await Assert.That(await bench.TextAsync(
            "SELECT count(*) || '/' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1') FROM bifrost_server.workflow_slot"))
            .IsEqualTo("0/0");
    }

    /// <summary>
    /// The items of a shared flush keep their own results: a stale lease, a child that exists, and a fork that breaks a
    /// unique key. The fault rolls the flush back, each item goes again alone, and the other forks start.
    /// </summary>
    [Test]
    public async Task AFaultyForkInASharedFlushFailsOnlyItself()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 7);
        starts[2] = starts[2] with { Claim = new StepLeaseClaim(starts[2].Claim!.Value.Work, LeaseId.From(U(77))) };
        starts[3] = starts[3] with { Children = [.. starts[3].Children, ChildRunStart.Arm(starts[0].Parent, U(78), 2, InvocationId.From(U(79)), "dep", "digest", "{}")] };
        starts[5] = starts[5] with { Composition = starts[0].Composition };

        Task<ChildrenStartResult>[] pending = await StartInLaneAsync(bench, bench.Kernel, starts);

        var fault = await Assert.ThrowsAsync<PostgresException>(async () => await pending[5]);
        await Assert.That(fault!.SqlState).IsEqualTo(PostgresErrorCodes.UniqueViolation);
        await Assert.That(string.Join(',', (await Task.WhenAll(pending.Where((_, index) => index != 5))).Select(static result => result.Code)))
            .IsEqualTo("Applied,Applied,Stale,Conflict,Applied,Applied");
        await Assert.That(await bench.TextAsync(LaneState)).IsEqualTo(
            "lane-0=Waiting/2/2,lane-1=Waiting/2/2,lane-2=Running/1/0,lane-3=Running/1/0,lane-4=Waiting/2/2,lane-5=Running/1/0,lane-6=Waiting/2/2");
    }

    /// <summary>A lease that ends while its fork waits in the lane is <c>Stale</c> and writes nothing; the other forks of the flush start.</summary>
    [Test]
    public async Task ALeaseThatEndsInTheLaneIsStaleAndTheOthersStart()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);

        ChildrenStartResult[] results = await Task.WhenAll(await StartInLaneAsync(
            bench,
            bench.Kernel,
            starts,
            () => bench.ExecuteAsync("UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE scope = 'lane-2'")));

        await Assert.That(string.Join(',', results.Select(static result => result.Code))).IsEqualTo("Applied,Applied,Stale,Applied");
        await Assert.That(await bench.TextAsync(LaneState))
            .IsEqualTo("lane-0=Waiting/2/2,lane-1=Waiting/2/2,lane-2=Running/1/0,lane-3=Waiting/2/2");
    }

    /// <summary>A caller that leaves while its fork waits in the lane gets its cancellation, and the lane sends nothing for it.</summary>
    [Test]
    public async Task ACallerThatLeavesTheLaneSendsNothing()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);
        using var leave = new CancellationTokenSource();

        Task<ChildrenStartResult>[] pending = await StartInLaneAsync(
            bench,
            bench.Kernel,
            starts,
            async () => await leave.CancelAsync(),
            index => index == 2 ? leave.Token : CancellationToken.None);

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await pending[2]);
        await Task.WhenAll(pending[0], pending[1], pending[3]);
        await Task.WhenAll(bench.Kernel.Detached);
        await Assert.That(await bench.TextAsync(LaneState))
            .IsEqualTo("lane-0=Waiting/2/2,lane-1=Waiting/2/2,lane-2=Running/1/0,lane-3=Waiting/2/2");
    }

    /// <summary>
    /// A connection that ends in the middle of a shared flush gives its error to each fork of the flush. The lane does not
    /// send them again by itself, because the commit of a lost call is not known. The lane then serves the next forks.
    /// </summary>
    [Test]
    public async Task AConnectionThatEndsInAFlushGivesItsErrorToEachForkOfTheFlush()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);
        Task<ChildrenStartResult>[] pending;
        await using (Holder slot = await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_slot WHERE scope = 'lane-2' FOR UPDATE"))
        {
            pending = await StartInLaneAsync(bench, bench.Kernel, starts);
            await WaitForBlockerAsync(bench, slot.ProcessId);
            await bench.ExecuteAsync(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'kernel' AND datname = current_database() AND state = 'active'");
            await VerifyAConnectionThatEndsInAFlushGivesItsAsync(pending);
        }

        await Assert.That((await pending[0]).Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(await bench.TextAsync(LaneState))
            .IsEqualTo("lane-0=Waiting/2/2,lane-1=Running/1/0,lane-2=Running/1/0,lane-3=Running/1/0");

        ChildrenStartResult[] again = await Task.WhenAll(starts.Skip(1).Select(start => bench.Kernel.StartChildrenAsync(start, CancellationToken.None).AsTask()));

        await Assert.That(again.All(static result => result.Code == WaitInputCode.Applied)).IsTrue();

        static async ValueTask VerifyAConnectionThatEndsInAFlushGivesItsAsync(Task<ChildrenStartResult>[] pending)
        {
            for (int index = 1; index < 4; index++)
            {
                await Assert.ThrowsAsync<NpgsqlException>(async () => await pending[index]);
            }
        }
    }

    /// <summary>
    /// A host that stops lets the flush in flight end and gives its result. The forks that still wait in the lane are
    /// cancelled, and nothing of them is sent for the host that replaces this one.
    /// </summary>
    [Test]
    public async Task AHostThatStopsEndsItsFlushAndSendsNoOtherFork()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 3);
        using var life = new CancellationTokenSource();
        var kernel = new ProbeKernel(bench.Exchanges.DataSource) { Life = life.Token };

        Task<ChildrenStartResult>[] pending = await StartInLaneAsync(bench, kernel, starts, async () => await life.CancelAsync());

        await Assert.That((await pending[0]).Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await pending[1]);
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await pending[2]);
        await Task.WhenAll(kernel.Detached);
        await Assert.That(await bench.TextAsync(LaneState)).IsEqualTo("lane-0=Waiting/2/2,lane-1=Running/1/0,lane-2=Running/1/0");
    }

    /// <summary>A run that another session holds does not delay the other forks of its flush. Its fork waits alone and starts after the release.</summary>
    [Test]
    public async Task AHeldRunDelaysOnlyItsOwnFork()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);
        Task<ChildrenStartResult>[] pending;
        await using (Holder run = await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'lane-2' FOR NO KEY UPDATE"))
        {
            pending = await StartInLaneAsync(bench, bench.Kernel, starts);
            await Task.WhenAll(pending[0], pending[1], pending[3]).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
            await WaitForBlockerAsync(bench, run.ProcessId);
            await Assert.That(pending[2].IsCompleted).IsFalse();
        }

        await Assert.That((await pending[2]).Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(await bench.TextAsync(LaneState))
            .IsEqualTo("lane-0=Waiting/2/2,lane-1=Waiting/2/2,lane-2=Waiting/2/2,lane-3=Waiting/2/2");
    }

    /// <summary>
    /// The lock order of a shared flush is runs, slots, pools. While the flush waits for a slot it does not hold the row of
    /// the pool, so a session that has the slot can take the pool, as the recovery of leases does.
    /// </summary>
    /// <remarks>
    /// Broken control: with no lock statement before its calls the flush holds the pool from its first call while a later
    /// call waits for the slot. The pool is then not free, and a session that waits for it closes a circle.
    /// </remarks>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AFlushThatWaitsForASlotDoesNotHoldThePool(bool locksFirst)
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);
        var kernel = new ProbeKernel(bench.Exchanges.DataSource) { LocksFirst = locksFirst };
        Task<ChildrenStartResult>[] pending;
        bool poolIsFree = true;
        await using (Holder slot = await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_slot WHERE scope = 'lane-3' FOR UPDATE"))
        {
            pending = await StartInLaneAsync(bench, kernel, starts);
            await WaitForBlockerAsync(bench, slot.ProcessId);
            await using var pool = new NpgsqlCommand(PoolRow + " NOWAIT", slot.Transaction.Connection, slot.Transaction);
            try
            {
                await pool.ExecuteNonQueryAsync();
            }
            catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                poolIsFree = false;
            }
        }

        await Assert.That(poolIsFree).IsEqualTo(locksFirst);
        await Assert.That((await Task.WhenAll(pending)).All(static result => result.Code == WaitInputCode.Applied)).IsTrue();
    }

    /// <summary>
    /// Two hosts start forks of one pool while other sessions take slots and then the pool, in the order of the recovery of
    /// leases. PostgreSQL finds no deadlock, and each fork starts one time.
    /// </summary>
    [Test]
    public async Task TwoHostsAndTheRecoveryOfSlotsDoNotDeadlock()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 60);
        using var done = new CancellationTokenSource();
        ChildrenStartResult[] results;
        await using (NpgsqlDataSource first = bench.NewSource("host-1"))
        await using (NpgsqlDataSource second = bench.NewSource("host-2"))
        await using (NpgsqlDataSource recovery = bench.NewSource("recovery"))
        {
            ProbeKernel[] hosts = [new(first), new(second)];
            Task[] sweeps = [.. Enumerable.Range(1, 3).Select(seed => SweepAsync(recovery, seed, done.Token))];
            results = await Task.WhenAll(starts.Select((start, index) => hosts[index % 2].StartChildrenAsync(start, CancellationToken.None).AsTask()))
                .WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            await done.CancelAsync();
            await Task.WhenAll(sweeps);
        }

        await Assert.That(results.All(static result => result.Code == WaitInputCode.Applied)).IsTrue();
        await Assert.That(await bench.TextAsync("SELECT count(*)::text FROM bifrost_server.workflow_run WHERE scope LIKE 'lane-%-arm-%'")).IsEqualTo("120");
        await Assert.That(await bench.TextAsync("SELECT deadlocks::text FROM pg_stat_database WHERE datname = current_database()")).IsEqualTo("0");

        static async Task SweepAsync(NpgsqlDataSource source, int seed, CancellationToken done)
        {
            var random = new Random(seed);
            while (!done.IsCancellationRequested)
            {
                await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
                var connection = connectionScope.Connection;
                await using var transaction = await connection.BeginTransactionAsync();
                await using var slots = new NpgsqlCommand(
                    "SELECT 1 FROM bifrost_server.workflow_slot WHERE scope = 'lane-' || $1 FOR UPDATE", connection, transaction);
                PgParamBuilder.For(slots.Parameters).Text(random.Next(60).ToString(System.Globalization.CultureInfo.InvariantCulture));
                await slots.ExecuteNonQueryAsync();
                await using var pool = new NpgsqlCommand(PoolRow, connection, transaction);
                await pool.ExecuteNonQueryAsync();
                await FencedCommit.CommitOnceAsync(transaction);
            }
        }
    }

    /// <summary>
    /// A shared flush carries the epoch of each bucket that it writes. A fork of a bucket that another cell owns is refused
    /// alone, and after the bucket moved each fork of a flush is refused and writes nothing.
    /// </summary>
    [Test]
    public async Task ASharedFlushKeepsTheBucketFence()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 7);
        RunIds foreign = await bench.StartAsync("other:run");
        string owned = bench.Kernel.BucketIdFor("t", "lane-0");
        string other = bench.Kernel.BucketIdFor("t", "other:run");
        var cache = new BucketEpochDirectoryCache();
        await using (NpgsqlDataSource source = bench.NewSource("setup"))
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync())
        {
            await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), transaction, CancellationToken.None);
            await WorkflowKernel.InitializeBucketAsync(transaction, owned, "cell-a");
            await WorkflowKernel.InitializeBucketAsync(transaction, other, "cell-b");
            await FencedCommit.CommitOnceAsync(transaction);
            await cache.RefreshAsync(source, CancellationToken.None);
        }

        var kernel = new ProbeKernel(bench.Exchanges.DataSource) { BucketDirectoryCache = cache, LocalCellId = "cell-a" };

        ChildrenStartResult[] shared = await Task.WhenAll(await StartInLaneAsync(bench, kernel, starts[..3]));
        Task<ChildrenStartResult>[] mixed = await StartInLaneAsync(
            bench, kernel, [starts[3], ForkStart(foreign, VisitId.From(U(foreign.N + 70)), ArmsOf(foreign, "other:run", 2)), starts[4]]);
        await Assert.ThrowsAsync<BucketEpochFenceException>(async () => await mixed[1]);
        await Task.WhenAll(mixed[0], mixed[2]);

        Task<ChildrenStartResult>[] moved;
        await using (Holder pool = await bench.HoldAsync(PoolRow))
        {
            await bench.ExecuteAsync("UPDATE bifrost_recovery_control.local_bucket_gate SET epoch = epoch + 1");
            moved = [.. starts[5..].Select(start => kernel.StartChildrenAsync(start, CancellationToken.None).AsTask())];
        }

        await Assert.ThrowsAsync<BucketEpochFenceException>(async () => await moved[0]);
        await Assert.ThrowsAsync<BucketEpochFenceException>(async () => await moved[1]);
        await Assert.That(shared.All(static result => result.Code == WaitInputCode.Applied)).IsTrue();
        await Assert.That(await bench.TextAsync(
            "SELECT count(*) || '/' || count(DISTINCT xmin::text) FROM bifrost_server.workflow_run WHERE scope ~ '^lane-[0-2]-arm-'")).IsEqualTo("6/2");
        await Assert.That(await bench.TextAsync(LaneState)).IsEqualTo(
            "lane-0=Waiting/2/2,lane-1=Waiting/2/2,lane-2=Waiting/2/2,lane-3=Waiting/2/2,lane-4=Waiting/2/2,lane-5=Running/1/0,lane-6=Running/1/0,other:run=Running/1/0");
    }

    /// <summary>
    /// Each call of a shared flush carries the managed epoch of its host. The commit of the first fork moves the epoch, so the
    /// flush of the other three is refused as a whole. A fork that is then refused alone writes nothing, and a fork that
    /// starts after the gate followed the epoch has its own commit.
    /// </summary>
    /// <remarks>Without the epoch in the calls, the three forks commit together under the epoch that moved.</remarks>
    [Test]
    public async Task ASharedFlushCarriesTheManagedEpoch()
    {
        await using var bench = await Bench.CreateAsync();
        List<ChildrenStart> starts = await ForksAsync(bench, 4);
        string installation = "lane-managed-" + Guid.NewGuid().ToString("N")[..12];
        var gate = new ManagedRecoveryRuntimeGate(
            bench.Exchanges.DataSource, WorkflowCoordinatorTests.ManagedOptions(installation, new WorkflowCoordinatorTests.GatedHighWater()));
        var session = new RecoveryRuntimeSession(gate, await gate.StartAsync(CancellationToken.None));
        var fence = KernelRecoveryFence.Create(session);
        KernelRecoveryFence.Enroll(bench.Exchanges.DataSource, fence);
        await bench.ExecuteAsync($"""
            CREATE FUNCTION public.move_epoch() RETURNS trigger LANGUAGE plpgsql AS $move$
            BEGIN
                UPDATE bifrost_allocation.managed_epoch SET epoch = epoch + 1 WHERE installation = '{installation}';
                RETURN NULL;
            END $move$;
            CREATE TRIGGER move_epoch AFTER UPDATE ON bifrost_server.workflow_run FOR EACH ROW
                WHEN (NEW.scope = 'lane-0' AND NEW.status = 'Waiting' AND OLD.status = 'Running') EXECUTE FUNCTION public.move_epoch();
            """);

        Task<ChildrenStartResult>[] pending = await StartInLaneAsync(bench, bench.Kernel, starts);

        await Assert.That((await pending[0]).Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(async () => await Task.WhenAll(pending)).Throws<RecoveryGateException>();
        string expected = "lane-0=Waiting/2/2," + string.Join(
            ',', Enumerable.Range(1, 3).Select(index => $"lane-{index}=" + (pending[index].IsFaulted ? "Running/1/0" : "Waiting/2/2")));
        await Assert.That(await bench.TextAsync(LaneState)).IsEqualTo(expected);
        await Assert.That(await bench.TextAsync(
            "SELECT (count(DISTINCT xmin::text) * 2 = count(*))::text FROM bifrost_server.workflow_run WHERE scope LIKE 'lane-%-arm-%'")).IsEqualTo("true");
        KernelRecoveryFence.Withdraw(bench.Exchanges.DataSource, fence);
    }

    /// <summary>
    /// Holds the row of the pool, starts each composition, and waits until the first one waits for that row. The others are
    /// then in the lane. <paramref name="inLane"/> runs before the pool is free again.
    /// </summary>
    private static async Task<Task<ChildrenStartResult>[]> StartInLaneAsync(
        Bench bench, ProbeKernel kernel, IReadOnlyList<ChildrenStart> starts, Func<Task>? inLane = null, Func<int, CancellationToken>? tokenOf = null)
    {
        await using Holder pool = await bench.HoldAsync(PoolRow);
        Task<ChildrenStartResult>[] pending =
            [.. starts.Select((start, index) => kernel.StartChildrenAsync(start, tokenOf?.Invoke(index) ?? CancellationToken.None).AsTask())];
        await WaitForBlockerAsync(bench, pool.ProcessId);
        if (inLane is not null)
        {
            await inLane();
        }

        return pending;
    }

    private static async Task WaitForBlockerAsync(Bench bench, int blocker)
    {
        using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        while (await bench.TextAsync(
            "SELECT count(*)::text FROM pg_stat_activity WHERE application_name = 'kernel' AND datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
            blocker) == "0")
        {
            await Task.Delay(10, deadline.Token);
        }
    }

    private static async Task<List<ChildrenStart>> ForksAsync(Bench bench, int count)
    {
        var starts = new List<ChildrenStart>(count);
        for (int index = 0; index < count; index++)
        {
            RunIds run = await bench.StartAsync($"lane-{index}");
            starts.Add(ForkStart(run, VisitId.From(U(run.N + 70)), ArmsOf(run, $"lane-{index}", 2)));
        }

        return starts;
    }
}
