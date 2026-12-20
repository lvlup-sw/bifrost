// =============================================================================
// <copyright file="WorkflowCoordinatorTests.RecoveryKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The embedded kernel on hosts with a recovery session (task 4.2, DR-10). Each case runs the count service on one
/// embedded kernel host whose data source counts its exchanges. The managed gate puts its epoch into each kernel call;
/// the independent gate takes one permit for each kernel batch on its own cluster.
/// </summary>
/// <remarks>
/// The broken control of each case is the same host with a fence that enforces nothing: its kernel calls carry no epoch and
/// take no permit. Each case shows that its check sees that control.
/// </remarks>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// A fenced host commits nothing after its managed epoch moves. A second host joins the installation with its own gate
    /// and its own data source, and sends inputs to the runs of the first. Another host moves the epoch. A signal of the
    /// second host to a waiting run then carries the epoch that moved: <c>require_recovery_epoch_v1</c> refuses the kernel
    /// call with <c>BFR01</c>, the delivery fails, and the run keeps its revision, its node and its lease and stores no
    /// signal. The refusal lets the gate follow the moved epoch, so the same signal then commits and the run ends.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The case <c>unbound</c> is a host with a recovery session and a running kernel whose data source has no enrolled
    /// fence. Its kernel would write with no fence, so it refuses before any write (U-15): the delivery throws, and the
    /// run and the signal table do not change. Before task 4.2 was repaired this host found no fence, sent the call as it
    /// was, and committed after the epoch moved.
    /// </para>
    /// <para>
    /// Broken control (<c>unfenced</c>): a second host with no recovery session and no fence commits the signal after the
    /// epoch moved, and the case sees the commit. The lane calls carry the same epoch arguments (see
    /// <see cref="TheManagedGateCarriesItsEpochInTheKernelCallAndAddsNoExchange"/>), and the SQL cases of task 3.1 prove
    /// that each of those functions refuses a moved epoch.
    /// </para>
    /// </remarks>
    /// <param name="mode"><c>fenced</c>, <c>unbound</c>, or <c>unfenced</c> for the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("fenced")]
    [Arguments("unbound")]
    [Arguments("unfenced")]
    public async Task AFencedHostCommitsNothingAfterTheManagedEpochMoves(string mode)
    {
        string installation = "kernel-managed-" + Guid.NewGuid().ToString("N")[..12];
        await using var bench = await CountBench.StartAsync(
            services: services => AddManagedRecovery(services, installation, new GatedHighWater()), lateServices: EnforceRecoveryEpochAtLaunch);
        await Assert.That(KernelRecoveryFence.Of(bench.Exchanges.DataSource)).IsNotNull()
            .Because("a host with a managed recovery session runs the kernel and enrolls its fence");
        await using var second = NpgsqlDataSource.Create(bench.Exchanges.DataSource.ConnectionString);
        var gate = new ManagedRecoveryRuntimeGate(second, ManagedOptions(installation, new GatedHighWater()));
        var epoch = await gate.StartAsync(bench.Token);
        var session = new RecoveryRuntimeSession(gate, epoch);
        var fence = KernelRecoveryFence.Create(session);
        if (mode == "fenced")
        {
            KernelRecoveryFence.Enroll(second, fence);
        }

        IServiceProvider services = mode == "unbound" ? bench.Services : new WithoutThePoolKernel(bench.Services);
        var coordinator = new DurableCoordinator(
            new WorkflowTransactions(
                second,
                bench.Services.GetRequiredService<DurableRecordStore>(),
                services,
                bench.Services.GetRequiredService<Microsoft.Extensions.Logging.ILogger<WorkflowTransactions>>(),
                recovery: mode == "unfenced" ? null : session),
            bench.Services.GetRequiredService<Bifrost.Durable.Allocation.PostgresAllocator>(),
            bench.Services.GetRequiredService<Bifrost.Execution.Continuation.WorkflowActivationCatalog>(),
            bench.Services.GetRequiredService<DurableDispatchRoutes>());
        var signal = JsonSerializer.SerializeToElement(5);

        var waiting = await bench.StartAsync("signal");
        await bench.WaitForStatusAsync(waiting.Receipt.Scope, "Waiting");
        var before = await ReadKernelRunAsync(bench, waiting.Receipt.Scope);
        await bench.ExecuteAsync($"UPDATE bifrost_allocation.managed_epoch SET epoch = epoch + 1 WHERE installation = '{installation}'");
        if (mode == "unfenced")
        {
            var committed = await coordinator.DeliverSignalAsync(waiting.Identity, bench.Signal("after-move"), signal, "caller", bench.Token);
            await Assert.That(committed.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed)
                .Because("the broken control commits the signal after the epoch moved");
            await Assert.That((await ReadKernelRunAsync(bench, waiting.Receipt.Scope)).Revision).IsGreaterThan(before.Revision);
            await Assert.That(gate.KernelRefusals).IsEqualTo(0L);
            return;
        }

        await Assert.ThrowsAsync<RecoveryGateException>(() =>
            coordinator.DeliverSignalAsync(waiting.Identity, bench.Signal("after-move"), signal, "caller", bench.Token));
        await Assert.That(await ReadKernelRunAsync(bench, waiting.Receipt.Scope)).IsEqualTo(before)
            .Because("the refused call committed nothing");
        await Assert.That(await CountSignalsAsync(bench, waiting.Receipt.Scope)).IsEqualTo(0L);
        if (mode == "unbound")
        {
            await Assert.That(gate.KernelRefusals).IsEqualTo(0L).Because("the host refused before it sent a kernel call");
            return;
        }

        await Assert.That(gate.KernelRefusals).IsEqualTo(1L).Because("the kernel call carried the epoch that moved");
        await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(epoch.Value + 1).Because("the refusal let the gate follow the moved epoch");

        var delivered = await coordinator.DeliverSignalAsync(waiting.Identity, bench.Signal("after-follow"), signal, "caller", bench.Token);
        await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
        await bench.WaitForStatusAsync(waiting.Receipt.Scope, "Succeeded");
        KernelRecoveryFence.Withdraw(second, fence);
    }

    /// <summary>
    /// The managed gate checks its epoch in the kernel call that 3.1 gave the epoch arguments, and adds no exchange
    /// (DR-10). The same three-step run goes through two hosts with a managed session: one with its kernel fence, and one
    /// with a fence that enforces nothing, which is the same host without the check. Both send the same number of kernel exchanges.
    /// Each lane call of the fenced host carries the epoch in its own arguments, and the fenced host sends no separate
    /// epoch statement on this path.
    /// </summary>
    /// <remarks>Broken control: the lane calls of the host with a fence that enforces nothing carry no epoch, and the check sees it.</remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task TheManagedGateCarriesItsEpochInTheKernelCallAndAddsNoExchange()
    {
        var fenced = await MeasureManagedRunAsync(withdraw: false);
        var withdrawn = await MeasureManagedRunAsync(withdraw: true);

        await Assert.That(fenced.KernelCalls).IsEqualTo(withdrawn.KernelCalls)
            .Because("the epoch check adds no kernel exchange");
        await Assert.That(fenced.SeparateChecks).IsEqualTo(0L)
            .Because("the epoch check is in the kernel call and needs no statement of its own");
        await Assert.That(fenced.LaneCalls).IsGreaterThan(0L);
        await Assert.That(fenced.CarryingLaneCalls).IsEqualTo(fenced.LaneCalls)
            .Because("each lane call of the fenced host carries the epoch");
        await Assert.That(withdrawn.CarryingLaneCalls).IsEqualTo(0L)
            .Because("the broken control sends lane calls with no epoch, and the check sees them");
        await Assert.That(withdrawn.CarryingLaneCalls == withdrawn.LaneCalls).IsFalse();
    }

    /// <summary>
    /// A transaction that the kernel store owns carries the managed epoch check in the exchange of its first statement, so
    /// the check adds no exchange there either (DR-10). Three such transactions run on a managed host: the start of a run
    /// whose first position is a signal wait, the compensation of a finished run, and the rollback of a run whose fork
    /// still has a running arm after a compensable visit (the fork quiesce). Each first statement goes in one batch with the epoch check, and no
    /// exchange of the host carries the epoch check alone.
    /// </summary>
    /// <remarks>
    /// Broken control (<paramref name="separately"/> true): the host enrolls a managed fence that sends the check of a
    /// store-owned transaction in an exchange of its own, as the first version of task 4.2 did. The case sees one exchange
    /// with the check alone for each of the three transactions.
    /// </remarks>
    /// <param name="separately">True for the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AStoreOwnedTransactionCarriesTheManagedEpochInItsFirstExchange(bool separately)
    {
        string installation = "kernel-owned-" + Guid.NewGuid().ToString("N")[..12];
        await using var bench = await CountBench.StartAsync(
            evidence: true,
            services: services => AddManagedRecovery(services, installation, new GatedHighWater()),
            lateServices: EnforceRecoveryEpochAtLaunch);
        var session = bench.Services.GetRequiredService<RecoveryRuntimeSession>();
        if (separately)
        {
            KernelRecoveryFence.Enroll(
                bench.Exchanges.DataSource,
                new KernelRecoveryFence.ManagedFence(session, (ManagedRecoveryRuntimeGate)session.Gate) { StagesSeparately = true });
        }

        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();
        var grants = new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.CompensationGrant };
        long alone = bench.Exchanges.CountMatching(EpochCheckAlone);

        var waiting = await bench.StartAsync("signal-first");
        await bench.WaitForStatusAsync(waiting.Receipt.Scope, "Waiting");

        var compensable = await bench.StartAsync("comp");
        await bench.WaitForStatusAsync(compensable.Receipt.Scope, "Succeeded");
        var (invocation, work) = await ReadLedgerVisitAsync(bench, compensable.Receipt.Scope);
        var compensated = await coordinator.CancelAndCompensateAsync(
            compensable.Identity,
            new DurableCompensationRequest(
                Guid.NewGuid(),
                "operator",
                grants,
                new OutcomeNotification(new DispatchAddress(bench.Tenant, compensable.Receipt.Scope, compensable.Receipt.Generation, invocation), work, 1)),
            bench.Token);
        await Assert.That(compensated.Applied).IsTrue().Because(compensated.Reason ?? string.Empty);

        var forked = await bench.StartAsync("comp-fork", CountBench.HeldInput - 1);
        await bench.HeldEntered.WaitAsync(bench.Token);
        await bench.WaitForStatusAsync(forked.Receipt.Scope, "Waiting");
        var rollback = await coordinator.RollbackWorkflowAsync(
            forked.Identity, new DurableRollbackRequest(Guid.NewGuid(), "operator", grants, "operator-rollback"), bench.Token);
        await Assert.That(rollback.Accepted).IsTrue().Because(rollback.Reason ?? string.Empty);
        await Assert.That(rollback.Rollback?.QuiescingForkId).IsNotNull().Because("the fork still had a running arm");
        bench.ReleaseHeld();

        long added = bench.Exchanges.CountMatching(EpochCheckAlone) - alone;
        if (separately)
        {
            await Assert.That(added).IsGreaterThanOrEqualTo(3L)
                .Because("the broken control sends the check of each store-owned transaction alone, and the case sees it");
            return;
        }

        await Assert.That(added).IsEqualTo(0L).Because(string.Join('\n', bench.Exchanges.Log.Where(static line => line.Contains("require_recovery_epoch_v1(", StringComparison.Ordinal))));
        await Assert.That(bench.Exchanges.Count("require_recovery_epoch_v1(") > 0
            && bench.Exchanges.CountMatching(EpochWithGenerationSeed) >= 1).IsTrue()
            .Because("the waiting start seeds its run in the exchange of the epoch check");
        await Assert.That(bench.Exchanges.CountMatching(EpochWithCompensationLock)).IsGreaterThanOrEqualTo(1L)
            .Because("the compensation locks its run in the exchange of the epoch check");
        await Assert.That(bench.Exchanges.CountMatching(EpochWithQuiesceLock)).IsGreaterThanOrEqualTo(1L)
            .Because("the fork quiesce locks its run in the exchange of the epoch check");
    }

    private static readonly System.Text.RegularExpressions.Regex EpochCheckAlone = new(
        @"^(?:(?!bifrost_)[\s\S])*bifrost_server\.require_recovery_epoch_v1\((?:(?!bifrost_)[\s\S])*$",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    private static readonly System.Text.RegularExpressions.Regex EpochWithGenerationSeed = new(
        @"require_recovery_epoch_v1\(.*INSERT INTO bifrost_allocation\.generation",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    private static readonly System.Text.RegularExpressions.Regex EpochWithCompensationLock = new(
        @"require_recovery_epoch_v1\(.*status = 'Succeeded' FOR UPDATE",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    private static readonly System.Text.RegularExpressions.Regex EpochWithQuiesceLock = new(
        @"require_recovery_epoch_v1\(.*status = 'Waiting' FOR NO KEY UPDATE",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    private static async Task<(Guid Invocation, Guid Work)> ReadLedgerVisitAsync(CountBench bench, string scope)
    {
        await using var command = bench.Observer.CreateCommand("""
            SELECT l.invocation_id, l.work_id
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id
            WHERE r.tenant = $1 AND r.scope = $2
            """);
        command.Parameters.AddWithValue(bench.Tenant);
        command.Parameters.AddWithValue(scope);
        await using var reader = await command.ExecuteReaderAsync(bench.Token);
        await reader.ReadAsync(bench.Token);
        return (reader.GetGuid(0), reader.GetGuid(1));
    }

    /// <summary>
    /// The independent gate takes one permit for each kernel batch on its own cluster, stages one receipt in the batch,
    /// and confirms the permit after the commit (DR-10). Its budget is its own: two transactions on the control cluster
    /// for each kernel batch, and one receipt statement in the workload batch, which adds no exchange there. After the
    /// gate pauses and fences the epoch, the host gets no permit, so its next kernel call is not sent and the run keeps
    /// its revision.
    /// </summary>
    /// <remarks>Broken control: with a fence that enforces nothing, the kernel batches take no permit, and the case sees it.</remarks>
    /// <param name="fenced">False for the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TheIndependentGateTakesOnePermitForEachKernelBatch(bool fenced)
    {
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_DURABLE_WAL_TEST_CONN")
            ?? Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        string installation = "kernel-batches-" + Guid.NewGuid().ToString("N")[..12];
        var epoch = await gate.InitializeAsync(installation);
        var artifacts = new SupervisorArtifactAuthority(keyAvailable: true);
        var catalog = new PostgresRecoveryCatalog(control, new(artifacts));
        await using (var system = workload.CreateCommand("SELECT system_identifier::text FROM pg_control_system()"))
        {
            await catalog.InitializeAsync(new RecoveryPosition((string)(await system.ExecuteScalarAsync())!, 1, "0/0"));
        }

        await using var bench = await CountBench.StartAsync(
            services: services =>
            {
                services.AddSingleton(new RecoveryRuntimeSession(gate, epoch));
                services.AddBifrostRecoveryWorkerArtifacts(catalog, artifacts);
            },
            lateServices: EnforceRecoveryEpochAtLaunch);
        if (!fenced)
        {
            DisarmFence(bench);
        }

        async Task<(List<(Guid Permit, short Disposition)> Permits, long Receipts, long Lanes, long Fenced)> SnapshotAsync()
        {
            using var hold = await bench.HoldPoolSweepsAsync();
            await WaitForKernelQuietAsync(bench);
            return (await ReadKernelPermitsAsync(control, installation),
                bench.Exchanges.Count(WorkloadReceiptInsert),
                RecoveryLaneCalls(bench),
                bench.Exchanges.CountMatching(FencedLaneBatch));
        }

        var baseline = await SnapshotAsync();
        await bench.RunToEndAsync("three");
        var after = await SnapshotAsync();
        var permits = after.Permits;
        long permitsBefore = baseline.Permits.Count;
        long receipts = after.Receipts - baseline.Receipts;
        long lanes = after.Lanes - baseline.Lanes;
        long fencedLanes = after.Fenced - baseline.Fenced;

        await Assert.That(lanes).IsGreaterThan(0L);
        await Assert.That(permits.Count - permitsBefore).IsEqualTo(receipts)
            .Because("each kernel batch takes one permit and stages one receipt");
        await Assert.That(fencedLanes).IsEqualTo(fenced ? lanes : 0L)
            .Because("each lane call goes in one batch with its receipt");
        if (!fenced)
        {
            await Assert.That(receipts).IsEqualTo(0L).Because("the broken control takes no permit, and the case sees it");
            return;
        }

        foreach (var (permit, disposition) in permits)
        {
            await Assert.That(disposition).IsEqualTo((short)1).Because("the permit is confirmed after its batch committed");
            await Assert.That(await bench.CountAsync(
                $"SELECT count(*) FROM bifrost_allocation.workload_receipt WHERE permit_id = '{permit}' AND $1 IS NOT NULL")).IsEqualTo(1L);
        }

        var stopped = await bench.StartAsync("signal");
        await bench.WaitForStatusAsync(stopped.Receipt.Scope, "Waiting");
        var before = await ReadKernelRunAsync(bench, stopped.Receipt.Scope);
        await gate.PauseClaimsAsync(epoch);
        await gate.FenceAsync(new(epoch, "effect-revoked", "kernel-fence", DateTimeOffset.UtcNow));
        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();
        await Assert.ThrowsAsync<RecoveryGateException>(() => coordinator.DeliverSignalAsync(
            stopped.Identity, bench.Signal("after-fence"), JsonSerializer.SerializeToElement(5), "caller", bench.Token));
        await Assert.That(await ReadKernelRunAsync(bench, stopped.Receipt.Scope)).IsEqualTo(before)
            .Because("a host whose epoch was fenced gets no permit and sends no kernel batch");
        await Assert.That(await CountSignalsAsync(bench, stopped.Receipt.Scope)).IsEqualTo(0L);
    }

    /// <summary>Every claim, including an empty poll, must carry its fence and match a receipt.</summary>
    private static long RecoveryLaneCalls(CountBench bench) =>
        bench.FinishCalls + bench.Exchanges.Count("claim_queued_leases_v2(");

    private const string WorkloadReceiptInsert = "INSERT INTO bifrost_allocation.workload_receipt";

    private static readonly System.Text.RegularExpressions.Regex FencedLaneBatch = new(
        @"bifrost_server\.(claim_queued_leases_v2|hand_off_lease_v2|hand_off_v2|advance_leases_v2|finish_carriers_v2|hand_off_cross_pool_v1)\(.*INSERT INTO bifrost_allocation\.workload_receipt",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    private static readonly System.Text.RegularExpressions.Regex EpochCarryingLaneCall = new(
        @"bifrost_server\.(claim_queued_leases_v2|hand_off_lease_v2|hand_off_v2|advance_leases_v2|finish_carriers_v2|hand_off_cross_pool_v1)\(.*p_recovery_installation =>",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    /// <summary>Runs the three-step workflow to its end on a host with a managed session and counts its kernel exchanges.</summary>
    private static async Task<ManagedRunCounts> MeasureManagedRunAsync(bool withdraw)
    {
        string installation = "kernel-calls-" + Guid.NewGuid().ToString("N")[..12];
        await using var bench = await CountBench.StartAsync(
            services: services => AddManagedRecovery(services, installation, new GatedHighWater()), lateServices: EnforceRecoveryEpochAtLaunch);
        if (withdraw)
        {
            DisarmFence(bench);
        }

        using var hold = await bench.HoldPoolSweepsAsync();
        await WaitForKernelQuietAsync(bench);
        long calls = bench.KernelCalls;
        long separate = bench.Exchanges.Count("require_recovery_epoch_v1(");
        long lanes = RecoveryLaneCalls(bench);
        long carrying = bench.Exchanges.CountMatching(EpochCarryingLaneCall);
        await bench.RunToEndAsync("three");
        await WaitForKernelQuietAsync(bench);
        return new ManagedRunCounts(
            bench.KernelCalls - calls,
            bench.Exchanges.Count("require_recovery_epoch_v1(") - separate,
            RecoveryLaneCalls(bench) - lanes,
            bench.Exchanges.CountMatching(EpochCarryingLaneCall) - carrying);
    }

    /// <summary>
    /// Enrolls, in place of the fence of the host, a fence of the same session that enforces nothing. The host still finds
    /// a fence for its data source, so it runs the kernel, but its kernel calls carry no epoch and take no permit. This is
    /// the broken control of the checks of this file.
    /// </summary>
    private static void DisarmFence(CountBench bench)
    {
        var session = bench.Services.GetRequiredService<RecoveryRuntimeSession>();
        var fence = KernelRecoveryFence.Create(session);
        KernelRecoveryFence.Enroll(
            bench.Exchanges.DataSource,
            fence.Match<KernelRecoveryFence>(
                managed => new KernelRecoveryFence.ManagedFence(session, (ManagedRecoveryRuntimeGate)session.Gate) { EnforcesNothing = true },
                _ => new KernelRecoveryFence.IndependentFence(session) { EnforcesNothing = true }));
    }

    /// <summary>
    /// Returns when two reads of the kernel exchange count, 300 ms apart, are the same: the kernel of the host has finished
    /// what the last run left. The supervisor of a recovery host keeps polling, so the case watches the kernel calls only.
    /// </summary>
    private static async Task WaitForKernelQuietAsync(CountBench bench)
    {
        long previous = -1;
        while (bench.KernelCalls != previous)
        {
            previous = bench.KernelCalls;
            await Task.Delay(300, bench.Token);
        }
    }

    /// <summary>The kernel exchanges of one run on a managed host.</summary>
    private sealed record ManagedRunCounts(long KernelCalls, long SeparateChecks, long LaneCalls, long CarryingLaneCalls);

    /// <summary>
    /// Gives the supervisor of a recovery host a launcher that enforces the recovery epoch, which the supervisor requires on
    /// such a host. The count service runs each step on the kernel, so no case launches a worker through it.
    /// </summary>
    private static void EnforceRecoveryEpochAtLaunch(IServiceCollection services) =>
        services.AddSingleton<IIsolatedWorkerLauncher>(new HttpIsolatedWorkerLauncher(new HttpClient { BaseAddress = new Uri("https://runner.internal/") }, enforcesLaunchAuthority: true, enforcesRecoveryEpoch: true));

    private static void AddManagedRecovery(IServiceCollection services, string installation, GatedHighWater highWater) =>
        services.AddBifrostManagedRecovery(options =>
        {
            options.Installation = installation;
            options.Acknowledgment = ManagedCommitAcknowledgment.Synchronous;
            options.AutomaticFailover = true;
            options.RecoveryWindow = TimeSpan.FromDays(7);
            options.DrainTimeout = TimeSpan.FromSeconds(2);
            options.HighWater = highWater;
        });

    private static ManagedRecoveryOptions ManagedOptions(string installation, GatedHighWater highWater) => new()
    {
        Installation = installation,
        Acknowledgment = ManagedCommitAcknowledgment.Synchronous,
        AutomaticFailover = true,
        RecoveryWindow = TimeSpan.FromDays(7),
        DrainTimeout = TimeSpan.FromSeconds(2),
        HighWater = highWater,
    };

    private static async Task<KernelRunFacts> ReadKernelRunAsync(CountBench bench, string scope)
    {
        await using var command = bench.Observer.CreateCommand(
            "SELECT revision, status, COALESCE(current_node, ''), COALESCE(lease_id::text, '') FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
        command.Parameters.AddWithValue(bench.Tenant);
        command.Parameters.AddWithValue(scope);
        await using var reader = await command.ExecuteReaderAsync(bench.Token);
        await reader.ReadAsync(bench.Token);
        return new KernelRunFacts(reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetString(3));
    }

    private static async Task<long> CountSignalsAsync(CountBench bench, string scope)
    {
        await using var command = bench.Observer.CreateCommand(
            "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2");
        command.Parameters.AddWithValue(bench.Tenant);
        command.Parameters.AddWithValue(scope);
        return (long)(await command.ExecuteScalarAsync(bench.Token))!;
    }

    private static async Task<List<(Guid Permit, short Disposition)>> ReadKernelPermitsAsync(NpgsqlDataSource control, string installation)
    {
        await using var command = control.CreateCommand("""
            SELECT id, disposition FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND tenant IS NULL AND workload_receipt AND mutation = 2
            """);
        command.Parameters.AddWithValue(installation);
        List<(Guid, short)> permits = [];
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            permits.Add((reader.GetGuid(0), reader.GetInt16(1)));
        }

        return permits;
    }

    /// <summary>The facts of a kernel run that a commit changes: its revision, status, node and lease.</summary>
    private sealed record KernelRunFacts(int Revision, string Status, string Node, string Lease);

    /// <summary>
    /// A high-water store in memory. When armed, its next write waits until the case releases it, so the gate cannot adopt a
    /// moved epoch before the case has looked at the database.
    /// </summary>
    private sealed class GatedHighWater : IManagedRecoveryHighWater
    {
        private readonly Lock sync = new();
        private readonly Dictionary<string, long> marks = new(StringComparer.Ordinal);
        private TaskCompletionSource? held;

        public void Arm()
        {
            lock (this.sync)
            {
                this.held = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public void Release()
        {
            lock (this.sync)
            {
                this.held?.TrySetResult();
            }
        }

        public ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default)
        {
            lock (this.sync)
            {
                return ValueTask.FromResult<long?>(this.marks.TryGetValue(installation, out long mark) ? mark : null);
            }
        }

        public async ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
        {
            Task wait;
            lock (this.sync)
            {
                wait = this.held?.Task ?? Task.CompletedTask;
            }

            await wait.WaitAsync(cancellationToken);
            lock (this.sync)
            {
                this.marks[epoch.Installation] = Math.Max(epoch.Value, this.marks.GetValueOrDefault(epoch.Installation));
            }
        }
    }
}
