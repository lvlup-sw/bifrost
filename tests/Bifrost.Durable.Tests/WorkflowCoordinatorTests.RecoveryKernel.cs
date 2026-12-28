// =============================================================================
// <copyright file="WorkflowCoordinatorTests.RecoveryKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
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
    /// <summary>The managed polling host owns its pool. The caller retains the epoch lock through its own commit.</summary>
    [Test]
    public async Task ManagedWakeOwnerFencesTheCallersStartUntilCommit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        var compiled = Compile(terminalFirst: true);
        var declared = compiled.Coordinator.Workflows.First();
        var workflow = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey,
            declared.Key.Name, declared.Key.Version, declared.StateSchema);
        const string installation = "wake-test";
        await using var host = await Fixture.StartAsync(
            service: compiled, connectionString: db.ConnectionString, productionFastPath: true, useWorkflowKernel: true,
            supervisedLimits: NewSupervisorLimits(), supervisedRunner: new SupervisorRunner { ExpectedRecoveryEpoch = new(installation, 1) },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromSeconds(1), MaxOwned = 1, ScanBatch = 1 },
            configureProducer: services =>
            {
                RegisterWakeBoundary(services);
                AddManagedRecovery(services, installation, new GatedHighWater());
            });
        var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        await Assert.That(kernel.IsSupervisedKernelPool(host.PhysicalPool)).IsTrue();
        var principal = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "author" };
        var client = new DurableWorkflowClient(host.Coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(host.Database, ct);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var started = await client.StartWorkflowAsync(workflow, 41, "first", transaction, ct);
        await Assert.That(started.Result is WorkflowStartResult.Accepted).IsTrue();
        await using var probe = host.Database.CreateCommand(
            "SELECT epoch FROM bifrost_allocation.managed_epoch WHERE installation = 'wake-test' FOR UPDATE NOWAIT");
        var blocked = await Assert.ThrowsAsync<PostgresException>(() => probe.ExecuteScalarAsync(ct));
        await Assert.That(blocked?.SqlState).IsEqualTo(PostgresErrorCodes.LockNotAvailable);
        await FencedCommit.CommitOnceAsync(transaction, ct);
        await started.Commit.AfterCommitAsync();
        await using var move = host.Database.CreateCommand(
            "UPDATE bifrost_allocation.managed_epoch SET epoch = epoch + 1 WHERE installation = 'wake-test'");
        await Assert.That(await move.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
        await using var stale = await connection.BeginTransactionAsync(ct);
        await Assert.ThrowsAsync<RecoveryGateException>(() => client.StartWorkflowAsync(workflow, 41, "head-b", stale, ct).AsTask());
        await stale.RollbackAsync(ct);
    }

    /// <summary>
    /// An independent gate cannot put its permit into the transaction of a caller. After the fence, the ordinary signal is
    /// refused, and so is the signal in a caller transaction. The run does not move.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AnIndependentFenceRefusesASignalInACallerTransaction()
    {
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")
            ?? throw new InvalidOperationException("Set BIFROST_RECOVERY_CONTROL_TEST_CONN."));
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_DURABLE_WAL_TEST_CONN")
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
            pollInterval: TimeSpan.FromSeconds(10),
            clock: new FakeTimeProvider(DateTimeOffset.UtcNow),
            lateServices: EnforceRecoveryEpochAtLaunch);

        await WaitForKernelQuietAsync(bench);
        var stopped = await bench.StartAsync("signal");
        await bench.WaitForStatusAsync(stopped.Receipt.Scope, "Waiting");
        await WaitForKernelQuietAsync(bench);
        var before = await ReadKernelRunAsync(bench, stopped.Receipt.Scope);
        await gate.PauseClaimsAsync(epoch);
        await gate.FenceAsync(new(epoch, "effect-revoked", "kernel-fence", DateTimeOffset.UtcNow));
        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();
        await Assert.ThrowsAsync<RecoveryGateException>(() => coordinator.DeliverSignalAsync(
            stopped.Identity, bench.Signal("after-fence"), JsonSerializer.SerializeToElement(5), "caller", bench.Token));
        var client = new DurableWorkflowClient(coordinator, new ProducerPolicy(), new RemoteJobPrincipal { TenantId = bench.Tenant, ActorId = "caller" }, JsonSerializerOptions.Web);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(bench.Observer, bench.Token))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync(bench.Token))
        {
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                client.SendSignalAsync(stopped.Identity, bench.Signal("after-fence-tx"), 5, transaction, bench.Token).AsTask());
        }

        var after = await ReadKernelRunAsync(bench, stopped.Receipt.Scope);
        await Assert.That(after).IsEqualTo(before);
    }

    /// <summary>
    /// The managed gate checks its generation on the connection of the caller. A host whose pool has one connection can
    /// then start a workflow in the transaction that holds that connection.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task TheManagedGateStartsInACallerTransactionWithAPoolOfOneConnection()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString) { MaxPoolSize = 1, Timeout = 3 }.ConnectionString);
        await using (var migrateScope = await WorkflowConnectionScope.OpenAsync(source, ct))
        await using (var schema = await migrateScope.Connection.BeginTransactionAsync(ct))
        {
            await Bifrost.Schema.SchemaMigrator.ApplyAsync("allocator", Bifrost.Schema.SchemaMigrator.CurrentTarget("allocator"), schema, ct);
            await FencedCommit.CommitOnceAsync(schema, ct);
        }

        const string installation = "one-connection";
        var gate = new ManagedRecoveryRuntimeGate(source, ManagedOptions(installation, new GatedHighWater()));
        var epoch = await gate.StartAsync(ct);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (await gate.EnterStagedAsync(transaction, epoch, ct))
        {
            await FencedCommit.CommitOnceAsync(transaction, ct);
        }

        await using var next = await connection.BeginTransactionAsync(ct);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.EnterStagedAsync(next, epoch with { Value = epoch.Value + 1 }, ct).AsTask());
    }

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
        await using var second = BifrostNpgsqlDataSourceDefaults.CreatePooled(bench.Exchanges.DataSource.ConnectionString);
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
                bench.Services.GetRequiredService<VisitAndResultStore>(),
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

    [Test]
    public async Task CompensationDatesTheReceiptAndCheckpointAfterTheRunLock()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds()));
        await using var bench = await CountBench.StartAsync(evidence: true, clock: clock);
        var token = bench.Token;
        var run = await bench.StartAsync("comp");
        await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");
        var (invocation, work) = await ReadLedgerVisitAsync(bench, run.Receipt.Scope);
        var proof = new OutcomeNotification(
            new DispatchAddress(bench.Tenant, run.Receipt.Scope, run.Receipt.Generation, invocation), work, 1);
        var request = new DurableCompensationRequest(Guid.NewGuid(), "operator",
            new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.CompensationGrant }, proof);
        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();

        await using var holder = await WorkflowConnectionScope.OpenAsync(bench.Observer, token);
        var blocker = holder.Connection;
        await using var tx = await blocker.BeginTransactionAsync(token);
        await using var hold = new NpgsqlCommand(
            "SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", blocker, tx);
        PgParamBuilder.For(hold.Parameters).Text(bench.Tenant).Text(run.Receipt.Scope);
        var runId = (Guid)(await hold.ExecuteScalarAsync(token) ?? throw new InvalidOperationException("Run missing."));

        var pending = coordinator.CancelAndCompensateAsync(run.Identity, request, token);
        var blocked = await WaitForBlockedBackendAsync(bench.Observer, blocker.ProcessID, token);
        clock.Advance(TimeSpan.FromSeconds(2));
        await tx.RollbackAsync(token);
        var result = await pending;
        await Assert.That(blocked.Query).Contains("FOR UPDATE");
        await Assert.That(result.Applied).IsTrue().Because(result.Reason ?? string.Empty);
        var receipt = result.Receipt ?? throw new InvalidOperationException("Expected a compensation receipt.");
        var expected = clock.GetUtcNow();
        await Assert.That(receipt.RecordedAt).IsEqualTo(expected);

        await using var read = bench.Observer.CreateCommand("""
            SELECT c.recorded_at, r.updated_at, p.recorded_at
            FROM bifrost_server.workflow_run AS r
            JOIN bifrost_server.workflow_checkpoint AS p ON p.run_id = r.run_id AND p.revision = r.revision
            JOIN bifrost_server.workflow_compensation_receipt AS c ON c.compensation_id = $2
            WHERE r.run_id = $1
            """);
        PgParamBuilder.For(read.Parameters).Uuid(runId).Uuid(receipt.Id);
        await using var reader = await read.ExecuteReaderAsync(token);
        await Assert.That(await reader.ReadAsync(token)).IsTrue();
        var row = PgRowReader.Over(reader);
        var persisted = (Receipt: row.DateTimeOffset(0), Run: row.DateTimeOffset(1), Checkpoint: row.DateTimeOffset(2));
        await Assert.That(persisted).IsEqualTo((expected, expected, expected));
    }

    private static async Task<(Guid Invocation, Guid Work)> ReadLedgerVisitAsync(CountBench bench, string scope)
    {
        await using var command = bench.Observer.CreateCommand("""
            SELECT l.invocation_id, l.work_id
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id
            WHERE r.tenant = $1 AND r.scope = $2
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(bench.Tenant)
            .Text(scope);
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
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_DURABLE_WAL_TEST_CONN")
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
            pollInterval: TimeSpan.FromSeconds(10),
            clock: new FakeTimeProvider(DateTimeOffset.UtcNow),
            lateServices: EnforceRecoveryEpochAtLaunch);
        if (!fenced)
        {
            DisarmFence(bench);
        }

        await WaitForKernelQuietAsync(bench);
        long permitsBefore = (await ReadKernelPermitsAsync(control, installation)).Count;
        long receiptsBefore = bench.Exchanges.Count(WorkloadReceiptInsert);
        long lanesBefore = LaneFunctions.Sum(bench.Exchanges.Count);
        long fencedLanesBefore = bench.Exchanges.CountMatching(FencedLaneBatch);
        await bench.RunToEndAsync("three");
        await WaitForKernelQuietAsync(bench);
        var permits = await ReadKernelPermitsAsync(control, installation);
        long receipts = bench.Exchanges.Count(WorkloadReceiptInsert) - receiptsBefore;
        long lanes = LaneFunctions.Sum(bench.Exchanges.Count) - lanesBefore;
        long fencedLanes = bench.Exchanges.CountMatching(FencedLaneBatch) - fencedLanesBefore;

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

    private const string WorkloadReceiptInsert = "INSERT INTO bifrost_allocation.workload_receipt";

    private static readonly System.Text.RegularExpressions.Regex FencedLaneBatch = new(
        @"bifrost_server\.(claim_queued_leases_v2|hand_off_lease_compact_v1|hand_off_lease_v2|hand_off_v2|advance_leases_v2|finish_carriers_v2|hand_off_cross_pool_v1)\(.*INSERT INTO bifrost_allocation\.workload_receipt",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    private static readonly System.Text.RegularExpressions.Regex EpochCarryingLaneCall = new(
        @"bifrost_server\.(claim_queued_leases_v2|hand_off_lease_compact_v1|hand_off_lease_v2|hand_off_v2|advance_leases_v2|finish_carriers_v2|hand_off_cross_pool_v1)\(.*p_recovery_installation =>",
        System.Text.RegularExpressions.RegexOptions.Compiled | System.Text.RegularExpressions.RegexOptions.Singleline);

    /// <summary>Runs the three-step workflow to its end on a host with a managed session and counts its kernel exchanges.</summary>
    private static async Task<ManagedRunCounts> MeasureManagedRunAsync(bool withdraw)
    {
        string installation = "kernel-calls-" + Guid.NewGuid().ToString("N")[..12];
        await using var bench = await CountBench.StartAsync(
            services: services => AddManagedRecovery(services, installation, new GatedHighWater()),
            pollInterval: TimeSpan.FromSeconds(10),
            clock: new FakeTimeProvider(DateTimeOffset.UtcNow),
            lateServices: EnforceRecoveryEpochAtLaunch);
        if (withdraw)
        {
            DisarmFence(bench);
        }

        await WaitForKernelQuietAsync(bench);
        long calls = bench.KernelCalls;
        long separate = bench.Exchanges.Count("require_recovery_epoch_v1(");
        long lanes = LaneFunctions.Sum(bench.Exchanges.Count);
        long carrying = bench.Exchanges.CountMatching(EpochCarryingLaneCall);
        await bench.RunToEndAsync("three");
        await WaitForKernelQuietAsync(bench);
        return new ManagedRunCounts(
            bench.KernelCalls - calls,
            bench.Exchanges.Count("require_recovery_epoch_v1(") - separate,
            LaneFunctions.Sum(bench.Exchanges.Count) - lanes,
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
    /// Waits for the kernel's startup sweep and pending work to finish. The recovery supervisor keeps polling independently.
    /// </summary>
    private static Task WaitForKernelQuietAsync(CountBench bench) =>
        bench.Services.GetRequiredService<EmbeddedWorkflowKernelService>().WaitForIdleAsync(bench.Token);

    /// <summary>The kernel exchanges of one run on a managed host.</summary>
    private sealed record ManagedRunCounts(long KernelCalls, long SeparateChecks, long LaneCalls, long CarryingLaneCalls);

    /// <summary>
    /// Gives the supervisor of a recovery host a launcher that enforces the recovery epoch, which the supervisor requires on
    /// such a host. The count service runs each step on the kernel, so no case launches a worker through it.
    /// </summary>
    private static void EnforceRecoveryEpochAtLaunch(IServiceCollection services)
    {
        const string runner = "recovery-epoch-runner";
        services.AddKeyedSingleton(runner, static (_, _) => new HttpClient { BaseAddress = new Uri("https://runner.internal/") });
        services.AddSingleton<IIsolatedWorkerLauncher>(static provider => new HttpIsolatedWorkerLauncher(
            provider.GetRequiredKeyedService<HttpClient>(runner), enforcesLaunchAuthority: true, enforcesRecoveryEpoch: true));
    }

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

    internal static ManagedRecoveryOptions ManagedOptions(string installation, GatedHighWater highWater) => new()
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
        PgParamBuilder.For(command.Parameters)
            .Text(bench.Tenant)
            .Text(scope);
        await using var reader = await command.ExecuteReaderAsync(bench.Token);
        await reader.ReadAsync(bench.Token);
        return new KernelRunFacts(reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetString(3));
    }

    private static async Task<long> CountSignalsAsync(CountBench bench, string scope)
    {
        await using var command = bench.Observer.CreateCommand(
            "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(bench.Tenant)
            .Text(scope);
        return (long)(await command.ExecuteScalarAsync(bench.Token))!;
    }

    private static async Task<List<(Guid Permit, short Disposition)>> ReadKernelPermitsAsync(NpgsqlDataSource control, string installation)
    {
        await using var command = control.CreateCommand("""
            SELECT id, disposition FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND tenant IS NULL AND workload_receipt AND mutation = 2
            """);
        PgParamBuilder.For(command.Parameters).Text(installation);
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
    internal sealed class GatedHighWater : IManagedRecoveryHighWater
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
