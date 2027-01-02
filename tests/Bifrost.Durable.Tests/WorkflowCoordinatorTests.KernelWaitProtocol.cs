using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The embedded host on the kernel wait protocol (task 3.6): each wait is entered with <c>register_wait_v1</c>, each
/// input is decided with no transaction open and applied with <c>apply_wait_inputs_v1</c>, and a caller-owned call
/// runs in a savepoint of its caller.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private const string WaitProtocolGrant = "wait.protocol.approve";

    /// <summary>
    /// Counts the sessions of one application that are idle in a transaction while they hold a lock on the run table.
    /// A host that evaluates a function between the statements of a kernel transaction is such a session.
    /// </summary>
    private const string OpenKernelTransactionSql =
        """
        SELECT count(DISTINCT a.pid)
        FROM pg_stat_activity AS a
        JOIN pg_locks AS l ON l.pid = a.pid
        WHERE a.datname = current_database()
          AND a.application_name = $1
          AND a.state = 'idle in transaction'
          AND l.relation = 'bifrost_server.workflow_run'::regclass
        """;

    /// <summary>
    /// Counts the waiting runs of one service schema that have no visit row with a pool. A wait that the kernel protocol
    /// registered has a timer, a signal cursor or an approval for the revision of the run, with the pool of its queue row.
    /// </summary>
    private const string WaitsWithoutVisitSql =
        """
        SELECT count(*)
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.status = 'Waiting'
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_signal_cursor AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.pool <> '')
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_approval AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.pool <> '')
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_server.workflow_timer AS v
              WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.pool <> '')
        """;

    /// <summary>
    /// A run goes through a signal wait at its start, an approval after the signal, a sleep after the approval and a
    /// dispatch after the sleep. Each wait has its visit, and the binding double sees no open kernel transaction at any call.
    /// </summary>
    /// <remarks>
    /// Broken controls: a session that holds a run row in an open transaction is counted by the probe, and a signal cursor
    /// with no pool, which is the row of the route from before the protocol, is counted as a wait with no visit.
    /// </remarks>
    [Test]
    public async Task KernelWaitsHaveVisitsAndBindingsSeeNoOpenKernelTransaction()
    {
        string schema = "kwp" + Guid.NewGuid().ToString("N")[..16];
        string application = "wait-protocol-" + schema;
        string baseConnection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConnection + ";Application Name=observer-" + schema);
        int calls = 0;
        long openSeen = 0;
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<int>("kernel-wait-protocol", "wait-chain", 1, Schema);

        long CountOpenKernelTransactions()
        {
            using var command = observer.CreateCommand(OpenKernelTransactionSql);
            PgParamBuilder.For(command.Parameters).Text(application);
            return (long)command.ExecuteScalar()!;
        }

        JsonElement ObserveOpenTransactions(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext ctx)
        {
            Interlocked.Increment(ref calls);
            long open = CountOpenKernelTransactions();
            if (open > Interlocked.Read(ref openSeen))
            {
                Interlocked.Exchange(ref openSeen, open);
            }

            return WaitProtocolBinding(binding, args, ctx);
        }

        try
        {
            await using var fixture = await Fixture.StartAsync(
                service: WaitProtocolService(),
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                connectionString: baseConnection + ";Application Name=" + application,
                customBindings: ObserveOpenTransactions,
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));

            var client = new DurableWorkflowClient(fixture.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
            var earlyRun = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 1, "early")));
            var run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "chain")));
            string documentSchema = fixture.Documents.Options.DatabaseSchemaName;

            await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait-sig");
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(WaitsWithoutVisitSql, documentSchema))!).IsEqualTo(0L);
            await fixture.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_server.workflow_signal_cursor SET pool = '' WHERE tenant = $1 AND scope = $2", tenant, earlyRun.Scope);
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(WaitsWithoutVisitSql, documentSchema))!).IsEqualTo(1L);
            await fixture.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_server.workflow_signal_cursor SET pool = $3 WHERE tenant = $1 AND scope = $2", tenant, earlyRun.Scope, fixture.PhysicalPool);

            var delivered = await client.SendSignalAsync(
                run, new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "go-1" }, 7);
            await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            var atGate = (await fixture.ReadRunOrKernelAsync(run))!;
            await Assert.That(atGate.NextNode).IsEqualTo("gate");
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(WaitsWithoutVisitSql, documentSchema))!).IsEqualTo(0L);

            var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { WaitProtocolGrant });
            var decided = await fixture.Coordinator.DecideApprovalAsync(atGate.Run, atGate.CursorId!.Value, decision);
            await Assert.That(decided.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND scope = $2 AND node_key = 'nap' AND pool = $3",
                tenant, run.Scope, fixture.PhysicalPool))!).IsEqualTo(1L);

            await fixture.WaitForAsync("the run finishes after its sleep and its dispatch", async () =>
            {
                var document = await fixture.ReadRunOrKernelAsync(run);
                return document?.TerminalOutcome == EdgeKind.Success ? document.Id : null;
            });
            await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.State.GetInt32()).IsEqualTo(24);
            await Assert.That(Volatile.Read(ref calls)).IsGreaterThanOrEqualTo(4);
            await Assert.That(Interlocked.Read(ref openSeen)).IsEqualTo(0L);

            await using var holderSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConnection + ";Application Name=" + application);
            await using var holderScope = await WorkflowConnectionScope.OpenAsync(holderSource);
            var holder = holderScope.Connection;
            await using var held = await holder.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using (var lockRun = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", holder, held))
            {
                PgParamBuilder.For(lockRun.Parameters)
                    .Text(tenant)
                    .Text(earlyRun.Scope);
                await Assert.That(await lockRun.ExecuteScalarAsync()).IsEqualTo(1);
            }

            await Assert.That(CountOpenKernelTransactions()).IsEqualTo(1L);
            await held.RollbackAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A host stops after a wait is registered and an input for it is stored, and before the input is applied. A fresh host
    /// with empty queues finds the run-ready row of the run and finishes the run.
    /// </summary>
    /// <remarks>
    /// Broken control: a second run in the same position has its run-ready row removed, as a registration that stages no
    /// wake would leave it. The fresh host sweeps the pool, the first run finishes, and the second run still waits.
    /// </remarks>
    [Test]
    [RecoveryCase("RegistrationInterrupted", CountHost.Embedded)]
    public async Task FreshHostFinishesARunWhoseHostStoppedBetweenRegistrationAndApply()
    {
        string schema = "kwr" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<int>("kernel-wait-protocol", "signal-then-work", 1, Schema);
        var service = WaitProtocolService();
        WorkflowRunIdentity live;
        WorkflowRunIdentity control;
        string documentSchema;
        string pool;

        try
        {
            await using (var first = await Fixture.StartAsync(
                service: service,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                customBindings: WaitProtocolBinding,
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2)))
            {
                var client = new DurableWorkflowClient(first.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                live = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "live")));
                control = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "control")));
                await Assert.That((await first.ReadRunOrKernelAsync(live))!.NextNode).IsEqualTo("wait-sig");
                documentSchema = first.Documents.Options.DatabaseSchemaName;
                pool = first.PhysicalPool;
            }

            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            var kernel = new WaitProtocolKernel(source, documentSchema, pool);
            foreach (var run in new[] { live, control })
            {
                var stored = (await kernel.ApplyWaitInputsAsync(
                    [
                        WorkflowKernel.WaitInput.Signal(
                            WorkflowKernel.RunKey.From(run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope),
                            WorkflowKernel.SignalDeliveryId.From("stored-1"),
                            "sig.go",
                            "7",
                            WorkflowKernel.SignalFingerprint.From(CanonicalJsonDigest.ComputeHex(Json(7))),
                            payloadSchema: Schema,
                            actor: "caller",
                            expectedGeneration: null).StoreRequest(),
                    ],
                    new WorkflowKernel.WaitInputBatchOptions { Pool = pool, WaitForLock = true },
                    CancellationToken.None))[0];
                await Assert.That(stored.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Buffered);
            }

            await using (var ready = source.CreateCommand(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 6 AND pool = $2"))
            {
                PgParamBuilder.For(ready.Parameters)
                    .Text(tenant)
                    .Text(pool);
                await Assert.That((long)(await ready.ExecuteScalarAsync())!).IsEqualTo(2L);
            }

            await using (var drop = source.CreateCommand("DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2"))
            {
                PgParamBuilder.For(drop.Parameters)
                    .Text(tenant)
                    .Text(control.Scope);
                await Assert.That(await drop.ExecuteNonQueryAsync()).IsEqualTo(1);
            }

            await using var second = await Fixture.StartAsync(
                service: service,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                customBindings: WaitProtocolBinding,
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));
            await second.WaitForAsync("the fresh host finishes the run from its run-ready row", async () =>
            {
                var document = await second.ReadRunOrKernelAsync(live);
                return document?.TerminalOutcome == EdgeKind.Success ? document.Id : null;
            });
            await Assert.That((await second.ReadRunOrKernelAsync(live))!.State.GetInt32()).IsEqualTo(24);

            var kernelService = second.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await kernelService.SweepPoolAsync(pool, reclaimExpired: true, CancellationToken.None, checkTimedHorizon: true);
            await Assert.That((await second.ReadRunOrKernelAsync(control))!.NextNode).IsEqualTo("wait-sig");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A run waits at its signal, and its host stops. A fresh host with empty queues takes the signal from the bound cursor
    /// and moves the run to its approval, and stops. A third fresh host takes the decision from the pending approval, and
    /// the run finishes.
    /// </summary>
    /// <remarks>
    /// Broken control: the signal cursor of a second run is removed, as a wait that commits without its visit would leave
    /// it. The fresh host has no cursor to bind the signal to, so it does not consume the signal, and that run still waits
    /// at its signal.
    /// </remarks>
    [Test]
    [RecoveryCase("AwaitingInput", CountHost.Embedded)]
    public async Task FreshHostsApplyASignalAndADecisionToARunThatWaitedAcrossRestarts()
    {
        string schema = "kwi" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<int>("kernel-wait-protocol", "wait-chain", 1, Schema);
        var service = WaitProtocolService();
        WorkflowRunIdentity live;
        WorkflowRunIdentity control;

        try
        {
            await using (var first = await HostAsync())
            {
                var client = new DurableWorkflowClient(first.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                live = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "live")));
                control = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, 5, "control")));
                await Assert.That((await first.ReadRunOrKernelAsync(live))!.NextNode).IsEqualTo("wait-sig");
                await Assert.That((await first.ReadRunOrKernelAsync(control))!.NextNode).IsEqualTo("wait-sig");
            }

            await using (var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!))
            await using (var drop = source.CreateCommand("DELETE FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND scope = $2"))
            {
                PgParamBuilder.For(drop.Parameters)
                    .Text(tenant)
                    .Text(control.Scope);
                await Assert.That(await drop.ExecuteNonQueryAsync()).IsEqualTo(1);
            }

            await using (var second = await HostAsync())
            {
                var client = new DurableWorkflowClient(second.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                var delivered = await client.SendSignalAsync(live, new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "restart-1" }, 7);
                await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
                await Assert.That((await second.ReadRunOrKernelAsync(live))!.NextNode).IsEqualTo("gate");

                var refused = await client.SendSignalAsync(control, new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "restart-2" }, 7);
                await Assert.That(refused.Status).IsNotEqualTo(DurableSignalDeliveryStatus.Consumed);
                await Assert.That((await second.ReadRunOrKernelAsync(control))!.NextNode).IsEqualTo("wait-sig");
            }

            await using var third = await HostAsync();
            var atGate = (await third.ReadRunOrKernelAsync(live))!;
            var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { WaitProtocolGrant });
            var decided = await third.Coordinator.DecideApprovalAsync(atGate.Run, atGate.CursorId!.Value, decision);
            await Assert.That(decided.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
            await third.WaitForAsync("the third host finishes the run after its sleep and its dispatch", async () =>
            {
                var document = await third.ReadRunOrKernelAsync(live);
                return document?.TerminalOutcome == EdgeKind.Success ? document.Id : null;
            });
            await Assert.That((await third.ReadRunOrKernelAsync(live))!.State.GetInt32()).IsEqualTo(24);
            await Assert.That((await third.ReadRunOrKernelAsync(control))!.NextNode).IsEqualTo("wait-sig");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        Task<Fixture> HostAsync() => Fixture.StartAsync(
            service: service,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            productionFastPath: true,
            useWorkflowKernel: true,
            customBindings: WaitProtocolBinding,
            inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));
    }

    /// <summary>
    /// A host stops after it claimed a page of due timers and before it applies the page. The timers stay open, and a
    /// fresh host with empty queues claims the page again at the end of the first claim and finishes each run one time.
    /// </summary>
    /// <remarks>
    /// Broken control: one run has its due row removed, as a claim that deletes the rows before the apply would leave it.
    /// The fresh host finishes the other runs, and that run still waits.
    /// </remarks>
    [Test]
    public async Task FreshHostFinishesAPageThatAStoppedHostClaimedAndDidNotApply()
    {
        await using var page = await TimedPage.StartAsync();
        var runs = await page.ParkAsync(4, "nap-then-work", "approval-then-work");
        var control = runs[0];
        await page.RestartAsync(async schema =>
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            await Assert.That(await page.MakeDueAsync(source)).IsEqualTo(8);
            var stopped = new WaitProtocolKernel(source, schema + "doc", Pool + schema, lease: TimeSpan.FromMilliseconds(200));
            var due = (await stopped.ClaimDueWaitsWithHorizonAsync(Pool + schema, 64, [], [], CancellationToken.None)).Items;
            await Assert.That(due.Count).IsEqualTo(8);
            await using var drop = source.CreateCommand("DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2");
            PgParamBuilder.For(drop.Parameters)
                .Text(control.Tenant)
                .Text(control.Scope);
            await Assert.That(await drop.ExecuteNonQueryAsync()).IsEqualTo(1);
        });

        await page.WaitForEndAsync(runs[1..]);
        await page.AssertEachRunWorkedOnceAsync(runs[1..]);
        await Assert.That((await page.Host.ReadRunOrKernelAsync(control))!.NextNode).IsEqualTo("nap");
    }

    /// <summary>
    /// A host stops while the call of a page runs. The call is one transaction, so no run of the page moves, and each
    /// reserved place comes back. The next claim applies the whole page.
    /// </summary>
    /// <remarks>
    /// The call skips a held run but waits for a held timer row, so the held timer stops it at the last run of the page. A
    /// sweep of the host can hold more places for a moment, so the count of places in flight is not exact.
    /// </remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ACancelledCallOfAPageAppliesNothingAndGivesBackEachPlace()
    {
        await using var page = await TimedPage.StartAsync();
        var runs = await page.ParkAsync(6, "nap-then-work");
        var due = await page.MakeDueAndClaimAsync();
        await Assert.That(due.Count).IsEqualTo(6);
        string last = runs.Select(static run => run.Scope).Order(StringComparer.Ordinal).Last();
        var tracker = page.Kernel().SlotTracker;
        using var stop = new CancellationTokenSource();
        var failures = new ConcurrentQueue<Exception>();

        await using (var holderScope = await WorkflowConnectionScope.OpenAsync(page.Host.Database))
        await using (var hold = await holderScope.Connection.BeginTransactionAsync())
        {
            var holder = holderScope.Connection;
            await using (var lockTimer = new NpgsqlCommand(
                "SELECT pg_backend_pid() FROM bifrost_server.workflow_timer WHERE tenant = $1 AND scope = $2 FOR UPDATE", holder, hold))
            {
                PgParamBuilder.For(lockTimer.Parameters)
                    .Text(page.Tenant)
                    .Text(last);
                int pid = (int)(await lockTimer.ExecuteScalarAsync())!;
                var applying = page.ApplyAsync(due, failures.Enqueue, stop.Token);

                await HandleWaitForAsync(page, tracker, pid);
                await stop.CancelAsync();
                await applying.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10))).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                await Assert.That(applying.IsCanceled).IsTrue();
            }

            await hold.RollbackAsync();
        }

        await Assert.That(await page.CountTimersAsync("Pending")).IsEqualTo(6L);
        await Assert.That(failures).IsEmpty();
        await page.AssertNoPlaceIsHeldAsync();

        await Assert.That(await page.MakeDueAsync()).IsEqualTo(6);
        await page.SweepAsync();
        await page.WaitForEndAsync(runs);
        await page.AssertEachRunWorkedOnceAsync(runs);

        static async ValueTask HandleWaitForAsync(TimedPage page, DirectPoolSlotTracker tracker, int pid)
        {
            _ = await page.Host.WaitForAsync("the call that waits for the held timer", async () =>
                tracker.InFlight > 0 && (bool)(await page.Host.ExecuteEffectFixtureSqlAsync(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY (pg_blocking_pids(pid)))", pid))! ? Guid.NewGuid() : null);
        }
    }

    /// <summary>
    /// Caller mode. A signal that a caller rolls back to its own savepoint leaves no trace. A deadlock comes back to the
    /// caller as SQLSTATE 40P01, the transaction of the caller is still usable for its rollback, and the retry commits.
    /// A caller transaction that stays open after its kernel call delays no start in the same pool.
    /// </summary>
    /// <remarks>
    /// The control holds the pool row in an open transaction. A start that reserves a slot must wait for this lock.
    /// </remarks>
    [Test]
    public async Task CallerOwnedSignalCoversSavepointRollbackDeadlockAndAnOpenTransaction()
    {
        string schema = "kwc" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var waiting = new WorkflowHandle<int>("kernel-wait-protocol", "signal-then-work", 1, Schema);
        var working = new WorkflowHandle<int>("kernel-wait-protocol", "work-only", 1, Schema);
        var signal = new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "caller-1" };
        string application = "wait-protocol-" + schema;

        try
        {
            await ProcessFixtureAsync(schema, tenant, principal, waiting, working, signal, application);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask ProcessFixtureAsync(
            string schema,
            string tenant,
            RemoteJobPrincipal principal,
            WorkflowHandle<int> waiting,
            WorkflowHandle<int> working,
            WorkflowSignal signal,
            string application)
        {
            await using var fixture = await Fixture.StartAsync(
                service: WaitProtocolService(),
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                connectionString: Environment.GetEnvironmentVariable(ConnectionVariable)! + ";Application Name=" + application,
                customBindings: WaitProtocolBinding,
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));
            var client = new DurableWorkflowClient(fixture.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
            var run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(waiting, 5, "caller-run")));
            var audit = PgIdentifier.Qualify(schema + "doc", "caller_audit");
            await fixture.ExecuteEffectFixtureSqlAsync($"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(schema + "doc")}; CREATE TABLE {audit}(entry text PRIMARY KEY)");
            await using var callerScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var caller = callerScope.Connection;
            await using (var quick = new NpgsqlCommand("SET deadlock_timeout = '100ms'", caller))
            {
                await quick.ExecuteNonQueryAsync();
            }

            await using (var savepointTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                await savepointTx.SaveAsync("caller_work");
                (DurableSignalDeliveryResult staged, _) = await client.SendSignalAsync(run, signal, 7, savepointTx);
                await Assert.That(staged.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
                await savepointTx.RollbackAsync("caller_work");
                await using (var insert = new NpgsqlCommand($"INSERT INTO {audit} VALUES ('kept')", caller, savepointTx))
                {
                    await insert.ExecuteNonQueryAsync();
                }

                await FencedCommit.CommitOnceAsync(savepointTx);
            }

            await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait-sig");
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", tenant))!).IsEqualTo(0L);
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync($"SELECT count(*) FROM {audit}"))!).IsEqualTo(1L);

            await using var otherScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var other = otherScope.Connection;
            await using (var patient = new NpgsqlCommand("SET deadlock_timeout = '10min'", other))
            {
                await patient.ExecuteNonQueryAsync();
            }

            int otherPid = other.ProcessID;
            await using var otherTx = await other.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using (var holdRun = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", other, otherTx))
            {
                PgParamBuilder.For(holdRun.Parameters)
                    .Text(tenant)
                    .Text(run.Scope);
                await holdRun.ExecuteScalarAsync();
            }

            await using (var deadlockTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                await using (var mine = new NpgsqlCommand($"INSERT INTO {audit} VALUES ('contested')", caller, deadlockTx))
                {
                    await mine.ExecuteNonQueryAsync();
                }

                await using var theirs = new NpgsqlCommand($"INSERT INTO {audit} VALUES ('contested')", other, otherTx);
                Task<int> blocked = theirs.ExecuteNonQueryAsync();
                await fixture.WaitForAsync("the other session waits for the row of the caller", async () =>
                    (bool)(await fixture.ExecuteEffectFixtureSqlAsync(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock')", otherPid))!
                        ? Guid.NewGuid()
                        : null);

                var deadlock = await Assert.ThrowsAsync<PostgresException>(async () => await client.SendSignalAsync(run, signal, 7, deadlockTx));
                await Assert.That(deadlock!.SqlState).IsEqualTo(PostgresErrorCodes.DeadlockDetected);
                await Assert.That(deadlock.IsTransient).IsTrue();
                await using (var alive = new NpgsqlCommand("SELECT 1", caller, deadlockTx))
                {
                    await Assert.That(await alive.ExecuteScalarAsync()).IsEqualTo(1);
                }

                await deadlockTx.RollbackAsync();
                await Assert.That(await blocked).IsEqualTo(1);
                await otherTx.RollbackAsync();
            }

            await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait-sig");
            await using (var openTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                (DurableSignalDeliveryResult retried, CallerTransactionCommit commit) = await client.SendSignalAsync(run, signal, 7, openTx);
                await Assert.That(retried.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);

                var free = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(working, 3, "free-start")));
                await fixture.WaitForAsync("a start in the same pool finishes while the caller transaction is open", async () =>
                {
                    var document = await fixture.ReadRunOrKernelAsync(free);
                    return document?.TerminalOutcome == EdgeKind.Success ? document.Id : null;
                });
                await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait-sig");

                await FencedCommit.CommitOnceAsync(openTx);
                await commit.AfterCommitAsync();
            }

            await fixture.WaitForAsync("the run of the caller finishes after the commit", async () =>
            {
                var document = await fixture.ReadRunOrKernelAsync(run);
                return document?.TerminalOutcome == EdgeKind.Success ? document.Id : null;
            });

            await using (var poolTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                await AssertReservedStartWaitsAsync(fixture, caller, poolTx, client, working, application);
                await poolTx.RollbackAsync();
            }
        }
    }

    private static async Task LockAdmissionPoolAsync(Fixture fixture, NpgsqlConnection caller, NpgsqlTransaction transaction)
    {
        await using var holdPool = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR UPDATE", caller, transaction);
        PgParamBuilder.For(holdPool.Parameters).Text(fixture.PhysicalPool);
        await Assert.That(await holdPool.ExecuteScalarAsync()).IsEqualTo(1);
    }

    /// <summary>Identify both ends of the wait so a background pool sweep cannot satisfy the negative control.</summary>
    private static async Task AssertReservedStartWaitsAsync(
        Fixture fixture,
        NpgsqlConnection caller,
        NpgsqlTransaction transaction,
        DurableWorkflowClient reserving,
        WorkflowHandle<int> working,
        string application)
    {
        await transaction.SaveAsync("control");
        await LockAdmissionPoolAsync(fixture, caller, transaction);
        Task<WorkflowStartResult> delayed = reserving.StartWorkflowAsync(working, 3, "delayed-start").AsTask();
        await fixture.WaitForAsync("the reserved start waits for the caller's pool row", async () =>
            (bool)(await fixture.ExecuteEffectFixtureSqlAsync(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE datname = current_database() AND application_name = $1
                      AND wait_event_type = 'Lock' AND query LIKE '%advance_leases_v2%'
                      AND $2 = ANY(pg_blocking_pids(pid)))
                """,
                application, caller.ProcessID))!
                ? Guid.NewGuid()
                : null);
        await Assert.That(delayed.IsCompleted).IsFalse();
        await transaction.RollbackAsync("control");
        await Assert.That(await delayed is WorkflowStartResult.Accepted).IsTrue();
    }

    /// <summary>
    /// The product assembly names none of the wait functions from before the protocol, so the embedded host cannot call the
    /// route that evaluated a decision under the run lock.
    /// </summary>
    [Test]
    public async Task EmbeddedHostNamesNoWaitFunctionFromBeforeTheProtocol()
    {
        byte[] assembly = await File.ReadAllBytesAsync(typeof(DurableCoordinator).Assembly.Location);
        foreach (string removed in new[] { "park_or_consume_signal_v1", "deliver_signal_v1", "open_approval_v1", "decide_approval_v1" })
        {
            await Assert.That(assembly.AsSpan().IndexOf(System.Text.Encoding.Unicode.GetBytes(removed))).IsEqualTo(-1);
        }

        await Assert.That(assembly.AsSpan().IndexOf(System.Text.Encoding.Unicode.GetBytes("register_waits_batch_v1"))).IsGreaterThanOrEqualTo(0);
    }

    /// <summary>
    /// The durable host has one walk: it calls the walk of <see cref="WorkflowPlanner"/> and it does not call the branch
    /// and loop selection of the transition table, which a second walk would need.
    /// </summary>
    /// <remarks>
    /// Broken control: the core assembly, which holds the planner itself, does reference that selection, so the same
    /// scan finds it there.
    /// </remarks>
    [Test]
    public async Task DurableHostWalksOnlyWithTheOnePlanner()
    {
        static HashSet<string> MemberReferences(System.Reflection.Assembly assembly)
        {
            using var stream = File.OpenRead(assembly.Location);
            using var portable = new System.Reflection.PortableExecutable.PEReader(stream);
            var metadata = System.Reflection.Metadata.PEReaderExtensions.GetMetadataReader(portable);
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var handle in metadata.MemberReferences)
            {
                var member = metadata.GetMemberReference(handle);
                if (member.Parent.Kind != System.Reflection.Metadata.HandleKind.TypeReference)
                {
                    continue;
                }

                var parent = metadata.GetTypeReference((System.Reflection.Metadata.TypeReferenceHandle)member.Parent);
                names.Add(metadata.GetString(parent.Name) + "." + metadata.GetString(member.Name));
            }

            foreach (var handle in metadata.MethodDefinitions)
            {
                var method = metadata.GetMethodDefinition(handle);
                var owner = metadata.GetTypeDefinition(method.GetDeclaringType());
                names.Add("def:" + metadata.GetString(owner.Name) + "." + metadata.GetString(method.Name));
            }

            return names;
        }

        var durable = MemberReferences(typeof(DurableCoordinator).Assembly);
        await Assert.That(durable.Contains("WorkflowPlanner.Walk")).IsTrue();
        await Assert.That(durable.Contains("WorkflowTransitionTable.SelectBranch")).IsFalse();
        await Assert.That(durable.Contains("WorkflowTransitionTable.SelectLoop")).IsFalse();
        await Assert.That(durable.Contains("WorkflowTransitionTable.SelectBranchSlot")).IsFalse();
        await Assert.That(durable.Contains("WorkflowTransitionTable.SelectLoopSlot")).IsFalse();

        var core = MemberReferences(typeof(WorkflowPlanner).Assembly);
        await Assert.That(core.Contains("def:WorkflowTransitionTable.SelectBranchSlot")).IsTrue();
        await Assert.That(core.Contains("def:WorkflowPlanner.Walk")).IsTrue();
    }

    private static WorkflowStartReceipt AcceptedReceipt(WorkflowStartResult result) =>
        result is WorkflowStartResult.Accepted accepted
            ? accepted.Receipt
            : throw new InvalidOperationException("The start was not accepted: " + result);

    private static CompiledService WaitProtocolService()
    {
        var builder = Service.Create("kernel-wait-protocol");
        var number = new Schema<int>(Schema);
        var pool = builder.Pool("logical");
        var job = builder.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        builder.Workflow("wait-chain", 1, number)
            .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "gate")
            .Approval("gate", WaitProtocolGrant, "nap", "closed")
            .Sleep("nap", TimeSpan.FromMilliseconds(40), "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done")
            .End("closed");
        builder.Workflow("signal-then-work", 1, number)
            .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce));
        builder.Workflow("work-only", 1, number)
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce));
        return ServiceCompiler.Compile(builder.Build()).Service!;
    }

    private static JsonElement WaitProtocolBinding(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id switch
        {
            "sig.apply" => JsonSerializer.SerializeToElement(ApplySignalDelta(args[0].GetInt32(), args[1].GetInt32())),
            "durable.request" => args[0],
            "durable.reduce" => args[1],
            "durable.deadline" => context.Facts,
            _ => throw new InvalidOperationException($"Unexpected binding {binding.Id}"),
        };

    /// <summary>A start policy that gives each delivery its own run scope, so one tenant can have several runs of a workflow.</summary>
    private sealed class WaitProtocolStartPolicy : IDurableWorkflowStartPolicy
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(
                JobStartAccess.Allowed, JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddHours(1)), deliveryKey));
    }

    /// <summary>A kernel that sends wait calls for one service schema, as a host with no running pool does.</summary>
    /// <remarks>
    /// A test that claims runs with this kernel gives the lease of each claim, one minute by default, and the ordering of
    /// the pool that the claim reads, the ordering of the kernel by default.
    /// </remarks>
    private sealed class WaitProtocolKernel(
        NpgsqlDataSource source, string serviceSchema, string pool, TimeSpan? lease = null, string? ordering = null) : WorkflowKernel
    {
        protected override string VirtualPolicy => ordering ?? base.VirtualPolicy;

        protected override NpgsqlDataSource DataSource => source;

        protected override string DefaultPool => pool;

        protected override TimeSpan StepLeaseDuration => lease ?? TimeSpan.FromMinutes(1);

        protected override string ServiceSchema => serviceSchema;

        protected override bool PrefixGenerationScope => false;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";
    }
}
