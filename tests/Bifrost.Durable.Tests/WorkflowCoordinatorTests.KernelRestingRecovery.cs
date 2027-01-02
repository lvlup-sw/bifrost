// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelRestingRecovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Data;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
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
/// Recovery and caller mode of the embedded host on the kernel protocol (task 3.6): a run that a host was granted at a
/// position that is not a dispatch is finished by a fresh host after the lease expires, and a caller transaction that
/// stays open after it entered an approval delays no start in the same pool.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private const string RestingGrant = "resting.recovery.approve";

    /// <summary>
    /// A parent starts a child whose first position is a sleep. The start commits in a caller transaction after the first
    /// host stopped, so no host claims the child. A claim with a short lease grants the child at its sleep, which is not a
    /// dispatch, and nothing commits after the grant, as when a host stops between the claim and the commit. A fresh host
    /// takes the expired lease, enters the sleep, runs the job of the child and finishes the parent.
    /// </summary>
    /// <remarks>
    /// Broken control: the child of a second parent is granted with a lease of one hour, as a recovery that waits for a
    /// lease that never expires would leave it. The fresh host does not take it, and that parent still waits at its child
    /// after the first parent finished.
    /// </remarks>
    [Test]
    [RecoveryCase("Executing", CountHost.Embedded)]
    public async Task AFreshHostFinishesARunThatWasGrantedAtAPositionThatIsNotADispatch()
    {
        string schema = "krr" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var policy = new PerDeliveryTransactionPolicy();
        var handle = new WorkflowHandle<int>("kernel-resting", "nap-parent", 1, Schema);
        var service = RestingService();
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string documentSchema;
        string pool;

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await using var callerScope = await WorkflowConnectionScope.OpenAsync(source);
            var caller = callerScope.Connection;
            await using (var callerTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                documentSchema = await StageRestingPairAsync(
                    service, schema, policy, principal, handle, callerTx, 4, "live", "control");
                await FencedCommit.CommitOnceAsync(callerTx);
            }

            await using (var queued = source.CreateCommand(
                "SELECT count(*), min(pool), max(pool) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 0"))
            {
                PgParamBuilder.For(queued.Parameters).Text(tenant);
                await using var reader = await queued.ExecuteReaderAsync();
                await Assert.That(await reader.ReadAsync()).IsTrue();
                await Assert.That(reader.GetInt64(0)).IsEqualTo(2L);
                await Assert.That(reader.GetString(1)).IsEqualTo(reader.GetString(2));
                pool = reader.GetString(1);
            }

            var limits = (new WorkflowPendingLimits { Pool = 65_536, PerTenant = 65_536 }, new AllocationLimits { Pool = 128, PerTenant = 128 });
            string ordering = limits.Item2.OrderingIdentity;
            await using var claimConnectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var claimConnection = claimConnectionScope.Connection;
            var expiring = (await new WaitProtocolKernel(source, documentSchema, pool, TimeSpan.FromSeconds(1), ordering)
                .ClaimQueuedLeasesOnConnectionAsync(claimConnection, pool, limits.Item1, limits.Item2, 1, CancellationToken.None)).Single();
            var held = (await new WaitProtocolKernel(source, documentSchema, pool, TimeSpan.FromHours(1), ordering)
                .ClaimQueuedLeasesOnConnectionAsync(claimConnection, pool, limits.Item1, limits.Item2, 1, CancellationToken.None)).Single();
            foreach (var granted in new[] { expiring, held })
            {
                await Assert.That(granted.Run.WorkflowName).IsEqualTo("nap-leaf");
                await Assert.That(granted.CurrentNode is null or "nap").IsTrue();
                await Assert.That(granted.Grant.Lease).IsNotNull();
            }

            await WaitForExpiredLeaseAsync(source, tenant, expiring.Run.Scope);
            await using var second = await RestingFixtureAsync(service, schema, policy);
            await second.WaitForAsync("the fresh host finishes the child that it took from the expired lease", async () =>
                await RunStatusAsync(source, tenant, expiring.Run.Scope) == "Succeeded" ? Guid.Empty : null);
            await second.WaitForAsync("the parent of that child finishes", async () =>
                await ParentsWithStatusAsync(source, tenant, "Succeeded") == 1 ? Guid.Empty : null);

            await Assert.That(await RunStatusAsync(source, tenant, held.Run.Scope)).IsNotEqualTo("Succeeded");
            await Assert.That(await ParentsWithStatusAsync(source, tenant, "Waiting")).IsEqualTo(1L);
            var finished = await FinishedParentStateAsync(source, tenant);
            await Assert.That(finished).IsEqualTo(4 + ((4 + 1) * 2 * 1000));
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// Caller mode with an approval. A caller transaction stages a start that enters an approval and stays open. A start
    /// in the same pool finishes while it is open, the run of the caller is not visible, and after the commit the
    /// approval is decided and the run finishes.
    /// </summary>
    /// <remarks>
    /// The append-only path commits the first dispatch even while a caller holds the pool row. Only its claim waits.
    /// The control instead reserves a slot during admission and must block on that caller until savepoint rollback.
    /// </remarks>
    [Test]
    public async Task ACallerTransactionThatStaysOpenAfterAnApprovalDelaysNoStartInTheSamePool()
    {
        string schema = "kra" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var policy = new PerDeliveryTransactionPolicy();
        var approving = new WorkflowHandle<int>("kernel-resting", "approve-then-work", 1, Schema);
        var working = new WorkflowHandle<int>("kernel-resting", "work-only", 1, Schema);
        string application = "resting-approval-" + schema;

        try
        {
            await HandleRestingFixtureAsync(schema, tenant, principal, policy, approving, working, application);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask HandleRestingFixtureAsync(
            string schema,
            string tenant,
            RemoteJobPrincipal principal,
            PerDeliveryTransactionPolicy policy,
            WorkflowHandle<int> approving,
            WorkflowHandle<int> working,
            string application)
        {
            await using var fixture = await RestingFixtureAsync(
                RestingService(), schema, policy, Environment.GetEnvironmentVariable(ConnectionVariable)! + ";Application Name=" + application);
            var client = new DurableWorkflowClient(fixture.Coordinator, policy, principal, JsonSerializerOptions.Web);
            await using var callerScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var caller = callerScope.Connection;
            WorkflowRunIdentity run;
            await using (var openTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                var staged = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(approving, 5, "approval", openTx);
                run = IdentityFromReceipt(staged.Receipt);
                await using (var inside = new NpgsqlCommand(
                    "SELECT current_node FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", caller, openTx))
                {
                    PgParamBuilder.For(inside.Parameters)
                        .Text(tenant)
                        .Text(run.Scope);
                    await Assert.That(await inside.ExecuteScalarAsync()).IsEqualTo("gate");
                }

                var free = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(working, 3, "free")));
                await fixture.WaitForAsync("a start in the same pool finishes while the caller transaction is open", async () =>
                    (await fixture.ReadRunOrKernelAsync(free))?.TerminalOutcome == EdgeKind.Success ? Guid.Empty : null);
                await Assert.That(await fixture.ReadRunOrKernelAsync(run)).IsNull();

                await openTx.SaveAsync("queued");
                await LockAdmissionPoolAsync(fixture, caller, openTx);
                var queued = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(working, 3, "queued")));
                await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1 AND tenant = $2 AND scope = $3 AND queue_kind = 0",
                    fixture.PhysicalPool, tenant, queued.Scope))!).IsEqualTo(1L);
                await openTx.RollbackAsync("queued");
                await fixture.WaitForAsync("the queued start finishes after the pool lock is released", async () =>
                    (await fixture.ReadRunOrKernelAsync(queued))?.TerminalOutcome == EdgeKind.Success ? Guid.Empty : null);

                var reserving = new DurableWorkflowClient(fixture.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                await AssertReservedStartWaitsAsync(fixture, caller, openTx, reserving, working, application);
                await Assert.That(await fixture.ReadRunOrKernelAsync(run)).IsNull();
                await FencedCommit.CommitOnceAsync(openTx);
                await staged.AfterCommitAsync();
            }

            var parked = (await fixture.ReadRunOrKernelAsync(run))!;
            await Assert.That(parked.NextNode).IsEqualTo("gate");
            var decided = await fixture.Coordinator.DecideApprovalAsync(
                run, parked.CursorId!.Value, new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, new HashSet<string> { RestingGrant }));
            await Assert.That(decided.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
            await fixture.WaitForAsync("the run of the caller finishes after the decision", async () =>
                (await fixture.ReadRunOrKernelAsync(run))?.TerminalOutcome == EdgeKind.Success ? Guid.Empty : null);
            await Assert.That((await fixture.ReadRunOrKernelAsync(run))!.State.GetInt32()).IsEqualTo(10);
        }
    }

    /// <summary>
    /// A live host takes back a lease that another host lost, with no restart and no new poll. Another host claims a run
    /// with a short lease and stops before it commits anything. The live host starts while that lease is still live, so
    /// its start finds nothing to take. Its timed read of the pool sees the lease of the other host and arms the pool
    /// timer for its expiry, and the sweep of that timer takes the lease back and finishes the run.
    /// </summary>
    /// <remarks>
    /// The step pump of a host with an in-process worker already sweeps expired leases on its idle ticks. The live host
    /// of this test scales its four-second lease, 25-second idle tick and one-minute heartbeat lease together.
    /// The 15-second wait ends before the first idle tick, so only the timed read can recover the lost lease.
    /// Broken control: a run that the other host holds with a lease of one hour is never taken. Kill probe: with the lease
    /// left out of the timed read, the live host never sweeps the pool again, and the wait for the first run times out.
    /// </remarks>
    [Test]
    public async Task ALiveHostTakesBackALeaseThatAnotherHostLostWithNoRestart() =>
        await RecoverLostClaimAsync(cutReply: false);

    /// <summary>
    /// The relay discards the PostgreSQL commit reply only after ReadyForQuery. A competing connection sees the
    /// original claim, cannot grant it to anyone else, and the expired owner cannot commit a second result.
    /// The same pool has a second, unexpired grant that no recovery attempt may take.
    /// </summary>
    [Test]
    public async Task LostClaimReplyIsReconciled() =>
        await RecoverLostClaimAsync(cutReply: true);

    private static async Task<WorkflowKernel.RecoveredStep> CutClaimReplyAsync(
        string connection, WaitProtocolKernel kernel, string pool, WorkflowPendingLimits pending, AllocationLimits allocation)
    {
        var database = new NpgsqlConnectionStringBuilder(connection) { Pooling = false, SslMode = SslMode.Disable };
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var cut = new DropCommitReply(Guid.NewGuid());
        var relay = cut.RelayAsync(listener, database.Host!, database.Port, timeout.Token);
        database.Host = IPAddress.Loopback.ToString();
        database.Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var proxy = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var wire = await WorkflowConnectionScope.OpenAsync(proxy, timeout.Token);
        await using var transaction = await wire.Connection.BeginTransactionAsync(timeout.Token);
        var lost = (await kernel.ClaimQueuedLeasesOnConnectionAsync(
            wire.Connection, pool, pending, allocation, 1, timeout.Token)).Single();
        cut.Arm();
        await Assert.ThrowsAsync<NpgsqlException>(() => FencedCommit.CommitOnceAsync(transaction, timeout.Token));
        await relay;
        return lost;
    }

    private static async Task RejectWrongOwnerAsync(
        WaitProtocolKernel kernel, WorkflowKernel.RecoveredStep lost, Guid leaseId, WorkflowKernel.WaitInputCode refusal)
    {
        var run = lost.Run;
        var stale = await kernel.CommitTransitionAsync(new WorkflowKernel.TransitionCommit
        {
            Run = WorkflowKernel.RunKey.From(lost.Grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
            Generation = WorkflowKernel.RunGeneration.From(run.Generation),
            Revision = WorkflowKernel.RunRevision.From(lost.Revision),
            Claim = new(WorkflowKernel.WorkId.From(lost.Grant.WorkId), WorkflowKernel.LeaseId.From(leaseId)),
            Status = "Succeeded",
            StateJson = "-1",
        }, CancellationToken.None);
        await Assert.That(stale.Code).IsEqualTo(refusal);
        await Assert.That(await kernel.ReleaseKernelSlotAsync(lost.Grant.Tenant, lost.Grant.WorkId, leaseId)).IsFalse();
        Console.WriteLine($"scope={run.Scope} revision={lost.Revision} wrong_owner={stale.Code} released=false");
    }

    /// <summary>The rival lease fails as stale while the run is live. A terminal run rejects even the original owner.</summary>
    private static async Task RejectLateClaimAsync(
        NpgsqlDataSource source, WaitProtocolKernel kernel, WorkflowKernel.RecoveredStep lost)
    {
        await RejectWrongOwnerAsync(kernel, lost, lost.Grant.Lease!.LeaseId, WorkflowKernel.WaitInputCode.Terminal);
        await using var count = source.CreateCommand("""
            SELECT (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1 AND (work_id = $2 OR scope = $3)) = 0
                AND (SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $3) = 0
                AND (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $3 AND status = 'Succeeded'
                     AND lease_id IS NULL AND lease_expires_at IS NULL) = 1
                AND (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND scope = $3 AND outcome_kind IS NULL) = 0
                AND (SELECT count(*) FROM bifrost_server.workflow_run wr
                     JOIN bifrost_server.workflow_checkpoint c ON c.run_id = wr.run_id
                     WHERE wr.tenant = $1 AND wr.scope = $3 AND c.state_envelope::text = '6') = 1
                AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_run wr
                    JOIN bifrost_server.workflow_checkpoint c ON c.run_id = wr.run_id
                    WHERE wr.tenant = $1 AND wr.scope = $3 AND c.state_envelope::text = '-1')
            """);
        PgParamBuilder.For(count.Parameters).Text(lost.Grant.Tenant).Uuid(lost.Grant.WorkId).Text(lost.Run.Scope);
        await Assert.That(await count.ExecuteScalarAsync() is true).IsTrue();
    }

    private static async Task RecoverLostClaimAsync(bool cutReply)
    {
        string schema = "krl" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var policy = new PerDeliveryTransactionPolicy();
        var handle = new WorkflowHandle<int>("kernel-resting", "work-only", 1, Schema);
        var service = RestingService();
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string documentSchema;

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            await using var callerScope = await WorkflowConnectionScope.OpenAsync(source);
            var caller = callerScope.Connection;
            await using (var callerTx = await caller.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                documentSchema = await StageRestingPairAsync(
                    service, schema, policy, principal, handle, callerTx, 3, "lost", "held");
                await FencedCommit.CommitOnceAsync(callerTx);
            }

            string pool;
            await using (var queued = source.CreateCommand("SELECT min(pool) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 0"))
            {
                PgParamBuilder.For(queued.Parameters).Text(tenant);
                pool = (string)(await queued.ExecuteScalarAsync())!;
            }

            var limits = (new WorkflowPendingLimits { Pool = 64, PerTenant = 16 }, new AllocationLimits { Pool = 128, PerTenant = 128 });
            string ordering = limits.Item2.OrderingIdentity;
            await using var claimConnectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var claimConnection = claimConnectionScope.Connection;
            double scale = TestTiming.Scale;
            var kernel = new WaitProtocolKernel(source, documentSchema, pool, TimeSpan.FromSeconds(4) * scale, ordering);
            var lost = cutReply
                ? await CutClaimReplyAsync(connection, kernel, pool, limits.Item1, limits.Item2)
                : (await kernel.ClaimQueuedLeasesOnConnectionAsync(
                    claimConnection, pool, limits.Item1, limits.Item2, 1, CancellationToken.None)).Single();
            var held = (await new WaitProtocolKernel(source, documentSchema, pool, TimeSpan.FromHours(1), ordering)
                .ClaimQueuedLeasesOnConnectionAsync(claimConnection, pool, limits.Item1, limits.Item2, 1, CancellationToken.None)).Single();

            var competitor = new WaitProtocolKernel(source, documentSchema, pool, TimeSpan.FromMinutes(1), ordering);
            var collisions = await competitor.ClaimQueuedLeasesOnConnectionAsync(
                claimConnection, pool, limits.Item1, limits.Item2, 2, CancellationToken.None);
            await Assert.That(collisions.Count).IsEqualTo(0);
            await Assert.That(lost.Grant.WorkId).IsNotEqualTo(held.Grant.WorkId);
            await RejectWrongOwnerAsync(competitor, lost, held.Grant.Lease!.LeaseId, WorkflowKernel.WaitInputCode.Stale);
            await using var live = await RestingFixtureAsync(service, schema, policy, pumpScale: scale);
            await using (var still = source.CreateCommand(
                "SELECT lease_id = $3 AND lease_expires_at > clock_timestamp() FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2"))
            {
                PgParamBuilder.For(still.Parameters)
                    .Text(tenant)
                    .Text(lost.Run.Scope)
                    .Uuid(lost.Grant.Lease!.LeaseId);
                await Assert.That(await still.ExecuteScalarAsync() is true).IsTrue();
            }

            await live.WaitForAsync("the live host takes the lost lease and finishes the run", async () =>
                await RunStatusAsync(source, tenant, lost.Run.Scope) == "Succeeded" ? Guid.Empty : null);
            await using (var attempts = source.CreateCommand(
                """
                SELECT c.state_envelope::text
                FROM bifrost_server.workflow_run AS wr
                JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
                WHERE wr.tenant = $1 AND wr.scope = $2
                """))
            {
                PgParamBuilder.For(attempts.Parameters)
                    .Text(tenant)
                    .Text(lost.Run.Scope);
                await Assert.That(await attempts.ExecuteScalarAsync()).IsEqualTo("6");
            }

            await RejectLateClaimAsync(source, kernel, lost);
            var rivalStatus = await RunStatusAsync(source, tenant, held.Run.Scope);
            await Assert.That(rivalStatus).IsEqualTo("Running");
            Console.WriteLine($"cut_reply={cutReply} scope={lost.Run.Scope} collisions={collisions.Count} rival={rivalStatus}");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A parent starts in a caller transaction that commits after the only host stopped, so the queue rows of its child are
    /// written and no host claims them. A fresh host with empty queues finds the rows at its first sweep, claims the child,
    /// runs it and finishes the parent.
    /// </summary>
    /// <remarks>
    /// Broken control: the queue row of the child of a second parent is removed, as a start that commits its run without
    /// its row would leave it. Nothing finds that child, and its parent still waits after the first parent finished.
    /// </remarks>
    [Test]
    [RecoveryCase("Queued", CountHost.Embedded)]
    public async Task AFreshHostFinishesAQueuedStartThatNoHostClaimed()
    {
        string schema = "krq" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var policy = new PerDeliveryTransactionPolicy();
        var handle = new WorkflowHandle<int>("kernel-resting", "nap-parent", 1, Schema);
        var service = RestingService();

        try
        {
            await CreatePooledAsync(schema, tenant, principal, policy, handle, service);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask CreatePooledAsync(
            string schema,
            string tenant,
            RemoteJobPrincipal principal,
            PerDeliveryTransactionPolicy policy,
            WorkflowHandle<int> handle,
            CompiledService service)
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            await using (var callerScope = await WorkflowConnectionScope.OpenAsync(source))
            await using (var callerTx = await callerScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                await using (var first = await RestingFixtureAsync(service, schema, policy))
                {
                    var client = new DurableWorkflowClient(first.Coordinator, policy, principal, JsonSerializerOptions.Web);
                    await Assert.That(await client.StageStartAsync(handle, 4, "live", callerTx) is StagedWorkflowStart<int>.Accepted).IsTrue();
                    await Assert.That(await client.StageStartAsync(handle, 4, "control", callerTx) is StagedWorkflowStart<int>.Accepted).IsTrue();
                }

                await FencedCommit.CommitOnceAsync(callerTx);
            }

            string dropped;
            await using (var drop = source.CreateCommand(
                """
                DELETE FROM bifrost_server.workflow_queue
                WHERE ctid = (SELECT ctid FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 0 ORDER BY scope LIMIT 1)
                RETURNING scope
                """))
            {
                PgParamBuilder.For(drop.Parameters).Text(tenant);
                dropped = (string)(await drop.ExecuteScalarAsync())!;
            }

            await using (var left = source.CreateCommand("SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 0"))
            {
                PgParamBuilder.For(left.Parameters).Text(tenant);
                await Assert.That((long)(await left.ExecuteScalarAsync())!).IsEqualTo(1L);
            }

            await using var second = await RestingFixtureAsync(service, schema, policy);
            await second.WaitForAsync("the fresh host claims the queued child and finishes its parent", async () =>
                await ParentsWithStatusAsync(source, tenant, "Succeeded") == 1 ? Guid.Empty : null);

            await Assert.That(await FinishedParentStateAsync(source, tenant)).IsEqualTo(4 + ((4 + 1) * 2 * 1000));
            await Assert.That(await RunStatusAsync(source, tenant, dropped)).IsNotEqualTo("Succeeded");
            await Assert.That(await ParentsWithStatusAsync(source, tenant, "Waiting")).IsEqualTo(1L);
        }
    }

    /// <summary>
    /// Each position of the one declaration has a restart case on the embedded host, or a deferral whose capability the
    /// host does not have yet. The control gives the check a position that nobody restarts, and the check must name it.
    /// </summary>
    [Test]
    public async Task EveryDurablePositionHasARestartCaseOnTheEmbeddedHost()
    {
        var assembly = typeof(WorkflowCoordinatorTests).Assembly;
        await Assert.That(RecoveryCases.Missing(RecoveryCases.Catalog(), assembly, CountHost.Embedded)).IsEmpty();
        await Assert.That(RecoveryCases.Unknown(assembly)).IsEmpty();
        string[] withAGap = [.. RecoveryCases.Catalog(), "PositionWithNoCase"];
        await Assert.That(string.Join(',', RecoveryCases.Missing(withAGap, assembly, CountHost.Embedded))).IsEqualTo("PositionWithNoCase");

        string source = Path.Combine(RepositoryRootOf(AppContext.BaseDirectory), "src", "Bifrost.Durable");
        string[] files = [.. Directory.EnumerateFiles(source, "*.cs", SearchOption.AllDirectories).Where(static path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))];
        string text = string.Concat(await Task.WhenAll(files.Select(static file => File.ReadAllTextAsync(file))));
        await Assert.That(text.Contains("RegisterWaitAsync", StringComparison.Ordinal)).IsTrue();
        foreach (var ((position, host), deferral) in RecoveryCases.Deferred.Where(static pair => pair.Key.Host == CountHost.Embedded))
        {
            await Assert.That(text.Contains(deferral.Marker, StringComparison.Ordinal)).IsFalse()
                .Because($"{position} on {host}: the host now has {deferral.Marker}, so task {deferral.Task} has landed and the position needs its restart case");
        }
    }

    /// <summary>
    /// Each binding of each position names a member that exists on its owner and, where it calls one, a function that the
    /// installed store has. The control is a duty that names a function the store does not have, which the same check must
    /// report.
    /// </summary>
    [Test]
    public async Task EachPositionBindingNamesARealMemberAndAFunctionOfTheStore()
    {
        string schema = "krb" + Guid.NewGuid().ToString("N")[..16];
        try
        {
            await using (await RestingFixtureAsync(RestingService(), schema, new PerDeliveryTransactionPolicy()))
            {
            }

            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            var duties = new List<(string Position, DurableDuty Duty)>();
            foreach (var field in typeof(WorkflowDurablePosition).GetFields(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static))
            {
                ProcessField(duties, field);
            }

            await Assert.That(duties.Count).IsEqualTo(2 * Enum.GetValues<WorkflowDurablePosition>().Length);
            await Assert.That(await DutyProblemsAsync(source, duties)).IsEmpty();
            var broken = new DurableDuty(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimQueuedLeasesAsync), "bifrost_server.claim_queued_leases_v9");
            await Assert.That(await DutyProblemsAsync(source, [("Control", broken)])).IsEquivalentTo(["Control: bifrost_server.claim_queued_leases_v9"]);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static void ProcessField(List<(string Position, DurableDuty Duty)> duties, System.Reflection.FieldInfo field)
        {
            var declared = field.GetCustomAttributes(typeof(Bifrost.Conventions.DurablePositionAttribute), false)
                .Cast<Bifrost.Conventions.DurablePositionAttribute>().Single();
            foreach (string binding in new[] { declared.Discovery!, declared.Recovery! })
            {
                var method = typeof(WorkflowPositionBindings).GetMethod(binding, System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)!;
                duties.Add((field.Name, (DurableDuty)method.Invoke(null, null)!));
            }
        }
    }

    private static async Task<List<string>> DutyProblemsAsync(NpgsqlDataSource source, IEnumerable<(string Position, DurableDuty Duty)> duties)
    {
        var problems = new List<string>();
        const System.Reflection.BindingFlags all = System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic
            | System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Static;
        foreach (var (position, duty) in duties)
        {
            if (duty.Owner.GetMember(duty.Entry, all).Length == 0)
            {
                problems.Add(position + ": " + duty.Owner.Name + "." + duty.Entry);
            }

            if (duty.Function is not { } function)
            {
                continue;
            }

            string[] parts = function.Split('.');
            await using var command = source.CreateCommand(
                "SELECT count(*) FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.proname = $2");
            PgParamBuilder.For(command.Parameters)
                .Text(parts[0])
                .Text(parts[^1]);
            if ((long)(await command.ExecuteScalarAsync())! == 0)
            {
                problems.Add(position + ": " + function);
            }
        }

        return problems;
    }

    private static string RepositoryRootOf(string start)
    {
        for (var directory = new DirectoryInfo(start); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException("No repository root above " + start);
    }

    // Stop the first host before the caller commits so no worker can take either queued start.
    private static async Task<string> StageRestingPairAsync(
        CompiledService service,
        string schema,
        PerDeliveryTransactionPolicy policy,
        RemoteJobPrincipal principal,
        WorkflowHandle<int> handle,
        NpgsqlTransaction callerTx,
        int input,
        string liveKey,
        string controlKey)
    {
        await using var first = await RestingFixtureAsync(service, schema, policy);
        var client = new DurableWorkflowClient(first.Coordinator, policy, principal, JsonSerializerOptions.Web);
        await Assert.That(await client.StageStartAsync(handle, input, liveKey, callerTx) is StagedWorkflowStart<int>.Accepted).IsTrue();
        await Assert.That(await client.StageStartAsync(handle, input, controlKey, callerTx) is StagedWorkflowStart<int>.Accepted).IsTrue();
        return first.Documents.Options.DatabaseSchemaName;
    }

    private static Task<Fixture> RestingFixtureAsync(
        CompiledService service, string schema, PerDeliveryTransactionPolicy policy, string? connectionString = null, double? pumpScale = null) =>
        Fixture.StartAsync(
            service: service,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits() with { HeartbeatLease = TimeSpan.FromMinutes(1) * (pumpScale ?? 1) },
            polling: new SupervisorPollingPolicy
            {
                Interval = pumpScale is { } scale ? TimeSpan.FromSeconds(25) * scale : TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            productionFastPath: true,
            useWorkflowKernel: true,
            connectionString: connectionString,
            configureProducer: s => s.AddSingleton<IDurableWorkflowStartPolicy>(policy),
            customBindings: RestingBinding,
            inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));

    /// <summary>Waits until the database clock passes the lease of one run, as a host that starts after the expiry sees it.</summary>
    private static async Task WaitForExpiredLeaseAsync(NpgsqlDataSource source, string tenant, string scope)
    {
        var budget = TestTiming.Deadline(TimeSpan.FromSeconds(30));
        using var deadline = new CancellationTokenSource(budget);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var command = source.CreateCommand(
                    "SELECT lease_expires_at < clock_timestamp() FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
                PgParamBuilder.For(command.Parameters)
                    .Text(tenant)
                    .Text(scope);
                return await command.ExecuteScalarAsync(token) is true;
            },
            budget,
            deadline.Token);
    }

    private static async Task<string?> RunStatusAsync(NpgsqlDataSource source, string tenant, string scope)
    {
        await using var command = source.CreateCommand("SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        return (string?)await command.ExecuteScalarAsync();
    }

    private static async Task<long> ParentsWithStatusAsync(NpgsqlDataSource source, string tenant, string status)
    {
        await using var command = source.CreateCommand(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = 'nap-parent' AND status = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(status);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task<int> FinishedParentStateAsync(NpgsqlDataSource source, string tenant)
    {
        await using var command = source.CreateCommand(
            """
            SELECT c.state_envelope::text
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
            WHERE wr.tenant = $1 AND wr.workflow_name = 'nap-parent' AND wr.status = 'Succeeded'
            """);
        PgParamBuilder.For(command.Parameters).Text(tenant);
        return int.Parse((string)(await command.ExecuteScalarAsync())!, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// <c>nap-parent</c> calls <c>nap-leaf</c>, whose first position is a sleep, so the child is inserted at a position
    /// that is not a dispatch. <c>approve-then-work</c> enters an approval at its start. <c>work-only</c> runs one job.
    /// </summary>
    private static CompiledService RestingService()
    {
        var builder = Service.Create("kernel-resting");
        var number = new Schema<int>(Schema);
        var pool = builder.Pool("logical");
        var job = builder.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var leaf = builder.Workflow("nap-leaf", 1, number)
            .Sleep("nap", TimeSpan.FromMilliseconds(20), "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "leaf-done"))
            .End("leaf-done");
        builder.Workflow("nap-parent", 1, number)
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        builder.Workflow("approve-then-work", 1, number)
            .Approval("gate", RestingGrant, "work", "closed")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done")
            .End("closed");
        builder.Workflow("work-only", 1, number)
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce));
        return ServiceCompiler.Compile(builder.Build()).Service!;
    }

    private static JsonElement RestingBinding(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id switch
        {
            "kcp.child.in" => Json(KcpChildIn(args[0].GetInt32())),
            "kcp.child.out" => Json(KcpChildOut(args[0].GetInt32(), args[1].GetInt32())),
            "durable.request" => args[0],
            "durable.reduce" => args[1],
            "durable.deadline" => context.Facts,
            _ => throw new InvalidOperationException($"Unexpected binding {binding.Id}"),
        };
}
