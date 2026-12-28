using System.Collections.Concurrent;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

// W1 (#463): the supervised step path keeps every budget limit exact without the pool lock and without repeated round trips.
public sealed partial class WorkflowCoordinatorTests
{
    // After the launches commit, slots and permits return, and the spend allowance keeps each launch's confirmed spend of 1.
    // Twelve advances run at once across four supervisors, and each can hold two connections.
    [Test]
    public async Task ConcurrentReservationsFromSharingSupervisorsNeverExceedTheCpuSlots()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = BudgetLimits(cpu: 3, providers: 12, spendLimit: 1_000, launchSpend: 1);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 12, PerTenant = 12 },
            connectionString: TestDatabases.WithMinimumPoolSize(Environment.GetEnvironmentVariable(ConnectionVariable)!, 32));
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claims = new List<SupervisedClaim>();
        for (int i = 0; i < 12; i++)
        {
            claims.Add(await StartSupervisedAsync(fixture));
        }

        AttemptSupervisor[] supervisors = [fixture.Supervisor, .. Enumerable.Range(0, 3).Select(_ => fixture.NewSupervisor(runner, limits))];
        var results = await Task.WhenAll(claims.Select((claim, i) => Task.Run(() => supervisors[i % 4].AdvanceAsync(claim))));
        await Assert.That(claims.Count).IsEqualTo(results.Length);
        var launched = Enumerable.Range(0, claims.Count).Select(i => (First: claims[i], Second: results[i])).Where(pair => pair.Second.LaunchId is not null).ToList();
        await Assert.That(launched.Count).IsEqualTo(3);
        await Assert.That(results.Count(result => result.Disposition == SupervisorDisposition.Throttled)).IsEqualTo(9);
        await Assert.That(runner.StartCount).IsEqualTo(3);
        var held = await ReadBudgetAsync(fixture, limits);
        await Assert.That((held.Cpu, held.Providers, held.Waits, held.Spend)).IsEqualTo((3, 3, 0, 3L));

        foreach (var (claim, result) in launched)
        {
            runner.Succeed(result.LaunchId!.Value, 27);
            await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        }

        var released = await ReadBudgetAsync(fixture, limits);
        await Assert.That((released.Cpu, released.Providers, released.Waits, released.Spend)).IsEqualTo((0, 0, 0, 3L));
    }

    [Test]
    public async Task AReservationPastTheSpendLimitIsThrottledAndLeavesTheCountersUnchanged()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = BudgetLimits(cpu: 4, providers: 4, spendLimit: 6, launchSpend: 3);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 3, PerTenant = 3 });
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var second = await StartSupervisedAsync(fixture);
        var third = await StartSupervisedAsync(fixture);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(first)).LaunchId).IsNotNull();
        await Assert.That((await fixture.Supervisor.AdvanceAsync(second)).LaunchId).IsNotNull();
        var before = await ReadBudgetAsync(fixture, limits);

        var refused = await fixture.Supervisor.AdvanceAsync(third);

        await Assert.That(refused.Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await ReadBudgetAsync(fixture, limits)).IsEqualTo(before);
        await Assert.That((before.Cpu, before.Providers, before.Spend)).IsEqualTo((2, 2, 6L));
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    [Test]
    public async Task ReservingAndClosingALaunchTakesNoPoolBudgetLock()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = BudgetLimits(cpu: 2, providers: 2, spendLimit: 10, launchSpend: 1);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        await using var holderScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var holder = holderScope.Connection;
        await using (var hold = new Npgsql.NpgsqlCommand("SELECT pg_advisory_lock(hashtextextended($1, 76331))", holder))
        {
            PgParamBuilder.For(hold.Parameters).Text(limits.Budget);
            await hold.ExecuteNonQueryAsync();
        }

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, timeout.Token)).LaunchId!.Value;
        runner.Succeed(launch, 27);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim, timeout.Token)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var released = await ReadBudgetAsync(fixture, limits);
        await Assert.That((released.Cpu, released.Providers, released.Spend)).IsEqualTo((0, 0, 1L));
    }

    [Test]
    public async Task AnIdleSweepOpensNoTransaction()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var counter = new TransactionCounter();
        var limits = BudgetLimits(cpu: 8, providers: 8, spendLimit: 100, launchSpend: 1);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new() { Pool = 8, PerTenant = 8 }, transactionObserver: counter);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var launches = new HashSet<string>();
        for (int i = 0; i < 8; i++)
        {
            var claim = await StartSupervisedAsync(fixture);
            launches.Add((await fixture.Supervisor.AdvanceAsync(claim)).LaunchId!.Value.ToString("N"));
        }

        int before = counter.Begun.Count;
        await Assert.That(await fixture.Supervisor.SweepRetiredAsync(8)).IsZero();
        await Assert.That(counter.Begun.Skip(before).Count(checkpoint => launches.Contains(checkpoint.InvocationId))).IsZero();
        await Assert.That(runner.Received.Count(entry => entry.Call == "retire")).IsZero();
    }

    // A fresh start costs two transactions for its invocation: the begin transaction and the runner's own authority check at
    // acceptance. There is no clock or supervisor pre-check.
    [Test]
    public async Task AFreshLaunchStartsWithoutClockOrSupervisorAuthorityTransactions()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var counter = new TransactionCounter();
        var limits = BudgetLimits(cpu: 2, providers: 2, spendLimit: 10, launchSpend: 1);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, transactionObserver: counter);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var invocation = claim.Address.InvocationId.ToString("N");
        int before = counter.Begun.Count;

        var started = await fixture.Supervisor.AdvanceAsync(claim);

        await Assert.That(started.LaunchId).IsNotNull();
        await Assert.That(runner.StartCount).IsEqualTo(1);
        await Assert.That(counter.Begun.Skip(before).Count(checkpoint => checkpoint.InvocationId == invocation)).IsEqualTo(2);
        await Assert.That(runner.Received.Where(entry => entry.Call is "lookup" or "start").All(entry => entry.Launch.ReservedHere)).IsTrue();

        before = counter.Begun.Count;
        runner.Succeed(started.LaunchId!.Value, 27);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(runner.Received.Last(entry => entry.Call == "lookup").Launch.ReservedHere).IsFalse();
    }

    [Test]
    public async Task AFreshLaunchWhoseLeaseIsTakenOverIsRefusedAtStart()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = BudgetLimits(cpu: 2, providers: 2, spendLimit: 10, launchSpend: 1);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var replacement = fixture.NewSupervisor(runner, limits);
        SupervisedClaim? takeover = null;
        runner.Interpose = async (call, _, _) =>
        {
            if (call != "start" || takeover is not null)
            {
                return;
            }

            await fixture.ExpireLeaseAsync(claim);
            takeover = await replacement.ClaimAsync(claim.Address, claim.WorkId);
        };

        var result = await supervisor.AdvanceAsync(claim);

        await Assert.That(takeover).IsNotNull();
        await Assert.That(result.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(runner.StartCount).IsZero();
        runner.Interpose = null;
        await Assert.That((await replacement.AdvanceAsync(takeover!)).LaunchId).IsEqualTo(result.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(1);
    }

    [Test]
    public async Task InProcessLookupOfAFreshLaunchSkipsTheStoredOutputButARestartRestoresIt()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        int runs = 0;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref runs);
                return ValueTask.FromResult(27);
            });
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
        var request = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launch, ct))!.Request;
        await fixture.WaitForAsync("stored in-process output", async () =>
            (await SqlSupervisorAndBatchStore.LoadLaunchOutputAsync(fixture.Documents, launch, ct))?.Id);

        await using var scope = fixture.OpenEffectScope();
        using var restarted = new InProcessWorkerLauncher(scope.ServiceProvider.GetRequiredService<DurableWorkerHandlers>(),
            scope.ServiceProvider.GetRequiredService<IServiceScopeFactory>(), fixture.Documents);
        var fresh = new IsolatedWorkerLaunch(request) { ReservedHere = true };
        await Assert.That((await restarted.LookupAsync(fresh, ct)).State).IsEqualTo(IsolatedWorkerState.Missing);
        var restored = await restarted.LookupAsync(new IsolatedWorkerLaunch(request), ct);
        await Assert.That(restored.State).IsEqualTo(IsolatedWorkerState.Succeeded);
        await Assert.That(restored.Result.GetInt32()).IsEqualTo(27);
        await Assert.That(Volatile.Read(ref runs)).IsEqualTo(1);
    }

    private static SupervisorLimits BudgetLimits(int cpu, int providers, long spendLimit, long launchSpend) =>
        new()
        {
            Budget = "w1-" + Guid.NewGuid().ToString("N"), CpuSlots = cpu, ProviderPermits = providers, SpendLimit = spendLimit,
            LaunchSpend = launchSpend, WaitSlots = 1, ExternalWait = TimeSpan.FromSeconds(15), HeartbeatLease = TimeSpan.FromMinutes(1),
            ExecutionTimeout = TimeSpan.FromMinutes(1),
        };

    private static async Task<WorkflowSupervisorBudget> ReadBudgetAsync(Fixture fixture, SupervisorLimits limits) =>
        (await SqlSupervisorAndBatchStore.LoadBudgetAsync(fixture.Documents, limits.Budget))!;

    private sealed class TransactionCounter : ITransactionObserver
    {
        public ConcurrentQueue<TransactionCheckpoint> Begun { get; } = new();

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (checkpoint.Moment == TransactionMoment.BeforeBegin)
            {
                this.Begun.Enqueue(checkpoint);
            }

            return ValueTask.CompletedTask;
        }
    }
}
