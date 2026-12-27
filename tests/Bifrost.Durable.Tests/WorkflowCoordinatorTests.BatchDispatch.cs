using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static readonly TimeSpan BatchLease = TimeSpan.FromMinutes(1);

    private static Task<Fixture> StartBatchFixtureAsync(AllocationLimits limits, bool batchDispatch = true,
        Func<int, Bifrost.Core.DispatchExternalWorkOptions?>? externalWork = null, bool eagerAdmission = false, CompiledService? service = null) =>
        Fixture.StartAsync(listen: true, allocationLimits: limits, pending: new() { Pool = 64, PerTenant = 64 },
            externalWork: externalWork, service: service, configureProducer: services =>
                services.AddSingleton(new DurableWorkflowOptions { BatchDispatch = batchDispatch, EnableEagerAdmission = eagerAdmission }));

    private static Task<Fixture> StartPollingFixtureAsync(bool? batchDispatch) =>
        Fixture.StartAsync(supervisedRunner: new SupervisorRunner(), supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(100), MaxOwned = 1, ScanBatch = 8 },
            configureProducer: batchDispatch is null ? null : services =>
                services.AddSingleton(new DurableWorkflowOptions { BatchDispatch = batchDispatch }));

    private static HostActivationCheck DispatcherRole() => Fixture.Check(RoleArtifacts.Requirements(Compile().Dispatcher));

    [Test]
    public async Task BatchGrantLinksEveryVisitWithItsLeaseInOneTransaction()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 8, PerTenant = 8 });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var started = new List<DispatchIntent>();
        for (int i = 0; i < 3; i++)
        {
            started.Add(await fixture.StageDispatchAsync(fixture.NewRun(), Json(i), inputs));
        }

        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 8, default)) ?? throw new InvalidOperationException("Expected non-null value.");

        await Assert.That(claims.Count).IsEqualTo(3);
        await Assert.That(claims.Select(claim => claim.Address).ToHashSet().SetEquals(started.Select(intent => intent.Address))).IsTrue();
        foreach (var claim in claims)
        {
            var visit = (await fixture.ReadVisitAsync(claim.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);
            await Assert.That(visit.Visit.WorkId).IsEqualTo(claim.WorkId);
            await Assert.That(visit.WakeAt).IsNull();
            await Assert.That(await fixture.ClaimAsync(claim.Address.Tenant, claim.WorkId)).IsNull();
        }

        var linkCommits = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(DISTINCT xmin::text) FROM bifrost_allocation.intent WHERE work_id = ANY($1)",
            claims.Select(claim => claim.WorkId).ToArray());
        await Assert.That(linkCommits).IsEqualTo(1L);
        await Assert.That(TestValue.Required(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 8, default)).Count)
            .IsEqualTo(0);

        var first = claims[0];
        var result = await fixture.Writer.CompleteAsync(first.Address, first.WorkId, first.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
    }

    [Test]
    public async Task BatchGrantTakesOnlyTheFreeCapacityAndAnOutcomePulsesInsteadOfRefilling()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 2, PerTenant = 2 });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var started = new List<DispatchIntent>();
        for (int i = 0; i < 3; i++)
        {
            started.Add(await fixture.StageDispatchAsync(fixture.NewRun(), Json(i), inputs));
        }

        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 8, default)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claims.Count).IsEqualTo(2);
        var waiting = started.Single(intent => claims.All(claim => claim.Address != intent.Address));

        var result = await fixture.Writer.CompleteAsync(claims[0].Address, claims[0].WorkId, claims[0].LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();

        var refill = TestValue.Required(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 8, default));
        await Assert.That(refill.Select(claim => claim.Address)).Contains(waiting.Address);
    }

    [Test]
    public async Task RejectedBatchRollsBackEveryGrantAndLeavesNoUnlinkedReceipt()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), inputs);
        var second = await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), inputs);

        var foreign = DispatcherRole() with { ActivationId = "another-activation" };
        await Assert.That(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [foreign], BatchLease, 4, default)).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(first)).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(second)).IsNull();

        fixture.Fault.Cut(ExecutionTransaction.Admit, "workflow-batch-link");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default));
        await Assert.That(await fixture.FindReceiptAsync(first)).IsNull();
        await Assert.That(((await fixture.ReadVisitAsync(first.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);

        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claims.Count).IsEqualTo(2);
    }

    // A per-visit grant can still serve the visit, because its only timer is a capacity retry.
    [Test]
    public async Task RecordedVisitInABatchHostWaitsWithOneTimerAtItsAdmissionDeadline()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 1, PerTenant = 1 });
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        var intent = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), Inputs(deadline));

        var visit = (await fixture.ReadVisitAsync(intent.InvocationId))!;
        await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
        await Assert.That(visit.WakeAt).IsEqualTo(intent.AdmissionDeadline);
        await Assert.That(visit.CapacityRetry).IsTrue();
        await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();

        var claim = await fixture.Dispatcher.GrantAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, default);
        await Assert.That(claim?.Address).IsEqualTo(intent.Address);
    }

    [Test]
    public async Task APoolTheBatchCannotServeKeepsThePerVisitPathInABatchHost()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 1, PerTenant = 1 }, externalWork: _ => new(TimeSpan.FromMinutes(2)));
        var intent = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));

        var visit = (await fixture.ReadVisitAsync(intent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(visit.CapacityRetry).IsFalse();
        await Assert.That(visit.WakeAt).IsNotEqualTo(intent.AdmissionDeadline);
        await Assert.That(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 8, default))
            .IsNull();
    }

    [Test]
    public async Task ABatchHostWithEagerAdmissionRecordsConcurrentVisitsWithoutAGrantInTheirTransaction()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 }, eagerAdmission: true);
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var started = await Task.WhenAll(Enumerable.Range(0, 16).Select(i => fixture.StageDispatchAsync(fixture.NewRun(), Json(i), inputs)));

        foreach (var intent in started)
        {
            var visit = (await fixture.ReadVisitAsync((intent ?? throw new InvalidOperationException("Expected non-null value.")).InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(visit.CapacityRetry).IsTrue();
            await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();
        }

        await Assert.That(((await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 16, default)) ?? throw new InvalidOperationException("Expected non-null value.")).Count)
            .IsEqualTo(4);
    }

    [Test]
    [Arguments(null, true)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    public async Task BatchDispatchFollowsSupervisorPollingUnlessTheHostSetsIt(bool? configured, bool available)
    {
        await using var fixture = await StartPollingFixtureAsync(configured);

        var visits = await fixture.Dispatcher.GrantBatchAndClaimVisitsAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default);
        await Assert.That(visits is not null).IsEqualTo(available);

        var kernelClaims = await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default);
        await Assert.That(kernelClaims).IsNull().Because("a supervised kernel pool grants each carrier separately");
    }

    [Test]
    public async Task AHostThatDoesNotPollKeepsThePerVisitPathByDefault()
    {
        await using var fixture = await Fixture.StartAsync(listen: true, allocationLimits: new() { Pool = 4, PerTenant = 4 });

        await Assert.That(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default)).IsNull();
    }

    [Test]
    public async Task BatchGrantIsUnavailableWhenTheHostTurnsItOff()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 }, batchDispatch: false);
        var intent = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));

        await Assert.That(await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, 4, default)).IsNull();
        await Assert.That(((await fixture.ReadVisitAsync(intent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).WakeAt).IsNotEqualTo(intent.AdmissionDeadline);
    }

    /// <remarks>
    /// Each success must end its run so the inbox cannot enqueue a successor while the test checks for idle.
    /// Idle sweeps skip locked rows, so polling continues until the turn is released.
    /// </remarks>
    [Test]
    public async Task AKeyTurnStaysResidentWhileActiveAndSweepsWhenIdleBeforeReSeeding()
    {
        var service = Compile(terminalFirst: true);
        HostActivationCheck[] roles = [Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher))];
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 }, service: service);
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), inputs);
        await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), inputs);
        const string turns = "SELECT count(*) FROM bifrost_allocation.workflow_key_turn WHERE pool = $1";
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(turns, fixture.PhysicalPool)).IsEqualTo(1L);

        var claims = await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, roles, BatchLease, 4, default);
        await Assert.That(claims!.Count).IsEqualTo(2);
        var emptyWhileActive = await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, roles, BatchLease, 4, default);
        await Assert.That(emptyWhileActive?.Count).IsEqualTo(0);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(turns, fixture.PhysicalPool)).IsEqualTo(1L);

        await using (var scope = fixture.OpenEffectScope())
        {
            var writer = scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
            foreach (var claim in claims)
            {
                var completed = await writer.CompleteAsync(
                    claim.Address,
                    claim.WorkId,
                    claim.LeaseId,
                    new(AllocationOutcomeKind.Succeeded),
                    new(Schema, Json(1)),
                    default);
                await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
            }
        }

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5)));
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async ct =>
            {
                var emptyAfterDrain = await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, roles, BatchLease, 4, ct);
                await Assert.That(emptyAfterDrain?.Count).IsEqualTo(0);
                return await fixture.ExecuteEffectFixtureSqlAsync(turns, fixture.PhysicalPool) is 0L;
            },
            TestTiming.Deadline(TimeSpan.FromSeconds(5)),
            timeout.Token);

        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(turns, fixture.PhysicalPool)).IsEqualTo(0L);

        await fixture.StageDispatchAsync(fixture.NewRun(), Json(2), inputs);
        await Assert.That(await fixture.ExecuteEffectFixtureSqlAsync(turns, fixture.PhysicalPool)).IsEqualTo(1L);
    }

    [Test]
    public async Task APostgresWorkDispatcherRefusesAPoolThatDurableRoutesFeed()
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 4, PerTenant = 4 }, batchDispatch: false);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(fixture.Database);
        services.AddSingleton(fixture.Services.GetRequiredService<DurableDispatchRoutes>());
        services.AddBifrostPostgresWorkDispatcher(fixture.PhysicalPool, new AllocationLimits { Pool = 4, PerTenant = 4 },
            static (_, _, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded)));
        await using var provider = services.BuildServiceProvider();

        await Assert.That(() => provider.GetRequiredKeyedService<PostgresWorkDispatcher>(fixture.PhysicalPool))
            .Throws<InvalidOperationException>();
    }
}
