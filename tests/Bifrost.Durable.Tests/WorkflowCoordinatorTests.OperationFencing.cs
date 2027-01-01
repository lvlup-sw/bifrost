using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Postgres;

using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static Task<Fixture> StartMeteredAsync(DurableDependencyQuota quota, string provider = "provider", bool optimized = false)
    {
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        return Fixture.StartAsync(service: service, productionFastPath: optimized, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits() with { CpuSlots = 2 }, allocationLimits: new() { Pool = 2, PerTenant = 2 },
            configureRoute: route => MeteredRoute(service, route, quota, provider: provider),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: (input, _, _) => ValueTask.FromResult(input));
    }

    private static async Task<OperationCall> ReserveLaunchAsync(Fixture fixture, CancellationToken token)
    {
        var claim = await StartSupervisedAsync(fixture, token: token);
        var started = await fixture.Supervisor.Operations.BeginAsync(claim, token);
        return new OperationCall(claim, (started.Launch ?? throw new InvalidOperationException("Expected non-null value.")).Request, "supplier", "send", Schema);
    }

    [Test]
    public async Task OperationLostGrantReplyTransfersOnceAndRejectsTheExpiredLease()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 0.001m });
        var first = await ReserveLaunchAsync(fixture, ct);
        var store = fixture.Supervisor.Operations;
        await using var scope = fixture.OpenEffectScope();
        var other = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().Operations;
        var decisions = await Task.WhenAll(store.AcquireAsync(first, ct), other.AcquireAsync(first, ct));
        var grant = decisions[0].Grant;
        await Assert.That(grant).IsNotEqualTo(Guid.Empty);
        await Assert.That(decisions[1].Grant).IsEqualTo(grant);
        await Assert.ThrowsAsync<UnregisteredDependencyException>(() => store.AcquireAsync(first with { Dependency = "other" }, ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.AcquireAsync(first with { Schema = "wrong" }, ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.AcquireAsync(first with
        {
            Request = first.Request with { ActivationId = "another" },
        }, ct));

        await fixture.ExpireLeaseAsync(first.Claim);
        var claim = (await fixture.Supervisor.ClaimAsync(first.Claim.Address, first.Claim.WorkId, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var takeover = first with { Claim = claim };
        await Assert.That((await other.AcquireAsync(takeover, ct)).Grant).IsEqualTo(grant);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.DispatchAsync(first, grant, ct));
        await other.DispatchAsync(takeover, grant, ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => other.DispatchAsync(takeover, grant, ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.CompleteAsync(first, grant, Json(1), ct));
        await other.CompleteAsync(takeover, grant, Json(42), ct);
        var duplicate = await store.CompleteAsync(takeover, grant, Json(42), ct);
        await Assert.That((duplicate.Result ?? throw new InvalidOperationException("Expected non-null value.")).GetInt32()).IsEqualTo(42);
        await Assert.ThrowsAsync<InvalidOperationException>(() => other.CompleteAsync(takeover, grant, Json(1), ct));
        var replay = await store.AcquireAsync(takeover, ct);
        await Assert.That(TestValue.Required(replay.Result).GetInt32()).IsEqualTo(42);
        var status = await fixture.Services.GetBifrostOperationAsync(claim.Address, first.Request.LaunchId, "send", ct);
        await Assert.That((status ?? throw new InvalidOperationException("Expected non-null value.")).Ordinal).IsEqualTo(1);
        await Assert.That(status.Holding).IsFalse();
    }

    [Test]
    public async Task OperationReplayKeepsItsPhysicalSupplierAfterSelectorReplacement()
    {
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 };
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        await using var fixture = await Fixture.StartAsync(service: service, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits(), configureRoute: route => MeteredRoute(service, route, quota),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: (input, _, _) => ValueTask.FromResult(input));
        var claim = await StartSupervisedAsync(fixture);
        var saved = (await fixture.ReadVisitAsync(claim.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
        var intent = saved.Visit.Intent;
        var route = new DurableJobRoute(service.Digest, intent.Job, fixture.PhysicalPool, saved.Route.Limits);
        var replacement = new DurableDispatchRoutes([service.Dispatcher], [MeteredRoute(service, route, quota, _ => "other")]);
        await Assert.That((replacement.CreateVisit(intent).Route.Operations ?? throw new InvalidOperationException("Expected non-null value."))["supplier"].Key).IsEqualTo("other");
        await Assert.That(TestValue.Required(replacement.CreateVisit(intent, replay: saved).Route.Operations)["supplier"].Key).IsEqualTo("provider");
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task OperationAndLaunchHostsShareLiveCapacityAndAccruedCreditThroughReplacement(bool inlineFirst)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var old = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 3, StartsPerSecond = 0.001m };
        var replacement = old with { MaximumConcurrent = 1, Burst = 8 };
        var launchQuota = inlineFirst ? replacement : old;
        var inlineQuota = inlineFirst ? old : replacement;
        var provider = "provider-" + Guid.NewGuid().ToString("N");
        await using var inline = await StartMeteredAsync(inlineQuota, provider);
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var launch = await Fixture.StartAsync(service: Compile(dependency: provider, terminalFirst: true),
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), providerSchema: inline.OwnedSchema,
            physicalPool: "another-" + Guid.NewGuid().ToString("N"),
            configureRoute: route => route with { Dependency = provider, DependencyQuota = launchQuota });
        runner.VerifyAuthority = launch.Supervisor.VerifyLaunchAuthorityAsync;
        var call = await ReserveLaunchAsync(inline, ct);
        var consumer = await StartSupervisedAsync(launch);
        var store = inline.Supervisor.Operations;
        if (inlineFirst)
        {
            var active = await store.AcquireAsync(call, ct);
            await store.DispatchAsync(call, active.Grant, ct);
            await launch.Services.ChangeBifrostDependencyQuotaAsync(provider, old, replacement, ct);
            var denied = await launch.Supervisor.AdvanceAsync(consumer, ct);
            await Assert.That(denied.Disposition).IsEqualTo(SupervisorDisposition.Throttled);
            await Assert.That(runner.StartCount).IsZero();
            await store.CompleteAsync(call, active.Grant, Json(1), ct);
            var admitted = await launch.Supervisor.AdvanceAsync(consumer, ct);
            await Assert.That(admitted.LaunchId).IsNotNull();
            await Assert.That(runner.StartCount).IsEqualTo(1);
        }
        else
        {
            var active = await launch.Supervisor.AdvanceAsync(consumer, ct);
            await inline.Services.ChangeBifrostDependencyQuotaAsync(provider, old, replacement, ct);
            var denied = await store.AcquireAsync(call, ct);
            await Assert.That(denied.Wait?.Reason).IsEqualTo("operation-capacity");
            runner.Succeed(active.LaunchId ?? throw new InvalidOperationException("Expected non-null value."), 2);
            await Assert.That((await launch.Supervisor.AdvanceAsync(consumer, ct)).Disposition)
                .IsEqualTo(SupervisorDisposition.Committed);
            var admitted = await store.AcquireAsync(call with { Step = "after-release" }, ct);
            await Assert.That(admitted.Grant).IsNotEqualTo(Guid.Empty);
        }

        var bucket = (await SqlSupervisorAndBatchStore.LoadDependencyBucketAsync(inline.Documents, provider, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(bucket.PreviousQuota).IsEqualTo(old);
        await Assert.That(bucket.Quota).IsEqualTo(replacement);
        await Assert.That(bucket.Tokens).IsGreaterThanOrEqualTo(1m);
        await Assert.That(bucket.Tokens).IsLessThan(1.1m);
    }

    /// <summary>One fresh snapshot recovers the concurrent winners and their operation bindings.</summary>
    [Test]
    public async Task MemoBatchReadsTheWinnerThatCommittedWhileItsInsertWaited()
    {
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 });
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        string scope = Guid.NewGuid().ToString("N");
        await using var blocker = await WorkflowConnectionScope.OpenAsync(fixture.Database, ct);
        await using var tx = await blocker.Connection.BeginTransactionAsync(ct);
        await using var insert = new NpgsqlCommand("""
            INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
            VALUES ('t', $1, 'ordinary', 'stored', '1')
            """, blocker.Connection, tx);
        PgParamBuilder.For(insert.Parameters).Text(scope);
        await insert.ExecuteNonQueryAsync(ct);
        await PostgresAttemptStepMemoizer.BindOperationAsync(tx, new AttemptStepKey("t", scope, "reserved"), "operation", ct);

        PostgresMemoWriteLane.MemoWriteItem[] items =
        [
            new("t", scope, "ordinary", "candidate", "2"),
            new("t", scope, "uncontended", "new", "3"),
            new("t", scope, "reserved", null, "4"),
        ];
        var results = new PostgresMemoWriteLane.MemoWriteOutcome[items.Length];
        var batch = PostgresAttemptStepMemoizer.ExecuteMemoWriteBatchAsync(fixture.Database, items, results, ct);
        await using var waiting = fixture.Database.CreateCommand(
            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))");
        PgParamBuilder.For(waiting.Parameters).Int(blocker.Connection.ProcessID);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => await waiting.ExecuteScalarAsync(token) is true,
            TimeSpan.FromSeconds(15),
            ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        await batch;

        await Assert.That(results[0]).IsEqualTo(new PostgresMemoWriteLane.MemoWriteOutcome("1", "stored", false));
        await Assert.That(results[1]).IsEqualTo(new PostgresMemoWriteLane.MemoWriteOutcome("3", "new", false));
        await Assert.That(results[2].Metered).IsTrue();
    }

    [Test]
    public async Task OperationReservedMemoCannotBePrefilledThroughOrdinaryWrites()
    {
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 });
        var call = await ReserveLaunchAsync(fixture, CancellationToken.None);
        var memoizer = fixture.Services.GetRequiredService<IAttemptStepMemoizer>();
        var key = new AttemptStepKey(call.Claim.Address.Tenant, call.Request.EffectId.ToString("N"), call.Step);
        const string legacy = "bifrost:operation-quota.v1";
        var resultKey = new AttemptStepKey(key.Tenant, key.EffectScope + "/operation.v1", key.StepKey);
        await memoizer.StoreIfAbsentAsync(resultKey, Json(5), legacy);
        var store = fixture.Supervisor.Operations;
        var decision = await store.AcquireAsync(call, default);
        await Assert.That(decision.Result).IsNull();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await memoizer.TryReadAsync(key));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await memoizer.StoreIfAbsentAsync(key, Json(4), legacy));
        await store.DispatchAsync(call, decision.Grant, default);
        var supplied = System.Text.Json.JsonElement.Parse("""{"x":1,"x":2}""");
        await store.CompleteAsync(call, decision.Grant, supplied, default);
        var retry = await store.CompleteAsync(call, decision.Grant, supplied, default);
        await Assert.That(retry.Result?.GetProperty("x").GetInt32()).IsEqualTo(2);
        await Assert.That((await memoizer.TryReadAsync(resultKey, legacy))?.GetInt32()).IsEqualTo(5);
    }
}
