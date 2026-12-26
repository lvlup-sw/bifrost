using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

/// <summary>A due supervised retry starts only when its tenant has a free place.</summary>
public sealed partial class WorkflowCoordinatorTests
{
    private static readonly AllocationLimits OnePlacePerTenant = new() { Pool = 4, PerTenant = 1 };

    /// <summary>
    /// A parked retry lets a second step of the tenant start. When the retry comes due it waits for that step, spends no
    /// attempt, and holds the tenant's next place so that a new visit does not take it.
    /// </summary>
    [Test]
    public async Task DueRetryWaitsForItsTenantPlaceAndTakesTheNextOne()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        int invocations = 0;
        int failing = 1;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            service: Compile(supervisedRetry: true, terminalFirst: true, retryDelay: TimeSpan.FromMinutes(5)),
            effectPlan: new FixtureRerunEffectPlan(), allocationLimits: OnePlacePerTenant,
            inProcessWorker: (input, _, _) =>
            {
                Interlocked.Increment(ref invocations);
                return Volatile.Read(ref failing) == 1
                    ? throw new InvalidOperationException("provider unavailable")
                    : ValueTask.FromResult(input);
            });
        var parked = await StartSupervisedAsync(fixture);
        var firstLaunch = (await fixture.Supervisor.AdvanceAsync(parked, ct)).LaunchId!.Value;
        await Assert.That((await ReadClosedRetryAsync(fixture, parked, firstLaunch, ct)).RetryAt).IsNotNull();

        await Assert.That(await RetryMarkAsync(fixture, parked, ct)).IsNotNull();
        var other = await StartSupervisedAsync(fixture);
        await MakeRetryDueAsync(fixture, firstLaunch, ct);

        await Assert.That((await fixture.Supervisor.AdvanceAsync(parked, ct)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await LaunchCountAsync(fixture, parked, ct)).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref invocations)).IsEqualTo(1);
        await Assert.That(await RetryMarkAsync(fixture, parked, ct)).IsNotNull();

        Volatile.Write(ref failing, 0);
        await fixture.Supervisor.AdvanceAsync(other, ct);
        await Assert.That(await AdvanceUntilSettledAsync(fixture, other, ct)).IsEqualTo(SupervisorDisposition.Committed);

        var late = (await fixture.StageDispatchAsync(fixture.NewRun("tenant-test"), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), actor: "supervisor-test"))!;
        var refused = await fixture.Dispatcher.DispatchNextAsync(new(late.Address), null, ct);
        await Assert.That(refused.Receipt).IsNull();
        await Assert.That((await fixture.ReadVisitAsync(late.InvocationId))?.Visit.WorkId).IsNull();

        var retried = await fixture.Supervisor.AdvanceAsync(parked, ct);
        await Assert.That(retried.LaunchId).IsNotEqualTo(firstLaunch);
        await Assert.That(await AdvanceUntilSettledAsync(fixture, parked, ct)).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(await LaunchCountAsync(fixture, parked, ct)).IsEqualTo(2);
    }

    /// <summary>Two due retries of a tenant with one place start one after another in due-time order.</summary>
    [Test]
    public async Task DueRetriesOfOneTenantStartInTurnAndNeverBlockEachOther()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        int failures = 2;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            service: Compile(supervisedRetry: true, terminalFirst: true, retryDelay: TimeSpan.FromMinutes(5)),
            effectPlan: new FixtureRerunEffectPlan(), allocationLimits: OnePlacePerTenant,
            inProcessWorker: (input, _, _) => Interlocked.Decrement(ref failures) >= 0
                ? throw new InvalidOperationException("provider unavailable")
                : ValueTask.FromResult(input));
        var first = await StartSupervisedAsync(fixture);
        var firstLaunch = (await fixture.Supervisor.AdvanceAsync(first, ct)).LaunchId!.Value;
        await ReadClosedRetryAsync(fixture, first, firstLaunch, ct);
        var second = await StartSupervisedAsync(fixture);
        var secondLaunch = (await fixture.Supervisor.AdvanceAsync(second, ct)).LaunchId!.Value;
        await ReadClosedRetryAsync(fixture, second, secondLaunch, ct);
        await MakeRetryDueAsync(fixture, firstLaunch, ct, TimeSpan.FromSeconds(-2));
        await MakeRetryDueAsync(fixture, secondLaunch, ct, TimeSpan.FromSeconds(-1));

        await Assert.That((await fixture.Supervisor.AdvanceAsync(second, ct)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        var retried = await fixture.Supervisor.AdvanceAsync(first, ct);
        await Assert.That(retried.LaunchId).IsNotEqualTo(firstLaunch);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(second, ct)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await AdvanceUntilSettledAsync(fixture, first, ct)).IsEqualTo(SupervisorDisposition.Committed);

        await Assert.That((await fixture.Supervisor.AdvanceAsync(second, ct)).LaunchId).IsNotEqualTo(secondLaunch);
        await Assert.That(await AdvanceUntilSettledAsync(fixture, second, ct)).IsEqualTo(SupervisorDisposition.Committed);
    }

    /// <summary>A due retry whose tenant has a free place launches at once.</summary>
    [Test]
    public async Task DueRetryWithAFreePlaceLaunches()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int failing = 1;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            service: Compile(supervisedRetry: true, terminalFirst: true, retryDelay: TimeSpan.FromMinutes(5)),
            effectPlan: new FixtureRerunEffectPlan(), allocationLimits: OnePlacePerTenant,
            inProcessWorker: (input, _, _) => Interlocked.Exchange(ref failing, 0) == 1
                ? throw new InvalidOperationException("provider unavailable")
                : ValueTask.FromResult(input));
        var claim = await StartSupervisedAsync(fixture);
        var firstLaunch = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
        await ReadClosedRetryAsync(fixture, claim, firstLaunch, ct);
        await MakeRetryDueAsync(fixture, firstLaunch, ct);

        var retried = await fixture.Supervisor.AdvanceAsync(claim, ct);

        await Assert.That(retried.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(retried.LaunchId).IsNotEqualTo(firstLaunch);
        await Assert.That(await AdvanceUntilSettledAsync(fixture, claim, ct)).IsEqualTo(SupervisorDisposition.Committed);
    }

    /// <summary>
    /// On a relaxed-priority pool with PerTenant = 1, a due supervised retry serializes its place check and retry-mark
    /// clear with relaxed shard grants so a second scope of the same tenant cannot slip in concurrently.
    /// </summary>
    [Test]
    public async Task DueRetrySerializesWithRelaxedGrantOfSameTenant()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        int failing = 1;
        var relaxedOnePerTenant = new AllocationLimits { Pool = 4, PerTenant = 1, RelaxedPriority = new(4, 4) };
        var relaxedService = Compile(supervisedRetry: true, terminalFirst: true, relaxed: true, retryDelay: TimeSpan.FromMinutes(5));
        var role = Fixture.Check(RoleArtifacts.Requirements(relaxedService.Dispatcher));
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            service: relaxedService,
            effectPlan: new FixtureRerunEffectPlan(), allocationLimits: relaxedOnePerTenant,
            inProcessWorker: (input, _, _) => Interlocked.Exchange(ref failing, 0) == 1
                ? throw new InvalidOperationException("provider unavailable")
                : ValueTask.FromResult(input));

        var parked = await StartSupervisedAsync(fixture);
        var topology = relaxedOnePerTenant.RelaxedPriority!.Bind();
        await using (var ensure = fixture.Database.CreateCommand(PostgresAllocator.EnsurePoolShardsSql))
        {
            ensure.Parameters.AddWithValue(fixture.PhysicalPool);
            ensure.Parameters.AddWithValue(1);
            ensure.Parameters.AddWithValue(relaxedOnePerTenant.Pool);
            ensure.Parameters.AddWithValue(relaxedOnePerTenant.PerTenant);
            ensure.Parameters.AddWithValue(0);
            ensure.Parameters.AddWithValue(0);
            ensure.Parameters.AddWithValue(relaxedOnePerTenant.OrderingIdentity);
            ensure.Parameters.AddWithValue(RelaxedDispatchTopology.AlgorithmVersion);
            ensure.Parameters.AddWithValue(topology.SizingInput);
            ensure.Parameters.AddWithValue(topology.ExplicitSizing);
            ensure.Parameters.AddWithValue(topology.StripeCount);
            await ensure.ExecuteNonQueryAsync(ct);
        }

        var firstLaunch = (await fixture.Supervisor.AdvanceAsync(parked, ct)).LaunchId!.Value;
        await Assert.That((await ReadClosedRetryAsync(fixture, parked, firstLaunch, ct)).RetryAt).IsNotNull();
        await MakeRetryDueAsync(fixture, firstLaunch, ct);

        var competing = (await fixture.StageDispatchAsync(fixture.NewRun("tenant-test"), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), actor: "supervisor-test"))!;

        var (reached, release) = fixture.Fault.Hold(ExecutionTransaction.Admit, "supervisor-launch-reserved");
        var retryTask = fixture.Supervisor.AdvanceAsync(parked, ct);
        await reached.WaitAsync(ct);

        var grantPid = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var grantTask = Task.Run(async () =>
        {
            await using var grantConn = await fixture.Database.OpenConnectionAsync(ct);
            grantPid.TrySetResult(grantConn.ProcessID);
            await using var grant = new Npgsql.NpgsqlCommand(PostgresAllocator.GrantRelaxedShardSql, grantConn);
            grant.Parameters.AddWithValue(fixture.PhysicalPool);
            grant.Parameters.AddWithValue(0);
            grant.Parameters.AddWithValue(4);
            grant.Parameters.AddWithValue(0);
            grant.Parameters.AddWithValue(TimeSpan.FromHours(1));
            grant.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Interval, DBNull.Value);
            grant.Parameters.AddWithValue(true);
            grant.Parameters.AddWithValue(BatchLease);
            int rows = 0;
            await using var reader = await grant.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows++;
            }

            return rows;
        }, ct);
        try
        {
            int pid = await grantPid.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
            using var waitDeadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            waitDeadline.CancelAfter(TimeSpan.FromSeconds(5));
            bool blocked = false;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await using var lockCheck = fixture.Database.CreateCommand(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)");
                    lockCheck.Parameters.AddWithValue(pid);
                    if (await lockCheck.ExecuteScalarAsync(token) is true)
                    {
                        blocked = true;
                        return true;
                    }

                    return false;
                },
                TimeSpan.FromSeconds(5),
                waitDeadline.Token);

            await Assert.That(blocked).IsTrue();
            await Assert.That(grantTask.IsCompleted).IsFalse();
        }
        finally
        {
            release();
            await retryTask;
        }

        var retried = await retryTask;
        var grantedCount = await grantTask;

        await Assert.That(retried.LaunchId).IsNotEqualTo(firstLaunch);
        await Assert.That(grantedCount).IsEqualTo(0);
        await Assert.That((await fixture.ReadVisitAsync(competing.InvocationId))?.Visit.WorkId).IsNull();

        await using var cmd = fixture.Database.CreateCommand(
            "SELECT coalesce(sum(active_count), 0)::integer FROM bifrost_allocation.pool_shard_key WHERE pool = $1 AND tenant = $2");
        cmd.Parameters.AddWithValue(fixture.PhysicalPool);
        cmd.Parameters.AddWithValue("tenant-test");
        var activeCount = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
        await Assert.That(activeCount).IsEqualTo(1);

        await Assert.That(await AdvanceUntilSettledAsync(fixture, parked, ct)).IsEqualTo(SupervisorDisposition.Committed);
    }

    private static async Task<WorkflowSupervisorLaunch> ReadClosedRetryAsync(
        Fixture fixture, SupervisedClaim claim, Guid launchId, CancellationToken ct)
    {
        WorkflowSupervisorLaunch? closed = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await fixture.Supervisor.AdvanceAsync(claim, token);
                var launch = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launchId, token))!;
                if (launch.Phase == SupervisorLaunchPhase.Closed)
                {
                    closed = launch;
                    return true;
                }

                return false;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return closed!;
    }

    private static async Task MakeRetryDueAsync(Fixture fixture, Guid launchId, CancellationToken ct, TimeSpan? ago = null)
    {
        var launch = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launchId, ct))!;
        var due = DateTimeOffset.UtcNow + (ago ?? TimeSpan.FromSeconds(-1));
        await SqlSupervisorAndBatchStore.StoreLaunchAsync(fixture.Documents, launch with { RetryAt = due }, ct);
        await using var command = fixture.Database.CreateCommand(
            "UPDATE bifrost_allocation.intent SET supervisor_retry_at = $3 WHERE tenant = $1 AND work_id = $2");
        command.Parameters.AddWithValue(launch.Request.Address.Tenant);
        command.Parameters.AddWithValue(launch.WorkId);
        command.Parameters.AddWithValue(due);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task<int> LaunchCountAsync(Fixture fixture, SupervisedClaim claim, CancellationToken ct) =>
        SqlSupervisorAndBatchStore.CountLaunchesForWorkAsync(fixture.Documents, claim.WorkId, ct);

    private static async Task<object?> RetryMarkAsync(Fixture fixture, SupervisedClaim claim, CancellationToken ct)
    {
        await using var command = fixture.Database.CreateCommand(
            "SELECT supervisor_retry_at FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2");
        command.Parameters.AddWithValue(claim.Address.Tenant);
        command.Parameters.AddWithValue(claim.WorkId);
        var value = await command.ExecuteScalarAsync(ct);
        return value is DBNull ? null : value;
    }

    private static async Task<SupervisorDisposition> AdvanceUntilSettledAsync(Fixture fixture, SupervisedClaim claim, CancellationToken ct)
    {
        var disposition = SupervisorDisposition.Waiting;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                disposition = (await fixture.Supervisor.AdvanceAsync(claim, token)).Disposition;
                return disposition != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromMinutes(1),
            ct);

        return disposition;
    }
}
