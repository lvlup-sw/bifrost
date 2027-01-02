using System.Data;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable;
using Bifrost.Postgres;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>The bounded amount of admitted work one trusted dispatcher inspects and owns.</summary>
public sealed record SupervisorPollingPolicy
{
    /// <summary>The interval between ticks. At least 10 milliseconds.</summary>
    public required TimeSpan Interval
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(10), nameof(Interval));
            field = value;
        }
    }

    /// <summary>The maximum number of concurrent leases this process tries to maintain, from 1 to 1000.</summary>
    public required int MaxOwned { get; init => field = InRange(value); }

    /// <summary>The maximum number of eligible allocation rows a tick reads, from <see cref="MaxOwned"/> to 1000.</summary>
    public required int ScanBatch { get; init => field = InRange(value); }

    internal SupervisorPollingPolicy Validated()
    {
        if (ScanBatch < MaxOwned)
        {
            throw new ArgumentOutOfRangeException(nameof(ScanBatch), ScanBatch, "ScanBatch cannot be less than MaxOwned.");
        }

        return this;
    }

    private static int InRange(int value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(value, 1, name);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 1000, name);
        return value;
    }
}

internal sealed partial class SupervisorPollingService(
    IServiceScopeFactory scopes, SupervisorPollingPolicy policy, IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock, ILogger<SupervisorPollingService> logger, Hosting.DurableWorkerDrain? drain = null,
    Hosting.SupervisorProgress? progress = null) : BackgroundService
{
    internal static readonly int AdvanceBatchSize = Math.Clamp(Environment.ProcessorCount, 4, 16);
    private readonly HostActivationCheck[] roles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly Dictionary<Guid, (SupervisedClaim Lease, string Pool)> claims = [];
    private static readonly TimeSpan InProcessStopWait = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan IdleRetiredSweepInterval = TimeSpan.FromSeconds(5);
    private Guid after;
    private long lastIdleRetiredSweepTicks;
    private bool idleRetiredSweepClean;
    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // A fault must never end the supervisor: the host would stop, or keep running without supervision.
    // A worker or callback can outlive the poll that launched it.
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(policy.Interval, clock);
        using var ownershipHolder = new DrainOwnershipHolder(drain);
        do
        {
            if (await this.RunPollCycleAsync(ownershipHolder, stoppingToken))
            {
                return;
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    private async Task<bool> RunPollCycleAsync(DrainOwnershipHolder ownershipHolder, CancellationToken stoppingToken)
    {
        try
        {
            using var maintenance = drain?.TryBeginMaintenance();
            if (drain is not null && maintenance is null)
            {
                return false;
            }

            await this.RunSyncedTickAsync(ownershipHolder, stoppingToken);
            progress?.Completed();
            if (drain is not { Stopping.IsCancellationRequested: true } || this.claims.Count != 0)
            {
                return false;
            }

            this.drained.TrySetResult();
            return true;
        }
        catch (WorkflowCommitUncertainException error)
        {
            LogPollFailure(logger, error);
        }
        catch (NpgsqlException error) when (error.IsTransient)
        {
            LogPollFailure(logger, error);
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested)
        {
            LogTickFailure(logger, error);
        }

        return false;
    }

    private async Task RunSyncedTickAsync(DrainOwnershipHolder ownershipHolder, CancellationToken stoppingToken)
    {
        using var sync = new TickOwnershipSyncScope(this, ownershipHolder);
        await this.TickAsync(stoppingToken);
    }

    // A graceful stop gives the owned claims back, so another replica reclaims them on its next poll instead of after the
    // heartbeat lease. A failed release only delays the reclaim, so it never fails the stop.
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        if (drain is not null)
        {
            await this.WaitForDrainAsync(drain, cancellationToken);
        }

        await base.StopAsync(cancellationToken);
        if (this.ExecuteTask is not { IsCompleted: true } || this.claims.Count == 0)
        {
            return;
        }

        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var owned = this.claims.Values.Select(item => item.Lease).ToArray();
            this.claims.Clear();
            if (await GiveBackAsync(scope.ServiceProvider, owned, InProcessStopWait, cancellationToken) is { } released)
            {
                LogClaimsReleased(logger, released);
            }
            else
            {
                LogClaimsKept(logger, owned.Length);
            }
        }
        catch (Exception error)
        {
            LogReleaseFailure(logger, error);
        }
    }

    private async Task WaitForDrainAsync(Hosting.DurableWorkerDrain activeDrain, CancellationToken cancellationToken)
    {
        activeDrain.BeginDrain();
        using var stop = DeadlineScope.Link(cancellationToken, activeDrain.Cutoff);
        try
        {
            await this.drained.Task.WaitAsync(stop.Token);
        }
        catch (OperationCanceledException) when (stop.Token.IsCancellationRequested)
        {
        }
    }

    // In-process launches end first. While one still runs, every lease is kept and lapses as after a crash, so no other
    // replica starts a second copy beside it. Returns the number of leases expired, or null when they are kept.
    internal static async Task<int?> GiveBackAsync(IServiceProvider services, IReadOnlyCollection<SupervisedClaim> claims,
        TimeSpan inProcessWait, CancellationToken cancellationToken)
    {
        if (services.GetService<InProcessWorkerLauncher>() is { } inProcess)
        {
            bool stopped = await DeadlineScope.ExecuteAsync(inProcess, inProcessWait, cancellationToken,
                static (owner, token) => new ValueTask<bool>(owner.ShutdownAsync(token)));
            if (!stopped)
            {
                return null;
            }
        }

        return claims.Count == 0 ? 0
            : await PostgresAllocator.ExpireOwnedLeasesAsync(DurableWorkflowRegistration.DataSource(services), claims, cancellationToken);
    }

    // The allocator row remains eligible when its independent recovery scope is cleared.
    // A throttled contender yields its polling slot so a due launch can release the permit.
    // Each claim advances on its own: a slow or failing claim holds one of the parallel slots and never delays the lease
    // renewal of the others, because every launcher call is bounded below half the heartbeat lease. Results are applied
    // after the loop, so the owned-claim table is only touched by the poll loop itself.
    // The retirement sweep runs before the direct-only return, so launches left from a supervised configuration still close.
    private async Task TickAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var provider = scope.ServiceProvider;
        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var routes = provider.GetRequiredService<DurableDispatchRoutes>();
        bool directActive = provider.GetService<DirectStepExecutionActive>() is not null
            && provider.GetService<IStepExecutor>() is not null;
        var pools = directActive
            ? SelectSupervisedPools(routes.ResolvePoolOwners(
                graphs,
                provider.GetService<IsolatedWorkerLaunchers>(),
                provider.GetService<RecoveryRuntimeSession>() is not null,
                provider.GetService<Bifrost.Execution.Continuation.WorkflowActivationCatalog>(),
                DurableDispatchRoutes.HasCustomWorkerEffectReconcilerInScope(provider),
                DurableDispatchRoutes.IsKernelTimedRetriesEnabled(provider)))
            : routes.PoolsFor(graphs);
        var supervisor = provider.GetRequiredService<AttemptSupervisor>();
        if (directActive && pools.Length == 0 && this.claims.Count == 0)
        {
            if (this.idleRetiredSweepClean && clock.GetElapsedTime(this.lastIdleRetiredSweepTicks) < IdleRetiredSweepInterval)
            {
                return;
            }

            int swept = await supervisor.SweepRetiredAsync(policy.ScanBatch, cancellationToken);
            this.idleRetiredSweepClean = swept == 0;
            this.lastIdleRetiredSweepTicks = clock.GetTimestamp();
            return;
        }

        this.idleRetiredSweepClean = false;
        await supervisor.SweepRetiredAsync(policy.ScanBatch, cancellationToken);

        var owned = this.claims.Values.ToArray();
        var duration = provider.GetRequiredService<SupervisorLimits>().HeartbeatLease;
        var targets = await this.ReadOwnedTargetsAsync(provider, owned, cancellationToken);

        var batch = new ClaimBatch(this, owned, targets, duration, pools, logger, cancellationToken);
        await Parallel.ForEachAsync(owned,
            new ParallelOptions { MaxDegreeOfParallelism = AdvanceBatchSize, CancellationToken = cancellationToken },
            batch.AdvanceAsync);
        foreach (var result in batch.Results)
        {
            if (result.Release) this.claims.Remove(result.Previous.WorkId);
            if (result.Next is { } next) this.claims[next.WorkId] = (next, result.Pool);
        }

        if (drain is { IsAccepting: false } || this.claims.Count >= policy.MaxOwned || pools.Length == 0)
        {
            return;
        }

        var remaining = await this.ReadRemainingCapacityAsync(provider, pools, cancellationToken);
        var available = AvailablePools(pools, remaining);
        if (available.Length == 0)
        {
            return;
        }

        if (provider.GetService<EmbeddedWorkflowKernelService>() is { IsReady: true } kernelService)
        {
            await kernelService.DrainSupervisedPoolsIfDueAsync(available, cancellationToken);
        }

        var candidates = await this.ReadAsync(provider, available, cancellationToken);
        if (candidates.Count == 0)
        {
            this.after = Guid.Empty;
        }

        foreach (var candidate in candidates)
        {
            this.after = candidate.WorkId;
            if (await this.TryClaimCandidateAsync(supervisor, candidate, remaining, cancellationToken))
            {
                break;
            }
        }

        var dispatcher = provider.GetRequiredService<DurableDispatcher>();
        var leaseDuration = provider.GetRequiredService<SupervisorLimits>().HeartbeatLease;
        foreach (string pool in available)
        {
            int slots = Math.Min(policy.MaxOwned - this.claims.Count, remaining.GetValueOrDefault(pool, policy.MaxOwned));
            await this.FillPoolSlotsAsync(dispatcher, pool, leaseDuration, slots, cancellationToken);
        }
    }

    private static string[] AvailablePools(string[] pools, Dictionary<string, int> remaining)
    {
        var available = new List<string>(pools.Length);
        foreach (var pool in pools)
        {
            if (remaining.GetValueOrDefault(pool, 1) > 0)
            {
                available.Add(pool);
            }
        }

        return available.Count == pools.Length ? pools : [.. available];
    }

    private sealed class ClaimBatch(
        SupervisorPollingService owner, (SupervisedClaim Lease, string Pool)[] owned, Dictionary<string, int> targets,
        TimeSpan duration, string[] pools, ILogger<SupervisorPollingService> logger, CancellationToken cancellationToken)
    {
        internal System.Collections.Concurrent.ConcurrentQueue<(SupervisedClaim Previous, string Pool, bool Release, SupervisedClaim? Next)> Results { get; } = new();

        internal async ValueTask AdvanceAsync((SupervisedClaim Lease, string Pool) item, CancellationToken loopToken)
        {
            try
            {
                this.Results.Enqueue(await owner.AdvanceOwnedClaimAsync(
                    item.Lease, item.Pool, owned, targets, duration, pools, cancellationToken));
            }
            catch (Exception error) when (!cancellationToken.IsCancellationRequested)
            {
                LogAdvanceFailure(logger, item.Lease.WorkId, error);
            }
        }
    }

    private async Task<Dictionary<string, int>> ReadOwnedTargetsAsync(
        IServiceProvider provider,
        (SupervisedClaim Lease, string Pool)[] owned,
        CancellationToken cancellationToken)
    {
        var targets = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var pool in owned.Select(item => item.Pool).Distinct(StringComparer.Ordinal))
        {
            if (provider.GetKeyedService<IWorkerTarget>(pool) is not { } scaler)
            {
                continue;
            }

            try
            {
                targets[pool] = await scaler.GetTargetAsync(pool, cancellationToken);
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                targets[pool] = -1;
                LogPollFailure(logger, error);
            }
        }

        return targets;
    }

    private async Task<Dictionary<string, int>> ReadRemainingCapacityAsync(
        IServiceProvider provider,
        string[] pools,
        CancellationToken cancellationToken)
    {
        var remaining = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var pool in pools)
        {
            if (provider.GetKeyedService<IWorkerTarget>(pool) is not { } scaler)
            {
                continue;
            }

            try
            {
                var target = await scaler.GetTargetAsync(pool, cancellationToken);
                remaining[pool] = Math.Max(0, target - this.CountClaimsInPool(pool));
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                remaining[pool] = 0;
                LogPollFailure(logger, error);
            }
        }

        return remaining;
    }

    private int CountClaimsInPool(string pool)
    {
        int count = 0;
        foreach (var entry in this.claims.Values)
        {
            if (entry.Pool == pool)
            {
                count++;
            }
        }

        return count;
    }

    private static int CountOwnedInPool((SupervisedClaim Lease, string Pool)[] owned, string pool)
    {
        int count = 0;
        for (int i = 0; i < owned.Length; i++)
        {
            if (owned[i].Pool == pool)
            {
                count++;
            }
        }

        return count;
    }

    private async Task<(SupervisedClaim Previous, string Pool, bool Release, SupervisedClaim? Next)> AdvanceOwnedClaimAsync(
        SupervisedClaim claim,
        string pool,
        (SupervisedClaim Lease, string Pool)[] owned,
        Dictionary<string, int> targets,
        TimeSpan duration,
        string[] pools,
        CancellationToken cancellationToken)
    {
        await using var worker = scopes.CreateAsyncScope();
        var slot = worker.ServiceProvider.GetRequiredService<SupervisorRefillSlot>();
        if (drain is not { IsAccepting: false } && CountOwnedInPool(owned, pool) <= targets.GetValueOrDefault(pool, policy.MaxOwned))
        {
            slot.ReleasingWork = claim.WorkId;
            slot.Duration = duration;
            slot.Pools = pools;
        }

        try
        {
            var advanced = await worker.ServiceProvider.GetRequiredService<AttemptSupervisor>()
                .AdvanceAsync(claim, cancellationToken);
            bool release = slot.Replacement is not null || advanced.Disposition is SupervisorDisposition.Committed or SupervisorDisposition.LeaseLost
                or SupervisorDisposition.ScheduledRecheck or SupervisorDisposition.Throttled;
            return (claim, pool, release, slot.Replacement);
        }
        catch (RecoveryGateException)
        {
            return (claim, pool, true, slot.Replacement);
        }
    }

    private async ValueTask<bool> TryClaimCandidateAsync(
        AttemptSupervisor supervisor,
        SupervisionCandidate candidate,
        Dictionary<string, int> remaining,
        CancellationToken cancellationToken)
    {
        try
        {
            if (remaining.GetValueOrDefault(candidate.Pool, 1) == 0)
            {
                return false;
            }

            if (await supervisor.ClaimCompatibleAsync(candidate, this.roles, cancellationToken) is not { } claim)
            {
                return false;
            }

            this.claims[claim.WorkId] = (claim, candidate.Pool);
            if (remaining.TryGetValue(candidate.Pool, out var slots))
            {
                remaining[candidate.Pool] = slots - 1;
            }

            return this.claims.Count == policy.MaxOwned;
        }
        catch (RecoveryGateException)
        {
            return false;
        }
    }

    private async Task FillPoolSlotsAsync(
        DurableDispatcher dispatcher,
        string pool,
        TimeSpan leaseDuration,
        int slots,
        CancellationToken cancellationToken)
    {
        if (slots <= 0)
        {
            return;
        }

        if (await dispatcher.GrantBatchAndClaimAsync(pool, this.roles, leaseDuration, slots, cancellationToken) is { } batch)
        {
            foreach (var claim in batch)
            {
                this.claims.Add(claim.WorkId, (claim, pool));
            }

            return;
        }

        for (int slot = 0; slot < slots; slot++)
        {
            try
            {
                var claim = await dispatcher.GrantAndClaimAsync(pool, this.roles, leaseDuration, cancellationToken);
                if (claim is null)
                {
                    break;
                }

                this.claims.Add(claim.WorkId, (claim, pool));
            }
            catch (RecoveryGateException)
            {
                break;
            }
        }
    }

    private async Task<IReadOnlyList<SupervisionCandidate>> ReadAsync(
        IServiceProvider provider, string[] pools, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(DurableWorkflowRegistration.DataSource(provider), cancellationToken);
        await using var tx = await scope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, pools, this.after, policy.ScanBatch, cancellationToken);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class DrainOwnershipHolder(Hosting.DurableWorkerDrain? drain) : IDisposable
    {
        private IDisposable? ownership;

        public void SyncWithClaimCount(int claimCount)
        {
            if (claimCount > 0)
            {
                this.ownership ??= drain?.TryBeginMaintenance();
                return;
            }

            this.ownership?.Dispose();
            this.ownership = null;
        }

        public void Dispose()
        {
            this.ownership?.Dispose();
            this.ownership = null;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct TickOwnershipSyncScope(SupervisorPollingService owner, DrainOwnershipHolder holder) : IDisposable
    {
        public void Dispose() => holder.SyncWithClaimCount(owner.claims.Count);
    }

    private static string[] SelectSupervisedPools(System.Collections.Frozen.FrozenDictionary<string, PoolExecutionOwner> owners)
    {
        var supervised = new List<string>(owners.Count);
        foreach (var (pool, owner) in owners)
        {
            bool isSupervised = owner.Match(
                static () => false,
                static () => false,
                static () => true,
                static () => false);
            if (isSupervised)
            {
                supervised.Add(pool);
            }
        }

        return supervised.ToArray();
    }

    [LoggerMessage(EventId = 1221, Level = LogLevel.Information,
        Message = "The stopping supervisor gave back {Count} claims. Another replica can reclaim them on its next poll.")]
    private static partial void LogClaimsReleased(ILogger<SupervisorPollingService> logger, int count);

    [LoggerMessage(EventId = 1222, Level = LogLevel.Warning,
        Message = "An in-process launch was still running when the supervisor stopped. Its {Count} claims keep their leases until they lapse.")]
    private static partial void LogClaimsKept(ILogger<SupervisorPollingService> logger, int count);

    [LoggerMessage(EventId = 1223, Level = LogLevel.Warning,
        Message = "The stopping supervisor could not give back its claims. They are reclaimed when their leases lapse.")]
    private static partial void LogReleaseFailure(ILogger<SupervisorPollingService> logger, Exception error);

    [LoggerMessage(EventId = 1202, Level = LogLevel.Warning,
        Message = "The supervisor poll encountered a transient database failure. Durable work remains eligible for another poll.")]
    private static partial void LogPollFailure(ILogger<SupervisorPollingService> logger, Exception error);

    [LoggerMessage(EventId = 1203, Level = LogLevel.Error,
        Message = "The supervisor could not advance work {WorkId}. The claim is kept and advanced again on the next poll.")]
    private static partial void LogAdvanceFailure(ILogger<SupervisorPollingService> logger, Guid workId, Exception error);

    [LoggerMessage(EventId = 1204, Level = LogLevel.Error,
        Message = "The supervisor poll failed. Supervision continues on the next poll.")]
    private static partial void LogTickFailure(ILogger<SupervisorPollingService> logger, Exception error);
}
