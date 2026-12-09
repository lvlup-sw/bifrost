using System.Data;
using Bifrost.Durable;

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
    TimeProvider clock, ILogger<SupervisorPollingService> logger) : BackgroundService
{
    internal static readonly int AdvanceBatchSize = Math.Clamp(Environment.ProcessorCount, 4, 16);
    private readonly HostActivationCheck[] roles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly Dictionary<Guid, (SupervisedClaim Lease, string Pool)> claims = [];
    private Guid after;

    // A fault must never end the supervisor: the host would stop, or keep running without supervision.
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(policy.Interval, clock);
        do
        {
            try
            {
                await this.TickAsync(stoppingToken);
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
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    // The allocator row remains eligible when its independent recovery scope is cleared.
    // A throttled contender yields its polling slot so a due launch can release the permit.
    // Each claim advances on its own: a slow or failing claim holds one of the parallel slots and never delays the lease
    // renewal of the others, because every launcher call is bounded below half the heartbeat lease. Results are applied
    // after the loop, so the owned-claim table is only touched by the poll loop itself.
    private async Task TickAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var provider = scope.ServiceProvider;
        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var routes = provider.GetRequiredService<DurableDispatchRoutes>();
        bool directActive = provider.GetService<DirectStepExecutionActive>() is not null
            && provider.GetService<IStepExecutor>() is not null;
        var pools = directActive
            ? routes.SupervisedPoolsFor(
                graphs,
                provider.GetService<IsolatedWorkerLaunchers>(),
                provider.GetService<RecoveryRuntimeSession>() is not null,
                provider.GetService<Bifrost.Execution.Continuation.WorkflowActivationCatalog>())
            : routes.PoolsFor(graphs);
        if (directActive && pools.Length == 0 && this.claims.Count == 0)
        {
            return;
        }

        var supervisor = provider.GetRequiredService<AttemptSupervisor>();
        await supervisor.SweepRetiredAsync(policy.ScanBatch, cancellationToken);
        var owned = this.claims.Values.ToArray();
        var duration = provider.GetRequiredService<SupervisorLimits>().HeartbeatLease;
        var targets = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var pool in owned.Select(item => item.Pool).Distinct(StringComparer.Ordinal))
        {
            if (provider.GetKeyedService<IWorkerTarget>(pool) is { } scaler)
            {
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
        }

        var results = new System.Collections.Concurrent.ConcurrentQueue<(SupervisedClaim Previous, string Pool, bool Release, SupervisedClaim? Next)>();
        await Parallel.ForEachAsync(owned, new ParallelOptions { MaxDegreeOfParallelism = AdvanceBatchSize, CancellationToken = cancellationToken },
            async (item, _) =>
            {
                try
                {
                    results.Enqueue(await AdvanceAsync(item.Lease, item.Pool));
                }
                catch (Exception error) when (!cancellationToken.IsCancellationRequested)
                {
                    LogAdvanceFailure(logger, item.Lease.WorkId, error);
                }
            });
        foreach (var result in results)
        {
            if (result.Release) this.claims.Remove(result.Previous.WorkId);
            if (result.Next is { } next) this.claims[next.WorkId] = (next, result.Pool);
        }

        async Task<(SupervisedClaim Previous, string Pool, bool Release, SupervisedClaim? Next)> AdvanceAsync(SupervisedClaim claim, string pool)
        {
            await using var worker = scopes.CreateAsyncScope();
            var slot = worker.ServiceProvider.GetRequiredService<SupervisorRefillSlot>();
            if (owned.Count(item => item.Pool == pool) <= targets.GetValueOrDefault(pool, policy.MaxOwned))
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

        if (this.claims.Count >= policy.MaxOwned)
        {
            return;
        }

        if (pools.Length == 0)
        {
            return;
        }

        var remaining = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var pool in pools)
        {
            if (provider.GetKeyedService<IWorkerTarget>(pool) is { } scaler)
            {
                try
                {
                    var target = await scaler.GetTargetAsync(pool, cancellationToken);
                    remaining[pool] = Math.Max(0, target - this.claims.Values.Count(owned => owned.Pool == pool));
                }
                catch (Exception error) when (error is not OperationCanceledException)
                {
                    remaining[pool] = 0;
                    LogPollFailure(logger, error);
                }
            }
        }

        var available = pools.Where(pool => remaining.GetValueOrDefault(pool, 1) > 0).ToArray();
        if (available.Length == 0)
        {
            return;
        }

        var candidates = await this.ReadAsync(provider, available, cancellationToken);
        if (candidates.Count == 0)
        {
            this.after = Guid.Empty;
        }

        foreach (var candidate in candidates)
        {
            this.after = candidate.WorkId;
            try
            {
                if (remaining.GetValueOrDefault(candidate.Pool, 1) == 0)
                {
                    continue;
                }

                if (await supervisor.ClaimCompatibleAsync(candidate, this.roles, cancellationToken) is not { } claim)
                {
                    continue;
                }

                this.claims[claim.WorkId] = (claim, candidate.Pool);
                if (remaining.TryGetValue(candidate.Pool, out var slots))
                {
                    remaining[candidate.Pool] = slots - 1;
                }

                if (this.claims.Count == policy.MaxOwned)
                {
                    break;
                }
            }
            catch (RecoveryGateException)
            {
            }
        }

        var dispatcher = provider.GetRequiredService<DurableDispatcher>();
        var leaseDuration = provider.GetRequiredService<SupervisorLimits>().HeartbeatLease;
        foreach (string pool in available)
        {
            int slots = Math.Min(policy.MaxOwned - this.claims.Count, remaining.GetValueOrDefault(pool, policy.MaxOwned));
            if (slots > 0 && await dispatcher.GrantBatchAndClaimAsync(pool, this.roles, leaseDuration, slots, cancellationToken) is { } batch)
            {
                foreach (var claim in batch)
                {
                    this.claims.Add(claim.WorkId, (claim, pool));
                }

                continue;
            }

            for (int slot = 0; slot < slots; slot++)
            {
                try
                {
                    var claim = await dispatcher.GrantAndClaimAsync(pool, this.roles, leaseDuration, cancellationToken);
                    if (claim is null) break;
                    this.claims.Add(claim.WorkId, (claim, pool));
                }
                catch (RecoveryGateException)
                {
                    break;
                }
            }
        }
    }

    private async Task<IReadOnlyList<SupervisionCandidate>> ReadAsync(
        IServiceProvider provider, string[] pools, CancellationToken cancellationToken)
    {
        await using var connection = await DurableWorkflowRegistration.DataSource(provider).OpenConnectionAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, pools, this.after, policy.ScanBatch, cancellationToken);
    }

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
