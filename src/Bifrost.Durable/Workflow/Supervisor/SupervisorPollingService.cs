using System.Data;
using Bifrost.Durable;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>The bounded amount of admitted work one trusted dispatcher inspects and owns.</summary>
public sealed record SupervisorPollingPolicy
{
    /// <summary>Sets the poll interval, maximum owned leases, and maximum eligible rows read per tick.</summary>
    public SupervisorPollingPolicy(TimeSpan interval, int maxOwned, int scanBatch)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(interval, TimeSpan.FromMilliseconds(10));
        ArgumentOutOfRangeException.ThrowIfLessThan(maxOwned, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxOwned, 1000);
        ArgumentOutOfRangeException.ThrowIfLessThan(scanBatch, maxOwned);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(scanBatch, 1000);
        this.Interval = interval;
        this.MaxOwned = maxOwned;
        this.ScanBatch = scanBatch;
    }

    /// <summary>The interval between ticks.</summary>
    public TimeSpan Interval { get; }

    /// <summary>The maximum number of concurrent leases this process tries to maintain.</summary>
    public int MaxOwned { get; }

    /// <summary>The maximum number of eligible allocation rows a tick reads.</summary>
    public int ScanBatch { get; }
}

internal sealed partial class SupervisorPollingService(
    IServiceScopeFactory scopes, SupervisorPollingPolicy policy, IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock, ILogger<SupervisorPollingService> logger) : BackgroundService
{
    private readonly HostActivationCheck[] roles = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly Dictionary<Guid, (SupervisedClaim Lease, string Pool)> claims = [];
    private Guid after;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(policy.Interval, clock);
        do
        {
            try
            {
                await this.TickAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (WorkflowCommitUncertainException error)
            {
                LogPollFailure(logger, error);
            }
            catch (NpgsqlException error) when (error.IsTransient)
            {
                LogPollFailure(logger, error);
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false));
    }

    // The allocator row remains eligible when its independent recovery scope is cleared.
    // A throttled contender yields its polling slot so a due launch can release the permit.
    private async Task TickAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var provider = scope.ServiceProvider;
        var supervisor = provider.GetRequiredService<AttemptSupervisor>();
        await supervisor.SweepRetiredAsync(policy.ScanBatch, cancellationToken).ConfigureAwait(false);
        foreach (var (claim, _) in this.claims.Values.ToArray())
        {
            try
            {
                var advanced = await supervisor.AdvanceAsync(claim, cancellationToken).ConfigureAwait(false);
                if (advanced.Disposition is SupervisorDisposition.Committed or SupervisorDisposition.LeaseLost
                    or SupervisorDisposition.ScheduledRecheck or SupervisorDisposition.Throttled)
                {
                    this.claims.Remove(claim.WorkId);
                }
            }
            catch (RecoveryGateException)
            {
                this.claims.Remove(claim.WorkId);
            }
        }

        if (this.claims.Count >= policy.MaxOwned)
        {
            return;
        }

        var graphs = this.roles.Select(role => role.GraphDigest).ToHashSet(StringComparer.Ordinal);
        var pools = provider.GetRequiredService<DurableDispatchRoutes>().PoolsFor(graphs);
        if (pools.Length == 0)
        {
            return;
        }

        var remaining = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var pool in pools)
        {
            if (provider.GetKeyedService<IWorkerTarget>(pool) is { } scaler)
            {
                var target = await scaler.GetTargetAsync(pool, cancellationToken).ConfigureAwait(false);
                remaining[pool] = Math.Max(0, target - this.claims.Values.Count(owned => owned.Pool == pool));
            }
        }

        var available = pools.Where(pool => remaining.GetValueOrDefault(pool, 1) > 0).ToArray();
        if (available.Length == 0)
        {
            return;
        }

        var candidates = await this.ReadAsync(provider, available, cancellationToken).ConfigureAwait(false);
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

                if (await supervisor.ClaimCompatibleAsync(candidate, this.roles, cancellationToken).ConfigureAwait(false) is not { } claim)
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
    }

    private async Task<IReadOnlyList<SupervisionCandidate>> ReadAsync(
        IServiceProvider provider, string[] pools, CancellationToken cancellationToken)
    {
        await using var connection = await DurableWorkflowRegistration.DataSource(provider).OpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        return await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, pools, this.after, policy.ScanBatch, cancellationToken)
            .ConfigureAwait(false);
    }

    [LoggerMessage(EventId = 1202, Level = LogLevel.Warning,
        Message = "The supervisor poll encountered a transient database failure. Durable work remains eligible for another poll.")]
    private static partial void LogPollFailure(ILogger<SupervisorPollingService> logger, Exception error);
}
