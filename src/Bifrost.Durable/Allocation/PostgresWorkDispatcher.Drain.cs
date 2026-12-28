using Bifrost.Concurrency;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresWorkDispatcher
{
    internal void BeginDrain() => this.options.Drain?.BeginDrain();

    private async Task<long> RunHostedAsync(DurableWorkerDrain drain, CancellationToken token)
    {
        using var stop = DeadlineScope.Link(token, drain.Stopping);
        return await this.RunCoreAsync(false, null, stop.Token);
    }

    // Register dedicated pools before starting workers. Linearize handler admission against Pause
    // under the same row lock as grants. Never cancel a handler that already crossed the fence.
    // Release the check connection before returning a grant, even with a single pool slot.
    private async ValueTask<AllocationOutcome> RunOperatorAsync(AllocatedWorkGrant grant,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler, CancellationToken token)
    {
        var lease = grant.Lease ?? throw new InvalidOperationException("Allocated work grant requires a lease.");
        bool admitted;
        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, token);
            await using var check = new NpgsqlCommand("""
                SELECT 1 FROM bifrost_allocation.operator_queue q
                JOIN bifrost_allocation.intent i ON i.pool=q.pool AND i.tenant=q.tenant
                WHERE q.pool=$1 AND NOT q.paused AND i.tenant=$2 AND i.work_id=$3 AND i.lease_id=$4
                  AND i.outcome_kind IS NULL AND i.lease_expires_at > clock_timestamp() FOR SHARE OF q
                """, scope.Connection);
            PgParamBuilder.For(check.Parameters)
                .Text(this.pool)
                .Text(grant.Tenant)
                .Uuid(grant.WorkId)
                .Uuid(lease.LeaseId);
            admitted = await check.ExecuteScalarAsync(token) is not null;
        }
        catch (Exception error) when (error is NpgsqlException or TimeoutException or OperationCanceledException)
        {
            admitted = false;
        }

        if (!admitted)
        {
            return await this.ReturnUnusedAsync(grant);
        }

        return this.options.Drain is { } drain
            ? await this.RunGuardedAsync(grant, handler, drain)
            : await handler(grant, token);
    }

    // A prefetched item can have been queued for longer than a lease. Verify before launch.
    // An in-process handler may ignore cancellation. Never substitute a second execution for uncertain work.
    // A direct grant leaves its workflow slot under the kernel lease if the pause wins.
    private async ValueTask<AllocationOutcome> RunGuardedAsync(AllocatedWorkGrant grant,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler, DurableWorkerDrain drain)
    {
        if (grant.KernelLease)
        {
            return await this.RunGuardedKernelLeaseAsync(grant, handler, drain);
        }

        var unowned = new AllocationOutcome(AllocationOutcomeKind.None);
        using var attempt = new DeadlineScope.Cutoff(drain.Cutoff);
        Task<AllocationOutcome>? running = null;
        try
        {
            if (!drain.IsAccepting)
            {
                return await this.ReturnUnusedAsync(grant);
            }

            if (!await this.RefreshAsync(grant, attempt.Token))
            {
                return unowned;
            }

            if (!drain.IsAccepting)
            {
                return await this.ReturnUnusedAsync(grant);
            }

            running = this.StartGuardedHandlerTask(grant, handler, drain, attempt.Token);
            bool leaseHeld = await this.WaitWithHeartbeatAsync(grant, running, attempt);
            if (!leaseHeld)
            {
                return unowned;
            }

            var result = await running;
            return drain.Cutoff.IsCancellationRequested && result.Kind != AllocationOutcomeKind.None
                ? new(AllocationOutcomeKind.ReviewRequired, Reason: "WorkerDrainCutoff")
                : result;
        }
        catch (OperationCanceledException) when (drain.Cutoff.IsCancellationRequested)
        {
            if (running is null)
            {
                return await this.ReturnUnusedAsync(grant);
            }

            return new(AllocationOutcomeKind.ReviewRequired, Reason: "WorkerDrainCutoff");
        }
        catch (Exception) when (running is null || !running.IsCompleted)
        {
            await attempt.CancelAsync();
            return unowned;
        }
    }

    private async ValueTask<AllocationOutcome> RunGuardedKernelLeaseAsync(
        AllocatedWorkGrant grant,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        DurableWorkerDrain drain)
    {
        using var activity = drain.TryBeginActivity();
        if (activity is null)
        {
            if (this.ReleaseUnusedKernelLeaseAsync is { } release)
            {
                await release(grant);
            }

            return new AllocationOutcome(AllocationOutcomeKind.None);
        }

        return await handler(grant, drain.Cutoff);
    }

    private async Task<AllocationOutcome> StartGuardedHandlerTask(
        AllocatedWorkGrant grant,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        DurableWorkerDrain drain,
        CancellationToken attemptToken)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        using var activity = drain.TryBeginActivity();
        if (activity is null)
        {
            return await this.ReturnUnusedAsync(grant);
        }

        return await handler(grant, attemptToken);
    }

    private async ValueTask<bool> WaitWithHeartbeatAsync(
        AllocatedWorkGrant grant,
        Task<AllocationOutcome> running,
        DeadlineScope.Cutoff attempt)
    {
        var attemptToken = attempt.Token;
        var interval = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, this.options.LeaseDuration.Ticks / 3));
        using var heartbeat = new PeriodicTimer(interval);
        while (!running.IsCompleted)
        {
            var tick = heartbeat.WaitForNextTickAsync(attemptToken).AsTask();
            Task[] race = [running, tick];
            if (await Task.WhenAny(race) == running)
            {
                break;
            }

            if (await tick && await this.RefreshAsync(grant, attemptToken))
            {
                continue;
            }

            await attempt.CancelAsync();
            return false;
        }

        return true;
    }

    private async Task<bool> RefreshAsync(AllocatedWorkGrant grant, CancellationToken token)
    {
        var lease = grant.Lease ?? throw new InvalidOperationException("Allocated work grant requires a lease to refresh.");
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, token);
        await using var command = new NpgsqlCommand("""
            UPDATE bifrost_allocation.intent
            SET lease_expires_at = greatest(lease_expires_at, clock_timestamp() + $4)
            WHERE tenant=$1 AND work_id=$2 AND lease_id=$3 AND lease_expires_at > clock_timestamp()
              AND outcome_kind IS NULL
            """, scope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Text(grant.Tenant)
            .Uuid(grant.WorkId)
            .Uuid(lease.LeaseId)
            .Interval(this.options.LeaseDuration);
        return await command.ExecuteNonQueryAsync(token) == 1;
    }

    // An inaccessible store retains the original fence until expiry.
    private async Task<AllocationOutcome> ReturnUnusedAsync(AllocatedWorkGrant grant)
    {
        if (grant.Lease is not { } lease)
        {
            return new(AllocationOutcomeKind.None);
        }

        using var deadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(2));
        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, deadline.Token);
            await using var command = new NpgsqlCommand("""
                UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp()
                WHERE tenant=$1 AND work_id=$2 AND lease_id=$3 AND outcome_kind IS NULL
                """, scope.Connection);
            PgParamBuilder.For(command.Parameters)
                .Text(grant.Tenant)
                .Uuid(grant.WorkId)
                .Uuid(lease.LeaseId);
            await command.ExecuteNonQueryAsync(deadline.Token);
        }
        catch (OperationCanceledException ex) when (deadline.Translate(ex) is TimeoutException)
        {
        }
        catch (Exception error) when (error is NpgsqlException or TimeoutException)
        {
        }

        return new(AllocationOutcomeKind.None);
    }
}
