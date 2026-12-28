using Bifrost.Durable.Hosting;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresWorkDispatcher
{
    internal void BeginDrain() => this.options.Drain?.BeginDrain();

    private async Task<long> RunHostedAsync(DurableWorkerDrain drain, CancellationToken token)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token, drain.Stopping);
        return await this.RunCoreAsync(false, null, stop.Token);
    }

    // Register dedicated pools before starting workers. Linearize handler admission against Pause
    // under the same row lock as grants. Never cancel a handler that already crossed the fence.
    private async ValueTask<AllocationOutcome> RunOperatorAsync(AllocatedWorkGrant grant,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler, CancellationToken token)
    {
        try
        {
            await using var check = this.dataSource.CreateCommand("""
                SELECT 1 FROM bifrost_allocation.operator_queue q
                JOIN bifrost_allocation.intent i ON i.pool=q.pool AND i.tenant=q.tenant
                WHERE q.pool=$1 AND NOT q.paused AND i.tenant=$2 AND i.work_id=$3 AND i.lease_id=$4
                  AND i.outcome_kind IS NULL AND i.lease_expires_at > clock_timestamp() FOR SHARE OF q
                """);
            check.Parameters.AddWithValue(this.pool);
            check.Parameters.AddWithValue(grant.Tenant);
            check.Parameters.AddWithValue(grant.WorkId);
            check.Parameters.AddWithValue(grant.Lease!.LeaseId);
            if (await check.ExecuteScalarAsync(token) is null) return await this.ReturnUnusedAsync(grant);
        }
        catch (Exception error) when (error is Npgsql.NpgsqlException or TimeoutException or OperationCanceledException)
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
        var unowned = new AllocationOutcome(AllocationOutcomeKind.None);
        if (grant.KernelLease)
        {
            using var activity = drain.TryBeginActivity();
            if (activity is null)
            {
                if (this.ReleaseUnusedKernelLeaseAsync is { } release)
                {
                    await release(grant);
                }

                return unowned;
            }

            return await handler(grant, drain.Cutoff);
        }

        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(drain.Cutoff);
        Task<AllocationOutcome>? running = null;
        try
        {
            if (!drain.IsAccepting) return await this.ReturnUnusedAsync(grant);
            if (!await this.RefreshAsync(grant, attempt.Token)) return unowned;
            if (!drain.IsAccepting) return await this.ReturnUnusedAsync(grant);
            running = Task.Run(async () =>
            {
                using var activity = drain.TryBeginActivity();
                if (activity is null) return await this.ReturnUnusedAsync(grant);
                return await handler(grant, attempt.Token);
            }, CancellationToken.None);
            var interval = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, this.options.LeaseDuration.Ticks / 3));
            using var heartbeat = new PeriodicTimer(interval);
            while (!running.IsCompleted)
            {
                var tick = heartbeat.WaitForNextTickAsync(attempt.Token).AsTask();
                if (await Task.WhenAny(running, tick) == running) break;
                if (!await tick || !await this.RefreshAsync(grant, attempt.Token))
                {
                    await attempt.CancelAsync();
                    return unowned;
                }
            }

            var result = await running;
            return drain.Cutoff.IsCancellationRequested && result.Kind != AllocationOutcomeKind.None
                ? new(AllocationOutcomeKind.ReviewRequired, Reason: "WorkerDrainCutoff") : result;
        }
        catch (OperationCanceledException) when (drain.Cutoff.IsCancellationRequested)
        {
            if (running is null) return await this.ReturnUnusedAsync(grant);
            return new(AllocationOutcomeKind.ReviewRequired, Reason: "WorkerDrainCutoff");
        }
        catch (Exception) when (running is null || !running.IsCompleted)
        {
            await attempt.CancelAsync();
            return unowned;
        }
    }

    private async Task<bool> RefreshAsync(AllocatedWorkGrant grant, CancellationToken token)
    {
        await using var command = this.dataSource.CreateCommand("""
            UPDATE bifrost_allocation.intent
            SET lease_expires_at = greatest(lease_expires_at, clock_timestamp() + $4)
            WHERE tenant=$1 AND work_id=$2 AND lease_id=$3 AND lease_expires_at > clock_timestamp()
              AND outcome_kind IS NULL
            """);
        command.Parameters.AddWithValue(grant.Tenant);
        command.Parameters.AddWithValue(grant.WorkId);
        var lease = grant.Lease ?? throw new InvalidOperationException("Allocated work grant requires a lease to refresh.");
        command.Parameters.AddWithValue(lease.LeaseId);
        command.Parameters.AddWithValue(this.options.LeaseDuration);
        return await command.ExecuteNonQueryAsync(token) == 1;
    }

    // An inaccessible store retains the original fence until expiry.
    private async Task<AllocationOutcome> ReturnUnusedAsync(AllocatedWorkGrant grant)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await using var command = this.dataSource.CreateCommand("""
                UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp()
                WHERE tenant=$1 AND work_id=$2 AND lease_id=$3 AND outcome_kind IS NULL
                """);
            command.Parameters.AddWithValue(grant.Tenant);
            command.Parameters.AddWithValue(grant.WorkId);
            command.Parameters.AddWithValue(grant.Lease!.LeaseId);
            await command.ExecuteNonQueryAsync(timeout.Token);
        }
        catch (Exception error) when (error is Npgsql.NpgsqlException or TimeoutException or OperationCanceledException)
        {
        }

        return new(AllocationOutcomeKind.None);
    }
}
