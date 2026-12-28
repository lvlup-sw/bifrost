// =============================================================================
// <copyright file="WorkflowCoordinatorTests.DirectHandoffs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DirectHandoffsUseFreedCapacityBeforeDrainingTheBacklogAndExpireUnstartedLeases(CancellationToken token)
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 1, PerTenant = 1 });
        await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token);
        var visit = await fixture.Dispatcher.GrantAndClaimVisitAsync(fixture.PhysicalPool, [DispatcherRole()], BatchLease, token)
            ?? throw new InvalidOperationException("Expected a leased visit.");
        await using var scope = fixture.OpenEffectScope();
        var logger = NullLogger<DirectStepExecutionService>.Instance;
        using var owner = new DirectStepExecutionService(
            scope.ServiceProvider, scope.ServiceProvider.GetRequiredService<IServiceScopeFactory>(), [], TimeProvider.System, logger);
        var slots = new DirectPoolSlotTracker(1);
        var backlog = new BackloggedHandoffs(slots, visit);
        using var occupied = slots.Reserve(1);
        occupied.Transfer();
        await using (var reader = new DirectStepExecutionService.HandoffReader(owner, backlog, backlog, slots,
            fixture.Database, BatchLease, TimeSpan.FromSeconds(30), TimeProvider.System, logger, token))
        {
            await reader.RunAsync();
        }

        await Assert.That(backlog.FirstStartAt).IsEqualTo(128);
        StrictSequenceAssert.Equal(Enumerable.Range(1, BackloggedHandoffs.Total), backlog.Started);
        await Assert.That(slots.InFlight).IsZero();

        await using var check = fixture.Database.CreateCommand("""
            SELECT lease_expires_at <= clock_timestamp() FROM bifrost_allocation.intent
            WHERE tenant=$1 AND work_id=$2 AND lease_id=$3
            """);
        PgParamBuilder.For(check.Parameters).Text(visit.Claim.Address.Tenant).Uuid(visit.Claim.WorkId).Uuid(visit.Claim.LeaseId);
        await Assert.That(await IsExpiredAsync()).IsFalse();
        using var held = slots.Reserve(1);
        var queue = Channel.CreateUnbounded<ClaimedStepVisit>();
        await queue.Writer.WriteAsync(visit, token);
        using var stop = new CancellationTokenSource();
        await using (var reader = new DirectStepExecutionService.HandoffReader(owner, backlog, queue.Reader, slots,
            fixture.Database, BatchLease, TimeSpan.FromSeconds(30), TimeProvider.System, logger, stop.Token))
        {
            var run = reader.RunAsync();
            bool waitingForSlot = queue.Reader.Count == 0 && !run.IsCompleted;
            await stop.CancelAsync();
            await run.WaitAsync(token);
            await Assert.That(waitingForSlot).IsTrue();
        }

        await Assert.That(backlog.Started.Count).IsEqualTo(BackloggedHandoffs.Total);
        await Assert.That(slots.InFlight).IsEqualTo(1);
        await Assert.That(await IsExpiredAsync()).IsTrue();

        async Task<bool> IsExpiredAsync() =>
            await check.ExecuteScalarAsync(token) is bool expired
                ? expired
                : throw new InvalidOperationException("The visit no longer has a lease.");
    }

    /// <summary>
    /// The pump and the kernel share the places of a pool. Under load the kernel depends on the sweep that each 64th claim
    /// makes. That claim reserves all places and can start one visit, so the unused places must be free for the sweep.
    /// When another sweep runs, the kernel hands the request of the claim to it, so the test waits until the kernel is idle.
    /// A probe that finds all places taken, for example by the startup sweep, makes no claim, so the test counts the claims.
    /// </summary>
    /// <param name="token">The cancellation token of the test.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Timeout(120_000)]
    public async Task TheKernelSweepUnderLoadGetsThePlacesThatTheClaimDidNotUse(CancellationToken token)
    {
        const int places = 4;
        const int heldInput = 9;
        const int queuedInput = 5;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await using var fixture = await StartCarrierHostAsync(
                Compile(),
                schema,
                (input, _, stop) => HoldOneVisitAsync(input, release.Task, stop),
                new AllocationLimits { Pool = places, PerTenant = places },
                useWorkflowKernel: true);
            var kernel = fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            var hosted = fixture.Services.GetServices<IHostedService>().OfType<DirectStepExecutionService>().Single();
            await hosted.StopAsync(token);

            var hub = fixture.Services.GetRequiredService<DirectStepExecutionHub>();
            var slots = hub.GetOrCreateSlotTracker(fixture.PhysicalPool, places);
            await using var scope = fixture.OpenEffectScope();
            await using var pump = new DirectStepExecutionService.PoolPump(
                hosted, fixture.PhysicalPool, places, BatchLease, TimeSpan.FromMilliseconds(1), BatchLease,
                fixture.Services.GetRequiredService<IStepExecutor>(), fixture.Database, PostgresWakeNotifier.Shared(fixture.Database).Notifier,
                hub, scope.ServiceProvider, kernel, TimeProvider.System, NullLogger<DirectStepExecutionService>.Instance, token);
            await using var heldVisits = new AsyncResourceStack();
            heldVisits.Push(() =>
            {
                release.TrySetResult();
                return ValueTask.CompletedTask;
            });
            await ProbeUntilClaimAsync(pump, kernel, places, 62, token);

            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), inputs, token);
            await ProbeUntilClaimAsync(pump, kernel, places, 63, token);
            await DeterministicLatch.PollUntilAsync(_ => Task.FromResult(slots.InFlight == 0), TimeSpan.FromSeconds(15), token);
            await kernel.WaitForIdleAsync(token);

            var queued = fixture.NewRun();
            using (var occupied = slots.Reserve(places))
            {
                await Assert.That(occupied.Count).IsEqualTo(places);
                await fixture.Coordinator.StartAsync(queued, Json(queuedInput), inputs, token);
                await kernel.WaitForIdleAsync(token);
            }

            await fixture.StageDispatchAsync(fixture.NewRun(), Json(heldInput), inputs, token);
            await Assert.That(await CountQueuedAsync(fixture)).IsEqualTo(1L);

            await ProbeUntilClaimAsync(pump, kernel, places, 64, token);
            await kernel.WaitForIdleAsync(token);

            await Assert.That(await CountQueuedAsync(fixture)).IsEqualTo(0L);
            var settled = await WaitForSettledRunAsync(fixture, queued, useWorkflowKernel: true, token);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await DeterministicLatch.PollUntilAsync(_ => Task.FromResult(slots.InFlight == 1), TimeSpan.FromSeconds(15), token);
            await Assert.That(slots.InFlight).IsEqualTo(1);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask<int> HoldOneVisitAsync(int input, Task released, CancellationToken stop)
        {
            if (input == heldInput)
            {
                await released.WaitAsync(stop);
            }

            return input + 10;
        }

        async Task<long> CountQueuedAsync(Fixture fixture) => (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1", fixture.PhysicalPool))!;
    }

    private static async Task ProbeUntilClaimAsync(
        DirectStepExecutionService.PoolPump pump,
        EmbeddedWorkflowKernelService kernel,
        int places,
        long claim,
        CancellationToken token)
    {
        while (ClaimAttempts(pump) < claim)
        {
            await kernel.WaitForIdleAsync(token);
            await pump.ProbeAsync(places, 0, token);
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "attempts")]
    private static extern ref long ClaimAttempts(DirectStepExecutionService.PoolPump pump);

    /// <summary>The first handoff must wait. The slot returns while the reader is still pulling from a full channel.</summary>
    private sealed class BackloggedHandoffs(DirectPoolSlotTracker slots, ClaimedStepVisit seed) :
        ChannelReader<ClaimedStepVisit>, DirectStepExecutionService.IHandoffTarget
    {
        internal const int Total = 257;
        private int read;

        internal int FirstStartAt { get; private set; }

        internal List<int> Started { get; } = [];

        public override bool TryRead([MaybeNullWhen(false)] out ClaimedStepVisit item)
        {
            if (this.read == Total)
            {
                item = null;
                return false;
            }

            if (this.read == 1)
            {
                slots.Release(1);
            }

            item = seed with { Claim = seed.Claim with { WorkId = Guid.CreateVersion7() }, Attempt = ++this.read };
            return true;
        }

        public override ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(this.read < Total);

        public void Spawn(ClaimedStepVisit item, SlotReservation reservation)
        {
            if (this.Started.Count == 0)
            {
                this.FirstStartAt = this.read;
            }

            this.Started.Add(item.Attempt);
            reservation.Transfer();
            slots.Release(1);
        }
    }
}
