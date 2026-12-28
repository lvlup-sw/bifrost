// =============================================================================
// <copyright file="WorkflowCoordinatorTests.DirectHandoffs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DirectHandoffsUseFreedCapacityBeforeDrainingTheBacklogAndExpireUnstartedLeases(CancellationToken token)
    {
        await using var fixture = await StartBatchFixtureAsync(new() { Pool = 1, PerTenant = 1 });
        await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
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
