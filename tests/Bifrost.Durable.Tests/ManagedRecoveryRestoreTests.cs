using System.Collections.Concurrent;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Tests;

/// <summary>Rewinds a managed workload database under a running host and checks that sends wait for the destination.</summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ManagedRestore_RewoundEffect_ObservedAtTheDestinationBeforeAnySend()
    {
        var observer = new RecordingDestination();
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var installation = $"managed-restore-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(workload, installation, ManagedRecoveryFixture.HighWaterDirectory(), observer: observer);
        var session = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        await using var fixture = await Fixture.StartAsync(effects: true, recovery: session);
        await gate.StartAsync();
        await MoveEpochAsync(workload, installation, 2);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(new RecoveryEpoch(installation, 1), CancellationToken.None));
        var claim = (await StartEffectVisitAsync(fixture)).Claim;
        var sentEffect = NewEffect("sent-before-restore");
        var unsentEffect = NewEffect("unsent-before-restore");

        var original = await fixture.Effects.AuthorizeExternalAsync(claim, sentEffect);
        await Assert.That(original.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        await Assert.That(observer.Calls).IsEmpty();

        await fixture.ExecuteEffectFixtureSqlAsync("""
            WITH events AS (DELETE FROM bifrost_effects.event WHERE tenant = $1 AND case_id = $2)
            DELETE FROM bifrost_effects.review_case WHERE tenant = $1 AND case_id = $2 RETURNING case_id
            """, claim.Address.Tenant, original.Case!.Id);
        await MoveEpochAsync(workload, installation, 1);

        await Assert.ThrowsAsync<RecoveryGateException>(() => fixture.Effects.AuthorizeExternalAsync(claim, sentEffect));
        await Assert.That(await gate.ReadRestoreMarkAsync()).IsNotNull();
        await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(3L);

        var rewound = await fixture.Effects.AuthorizeExternalAsync(claim, sentEffect);
        await Assert.That(rewound.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(rewound.Case!.Id).IsEqualTo(original.Case.Id);
        await Assert.That(rewound.Case.Observation).IsEqualTo(Applied(rewound.Case));
        await Assert.That(observer.Calls).Contains(original.Case.Id);

        var fresh = await fixture.Effects.AuthorizeExternalAsync(claim, unsentEffect);
        await Assert.That(fresh.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        await Assert.That(observer.Calls).Contains(fresh.Case!.Id);

        var reviewed = (await gate.ReadRestoreMarkAsync())!.Value;
        await Assert.That(await gate.ClearRestoreAsync(reviewed.AddTicks(-10))).IsFalse();
        await Assert.That(await gate.ClearRestoreAsync(reviewed)).IsTrue();
        var afterClear = await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("after-clear"));
        await Assert.That(afterClear.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        await Assert.That(observer.Calls).DoesNotContain(afterClear.Case!.Id);
    }

    [Test]
    public async Task ManagedRestore_NoDestinationObserver_EffectGoesToReviewAndIsNotSent()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var installation = $"managed-review-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(workload, installation, ManagedRecoveryFixture.HighWaterDirectory());
        var session = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        await using var fixture = await Fixture.StartAsync(effects: true, recovery: session);
        await gate.StartAsync();
        await gate.RecordRestoreAsync();
        var claim = (await StartEffectVisitAsync(fixture)).Claim;

        var held = await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("no-observer"));

        await Assert.That(held.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(held.Case!.Observation).IsTypeOf<WorkflowEffectObservation.Unknown>();
        var again = await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("no-observer") with { Key = held.Case.Intent!.Key });
        await Assert.That(again.Disposition).IsNotEqualTo(WorkflowEffectDisposition.SendAuthorized);
    }

    [Test]
    public async Task ManagedRestore_ObserverFailsOrProvesAnOlderSend_EffectGoesToReview()
    {
        var observer = new UnprovenDestination();
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var installation = $"managed-unproven-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(workload, installation, ManagedRecoveryFixture.HighWaterDirectory(), observer: observer);
        var session = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        await using var fixture = await Fixture.StartAsync(effects: true, recovery: session);
        await gate.StartAsync();
        await gate.RecordRestoreAsync();
        var claim = (await StartEffectVisitAsync(fixture)).Claim;

        var failing = await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("observer-fails"));
        var older = await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("older-revision"));

        await Assert.That(failing.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(failing.Case!.Observation).IsTypeOf<WorkflowEffectObservation.Unknown>();
        await Assert.That(older.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That(older.Case!.Observation).IsTypeOf<WorkflowEffectObservation.Unknown>();
        await Assert.That(observer.Calls).IsEqualTo(2);
    }

    private static async Task MoveEpochAsync(NpgsqlDataSource workload, string installation, long epoch)
    {
        await using var command = workload.CreateCommand("UPDATE bifrost_allocation.managed_epoch SET epoch = $2 WHERE installation = $1");
        PgParamBuilder.For(command.Parameters)
            .Text(installation)
            .BigInt(epoch);
        await command.ExecuteNonQueryAsync();
    }

    private sealed class UnprovenDestination : IEffectDestinationObserver
    {
        private int calls;

        public int Calls => Volatile.Read(ref this.calls);

        public ValueTask<WorkflowEffectObservation> ObserveAsync(WorkflowEffectCase effect, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref this.calls);
            return effect.Intent!.Key.ItemKey == "observer-fails"
                ? throw new InvalidOperationException("The destination lookup failed.")
                : ValueTask.FromResult<WorkflowEffectObservation>(
                    new WorkflowEffectObservation.ProvenNotApplied("lookup", (effect.LastSendRevision ?? 1) - 1));
        }
    }

    private sealed class RecordingDestination : IEffectDestinationObserver
    {
        private readonly ConcurrentQueue<Guid> calls = new();

        public IReadOnlyCollection<Guid> Calls => this.calls.ToArray();

        public ValueTask<WorkflowEffectObservation> ObserveAsync(WorkflowEffectCase effect, CancellationToken cancellationToken)
        {
            this.calls.Enqueue(effect.Id);
            return ValueTask.FromResult<WorkflowEffectObservation>(
                effect.Intent!.Key.ItemKey == "sent-before-restore" ? Applied(effect) : Exclude(effect));
        }
    }
}
