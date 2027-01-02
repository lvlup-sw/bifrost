using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ManagedLocalWorkerMatchesTheAssignmentBeforeVerifyingTheCommittedOutput()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var calls = 0;
        await using var fixture = await ManagedWorkerFixtureAsync((_, _, _) => ValueTask.FromResult(Interlocked.Increment(ref calls)));
        var owner = await StartSupervisedAsync(fixture, token: ct);
        var launch = await AdvanceLocalWorkerAsync(fixture, owner, ct);
        var worker = fixture.Services.GetRequiredService<InProcessWorkerLauncher>();
        var gate = fixture.Services.GetRequiredService<ManagedRecoveryRuntimeGate>();
        await Assert.That(worker.EnforcesRecoveryEpoch).IsTrue();
        await Assert.That(launch.Request.RecoveryEpoch).IsEqualTo(gate.CurrentEpoch);
        IsolatedWorkerObservation seen = new(IsolatedWorkerState.Unknown);
        await DeterministicLatch.PollUntilAsync(async token =>
        {
            seen = await worker.LookupAsync(launch, token);
            return seen.State == IsolatedWorkerState.Succeeded;
        }, TimeSpan.FromSeconds(30), ct);
        await Assert.That(seen.RecoveryEpoch).IsEqualTo(gate.CurrentEpoch);
        var artifact = seen.Artifact ?? throw new InvalidOperationException("Missing output artifact.");
        await Assert.That(await worker.VerifyAsync(launch.Request, artifact, seen.Result, ct)).IsTrue();
        var forged = launch.Request with { ActivationId = "different" };
        await Assert.That(await worker.VerifyAsync(forged, artifact, seen.Result, ct)).IsFalse();
        await Assert.That((await worker.StartAsync(new(forged), owner, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        var missing = launch.Request with { RecoveryEpoch = null };
        await Assert.That((await worker.StartAsync(new(missing), owner, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await worker.LookupAsync(new(missing), ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await gate.RecordRestoreAsync(ct);
        await Assert.That(await worker.VerifyAsync(launch.Request, artifact, seen.Result, ct)).IsFalse();
        await Assert.That((await worker.LookupAsync(launch, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task ManagedLocalWorkerChecksTheStopClaimAndKeepsItsTombstone()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await ManagedWorkerFixtureAsync(async (input, _, token) =>
        {
            entered.TrySetResult();
            await DeterministicLatch.WaitUntilCanceledAsync(token);
            return input;
        });
        var claim = await StartSupervisedAsync(fixture, token: ct);
        var launch = await AdvanceLocalWorkerAsync(fixture, claim, ct);
        await entered.Task.WaitAsync(ct);
        var worker = fixture.Services.GetRequiredService<InProcessWorkerLauncher>();
        var stop = new IsolatedWorkerStop
        {
            Authority = claim, Scope = SupervisorStore.Scope(claim.Address), Epoch = launch.Request.RecoveryEpoch,
        };
        var lost = claim with { LeaseId = Guid.NewGuid() };
        var stale = stop with { Authority = lost };
        await Assert.That((await worker.StartAsync(launch, lost, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await worker.StopAsync(launch, stale, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await worker.StopAsync(launch, stop with { Epoch = null }, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await worker.StopAsync(launch, stop with { Authority = null }, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That((await worker.LookupAsync(launch, ct)).State).IsEqualTo(IsolatedWorkerState.Running);
        var stopped = await worker.StopAsync(launch, stop, ct);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(stopped.RecoveryEpoch).IsEqualTo(stop.Epoch);
        await Assert.That(await worker.StopAsync(launch, stop, ct)).IsEqualTo(stopped);
        await Assert.That(await worker.StartAsync(launch, claim, ct)).IsEqualTo(stopped);
    }

    [Test]
    public async Task ManagedLocalWorkerRejectsCompletionAfterASecondGenerationRecordsRestore()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var path = ManagedRecoveryFixture.HighWaterDirectory();
        var floor = new ObservedWorkerFloor(path);
        await using var fixture = await ManagedWorkerFixtureAsync(async (input, _, token) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
            return input;
        }, floor);
        var claim = await StartSupervisedAsync(fixture, token: ct);
        var launch = await AdvanceLocalWorkerAsync(fixture, claim, ct);
        await entered.Task.WaitAsync(ct);
        var worker = fixture.Services.GetRequiredService<InProcessWorkerLauncher>();
        var issued = launch.Request.RecoveryEpoch ?? throw new InvalidOperationException("Missing epoch.");
        var other = ManagedRecoveryFixture.Gate(fixture.Documents.DataSource, issued.Installation, path);
        await other.StartAsync(ct);
        var moved = await other.RecordRestoreAsync(ct);
        await Assert.That(moved.Value).IsGreaterThan(issued.Value);
        floor.Expect(moved.Value);
        release.TrySetResult();
        await floor.ReadAfterTakeover.WaitAsync(ct);
        var gate = fixture.Services.GetRequiredService<ManagedRecoveryRuntimeGate>();
        await DeterministicLatch.PollUntilAsync(_ => Task.FromResult(gate.CurrentEpoch == moved), TimeSpan.FromSeconds(30), ct);
        await Assert.That((await worker.LookupAsync(launch, ct)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.ThrowsAsync<RecoveryGateException>(() => other.EnterWorkerAsync(moved, ct).AsTask());
        var mark = await other.ReadRestoreMarkAsync(ct) ?? throw new InvalidOperationException("Missing restore mark.");
        await Assert.That(await other.ClearRestoreAsync(mark, ct)).IsTrue();
        await using var permit = await other.EnterWorkerAsync(moved, ct);
        await permit.RecordCommittedAsync(ct);
        await Assert.That(await worker.ShutdownAsync(ct)).IsTrue();
        await Assert.That(await SqlSupervisorAndBatchStore.LoadLaunchOutputAsync(fixture.Documents, launch.LaunchId, ct)).IsNull();
    }

    private static Task<Fixture> ManagedWorkerFixtureAsync(
        Func<int, JobAttemptContext, CancellationToken, ValueTask<int>> run, IManagedRecoveryHighWater? floor = null) =>
        Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: run,
            configureProducer: services => services.AddBifrostManagedRecovery(options =>
            {
                options.Installation = $"local-{Guid.NewGuid():N}";
                options.Acknowledgment = ManagedCommitAcknowledgment.Synchronous;
                options.AutomaticFailover = true;
                options.RecoveryWindow = TimeSpan.FromDays(7);
                options.HighWater = floor ?? new FileManagedRecoveryHighWater(ManagedRecoveryFixture.HighWaterDirectory());
            }));

    private sealed class ObservedWorkerFloor(string path) : IManagedRecoveryHighWater
    {
        private readonly FileManagedRecoveryHighWater store = new(path);
        private readonly TaskCompletionSource observed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private long expected = long.MaxValue;

        internal Task ReadAfterTakeover => this.observed.Task;

        internal void Expect(long value) => Volatile.Write(ref this.expected, value);

        public async ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default)
        {
            var floor = await this.store.ReadAsync(installation, cancellationToken);
            if (floor == Volatile.Read(ref this.expected))
            {
                this.observed.TrySetResult();
            }

            return floor;
        }

        public ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default) =>
            this.store.WriteAsync(epoch, cancellationToken);
    }

    private static async Task<IsolatedWorkerLaunch> AdvanceLocalWorkerAsync(Fixture fixture, SupervisedClaim claim, CancellationToken token)
    {
        var id = (await fixture.Supervisor.AdvanceAsync(claim, token)).LaunchId ?? throw new InvalidOperationException("Missing launch.");
        var saved = await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, id, token);
        return new(saved?.Request ?? throw new InvalidOperationException("Missing assignment."));
    }
}
