using System.Text.Json;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Durable.Tests;

public sealed class IsolatedWorkerStartTrackerTests
{
    [Test]
    public async Task StopDuringInProcessVerificationBarsTheLateStartUntilTheLaunchDeadline()
    {
        var clock = new FakeTimeProvider();
        var launch = NewLaunch(clock.GetUtcNow().AddDays(60));
        var authority = NewClaim(launch);
        var stop = new IsolatedWorkerStop { Scope = new(launch.Request.Address.Tenant, launch.Request.Address.Scope) };
        using var services = new ServiceCollection().BuildServiceProvider();
        using var launcher = new InProcessWorkerLauncher(new DurableWorkerHandlers([]),
            services.GetRequiredService<IServiceScopeFactory>(), clock: clock);

        var stopped = await launcher.StopAsync(launch, stop, CancellationToken.None);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(launcher.AdmitVerified(launch.Request, authority).State).IsEqualTo(IsolatedWorkerState.Stopped);

        clock.Advance(TimeSpan.FromDays(2));
        var replay = await launcher.StartAsync(launch, authority, CancellationToken.None);
        await Assert.That(replay.State).IsEqualTo(IsolatedWorkerState.Stopped);
    }

    [Test]
    public async Task InProcessDeadlineIncludesVerificationAndRearmsBeyondOneTimerWindow()
    {
        var clock = new FakeTimeProvider();
        var launch = NewLaunch(clock.GetUtcNow().AddDays(60));
        var request = launch.Request with { WorkId = Guid.NewGuid(), OperationKey = "work" };
        var claim = new SupervisedClaim(request.Address, request.WorkId, Guid.NewGuid());
        var entered = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var contract = new WorkerJobContract(request.Executable.Job, request.InputSchema, request.ResultSchema,
            new BindingReference("handler", [request.InputSchema], request.ResultSchema));
        var job = new DurableJobInvoker(contract, null, async (_, input, token) =>
        {
            Interlocked.Increment(ref calls);
            entered.TrySetResult(token);
            await DeterministicLatch.WaitUntilCanceledAsync(token);
            return input;
        });
        using var services = new ServiceCollection().BuildServiceProvider();
        using var launcher = new InProcessWorkerLauncher(new DurableWorkerHandlers([(request.ActivationId, job)]),
            services.GetRequiredService<IServiceScopeFactory>(), clock: clock);

        clock.Advance(TimeSpan.FromHours(1));
        var expired = request with { ExecutionDeadline = clock.GetUtcNow() };
        await Assert.That(launcher.AdmitVerified(expired, claim).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(launcher.AdmitVerified(request, claim).State).IsEqualTo(IsolatedWorkerState.Running);
        var token = await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(launcher.AdmitVerified(request, claim).State).IsEqualTo(IsolatedWorkerState.Running);
        clock.Advance(TimeSpan.FromDays(59));
        await Assert.That(token.IsCancellationRequested).IsFalse();
        clock.Advance(TimeSpan.FromHours(23));
        await Assert.That(token.IsCancellationRequested).IsTrue();
        await Assert.That(await launcher.ShutdownAsync(CancellationToken.None)).IsTrue();
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);
    }

    [Test]
    public async Task SlowCreateHandsOffOnceDeliversLateReferenceAndFallsBackToProviderRecovery()
    {
        await using var tracker = new IsolatedWorkerStartTracker(TimeSpan.FromMilliseconds(50));
        var launch = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var authority = NewClaim(launch);
        var gate = new TaskCompletionSource<IsolatedWorkerObservation>(TaskCreationOptions.RunContinuationsAsynchronously);
        int createCalls = 0;

        var start1 = tracker.StartAsync(launch, authority, async (_, _, _) =>
        {
            Interlocked.Increment(ref createCalls);
            return await gate.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }, CancellationToken.None).AsTask();
        var start2 = tracker.StartAsync(launch, authority, async (_, _, _) =>
        {
            Interlocked.Increment(ref createCalls);
            return await gate.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }, CancellationToken.None).AsTask();

        var results = await Task.WhenAll(start1, start2);
        await Assert.That(Volatile.Read(ref createCalls)).IsEqualTo(1);
        await Assert.That(results[0].State).IsEqualTo(IsolatedWorkerState.Running);
        await Assert.That(results[1].State).IsEqualTo(IsolatedWorkerState.Running);
        await Assert.That(tracker.TrackedCount).IsEqualTo(1);

        int recoveryCalls = 0;
        var inFlightLookup = await tracker.LookupAsync(launch, (_, _) =>
        {
            Interlocked.Increment(ref recoveryCalls);
            return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Missing));
        }, CancellationToken.None);
        await Assert.That(inFlightLookup.State).IsEqualTo(IsolatedWorkerState.Running);
        await Assert.That(Volatile.Read(ref recoveryCalls)).IsEqualTo(0);

        gate.SetResult(new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait)
        {
            ExternalReference = "agency-job-99",
            RecheckAt = DateTimeOffset.UtcNow.AddMinutes(2),
        });

        IsolatedWorkerObservation delivered = new(IsolatedWorkerState.Running);
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (delivered.State == IsolatedWorkerState.Running && DateTimeOffset.UtcNow < deadline)
        {
            delivered = await tracker.LookupAsync(launch, (_, _) =>
            {
                Interlocked.Increment(ref recoveryCalls);
                return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Missing));
            }, CancellationToken.None);
            if (delivered.State == IsolatedWorkerState.Running)
            {
                await Task.Yield();
            }
        }

        await Assert.That(delivered.State).IsEqualTo(IsolatedWorkerState.ExternalWait);
        await Assert.That(delivered.ExternalReference).IsEqualTo("agency-job-99");
        await Assert.That(tracker.TrackedCount).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref recoveryCalls)).IsEqualTo(0);

        var afterConsume = await tracker.LookupAsync(
            launch with { ExternalReference = "agency-job-99" },
            (l, _) =>
            {
                Interlocked.Increment(ref recoveryCalls);
                return ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait)
                {
                    ExternalReference = l.ExternalReference,
                });
            },
            CancellationToken.None);
        await Assert.That(Volatile.Read(ref recoveryCalls)).IsEqualTo(1);
        await Assert.That(afterConsume.ExternalReference).IsEqualTo("agency-job-99");
    }

    [Test]
    public async Task LatePreCreateDeferralIsAllowedOnlyWithoutProviderIdentity()
    {
        await using var tracker = new IsolatedWorkerStartTracker(TimeSpan.FromMilliseconds(25));
        var retryAt = DateTimeOffset.UtcNow.AddSeconds(30);

        var launchNoRef = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var deferred = await tracker.StartAsync(launchNoRef, NewClaim(launchNoRef), (_, _, _) =>
            ValueTask.FromResult(IsolatedWorkerObservation.Deferred(retryAt, "rate-limited")), CancellationToken.None);
        await Assert.That(deferred.State).IsEqualTo(IsolatedWorkerState.Deferred);
        await Assert.That(deferred.RecheckAt).IsEqualTo(retryAt);
        await Assert.That(tracker.TrackedCount).IsEqualTo(0);

        var launchWithRef = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var invalidDeferred = await tracker.StartAsync(launchWithRef, NewClaim(launchWithRef), (_, _, _) =>
            ValueTask.FromResult(IsolatedWorkerObservation.Deferred(retryAt, "rate-limited") with { ExternalReference = "agency-job-1" }),
            CancellationToken.None);
        await Assert.That(invalidDeferred.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(tracker.TrackedCount).IsEqualTo(0);
    }

    [Test]
    public async Task StopCancelsInFlightCreateAndPreventsStaleSuccess()
    {
        await using var tracker = new IsolatedWorkerStartTracker(TimeSpan.FromMilliseconds(25));
        var launch = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var authority = NewClaim(launch);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var running = await tracker.StartAsync(launch, authority, async (_, _, ct) =>
        {
            entered.TrySetResult();
            using var reg = ct.Register(() => canceled.TrySetResult());
            await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5));
            return new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait) { ExternalReference = "stale-job" };
        }, CancellationToken.None);
        await Assert.That(running.State).IsEqualTo(IsolatedWorkerState.Running);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var stop = new IsolatedWorkerStop { Authority = authority, Scope = new RecoveryScope("tenant-a", "scope-1") };
        var stopped = await tracker.StopAsync(launch, stop, (_, _, _) =>
            ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Stopped, ActualSpend: 0)),
            CancellationToken.None);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(tracker.TrackedCount).IsEqualTo(0);

        var lateStart = await tracker.StartAsync(launch, authority, (_, _, _) =>
            ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait) { ExternalReference = "never" }),
            CancellationToken.None);
        await Assert.That(lateStart.State).IsEqualTo(IsolatedWorkerState.Unknown);
    }

    [Test]
    public async Task ReplicaTakeoverDelegatesDirectlyToProviderRecovery()
    {
        await using var replicaA = new IsolatedWorkerStartTracker(TimeSpan.FromMilliseconds(25));
        await using var replicaB = new IsolatedWorkerStartTracker(TimeSpan.FromMilliseconds(25));
        var launch = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var createGate = new TaskCompletionSource<IsolatedWorkerObservation>(TaskCreationOptions.RunContinuationsAsynchronously);

        var onA = await replicaA.StartAsync(launch, NewClaim(launch), async (_, _, ct) =>
            await createGate.Task.WaitAsync(ct), CancellationToken.None);
        await Assert.That(onA.State).IsEqualTo(IsolatedWorkerState.Running);

        var adopted = await replicaB.LookupAsync(launch, (_, _) =>
            ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.ExternalWait) { ExternalReference = "adopted-job-7" }),
            CancellationToken.None);
        await Assert.That(adopted.State).IsEqualTo(IsolatedWorkerState.ExternalWait);
        await Assert.That(adopted.ExternalReference).IsEqualTo("adopted-job-7");

        await replicaA.DisposeAsync();
        await Assert.That(replicaA.TrackedCount).IsEqualTo(0);
    }

    [Test]
    public async Task ProviderTimeoutExceptionConsumesEntryImmediatelyAsUnknown()
    {
        await using var tracker = new IsolatedWorkerStartTracker(TimeSpan.FromSeconds(5));
        var launch = NewLaunch(DateTimeOffset.UtcNow.AddMinutes(5));
        var observed = await tracker.StartAsync(launch, NewClaim(launch), (_, _, _) =>
            ValueTask.FromException<IsolatedWorkerObservation>(new TimeoutException("provider timed out")),
            CancellationToken.None);
        await Assert.That(observed.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(tracker.TrackedCount).IsEqualTo(0);
    }

    private static IsolatedWorkerLaunch NewLaunch(DateTimeOffset deadline)
    {
        var launchId = Guid.NewGuid();
        var address = new DispatchAddress("tenant-a", "scope-1", 1, Guid.NewGuid());
        var executable = new ActivatedJobExecutable(
            new VersionedKey("agency-job", 1),
            "handler-1",
            "worker-digest",
            "handler-digest",
            "input-digest",
            "result-digest");
        var request = new IsolatedWorkerRequest(
            launchId,
            address,
            Guid.NewGuid(),
            "act-1",
            executable,
            "input.v1",
            "result.v1",
            JsonSerializer.SerializeToElement(new { value = 1 }),
            deadline,
            1);
        return new IsolatedWorkerLaunch(request);
    }

    private static SupervisedClaim NewClaim(IsolatedWorkerLaunch launch) =>
        new(launch.Request.Address, launch.Request.WorkId, Guid.NewGuid());
}
