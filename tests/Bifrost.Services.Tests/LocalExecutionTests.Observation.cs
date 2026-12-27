using Microsoft.Extensions.Time.Testing;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    [Arguments(PoolOrdering.TenantRotation)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority)]
    public async Task ObservationIsScopedAndCannotBlockDispatchOrAlterHandlerFailure(PoolOrdering ordering)
    {
        using var timeout = new CancellationTokenSource(Timeout);
        var fixture = Compile(ordering);
        var limits = Limits(4, 1, 1);
        limits["shared"] = limits["shared"] with { Observation = new() { SubscriberLimit = 4, BufferPerSubscriber = 2, DeadLetterCapacity = 2, IncludePayload = true } };
        var clock = new FakeTimeProvider(Start);
        var worker = Bind(fixture, (_, input, _) => input == "fail"
            ? ValueTask.FromException<string>(new InvalidOperationException("handler failed"))
            : ValueTask.FromResult(input));
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        var observer = local.GetPoolObserver("shared") ?? throw new InvalidOperationException("Expected non-null value.");
        using var slow = observer.SubscribeWork("a");
        using var scaling = observer.SubscribeScaling();
        using var foreign = observer.SubscribeWork("b");
        var failedRequest = Request("a", "fail", clock);
        using var correlated = observer.SubscribeWork("a", failedRequest.InvocationId);
        Assert.Throws<InvalidOperationException>(() => observer.SubscribeWork("c"));

        local.SetPoolConcurrencyTarget("shared", 0);
        var ticket = local.TryDispatch(fixture.First, failedRequest).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        for (int i = 0; i < 4; ++i)
        {
            var rejected = local.TryDispatch(fixture.First, Request("a", $"rejected-{i}", clock));
            await Assert.That(rejected.Outcome).IsEqualTo(LocalAdmissionOutcome.TenantFull);
        }

        local.SetPoolConcurrencyTarget("shared", 1);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ticket.Completion.WaitAsync(Timeout));
        await local.DisposeAsync();
        var observed = await slow.ReadAllAsync(timeout.Token).ToListAsync(timeout.Token);
        await Assert.That(observed.Cast<LocalWorkNotification>().Select(e => (e.State ?? throw new InvalidOperationException("Expected non-null value."))).ToArray())
            .IsEquivalentTo([LocalWorkState.Running, LocalWorkState.Failed]);
        await Assert.That(slow.Dropped).IsEqualTo(5L);
        await Assert.That(await foreign.ReadAllAsync(timeout.Token).CountAsync(timeout.Token)).IsEqualTo(0);
        var matching = await correlated.ReadAllAsync(timeout.Token).OfType<LocalWorkNotification>().ToListAsync(timeout.Token);
        await Assert.That(matching.All(e => e.WorkId == ticket.WorkId && e.InvocationId == failedRequest.InvocationId)).IsTrue();
        var targetChanges = await scaling.ReadAllAsync(timeout.Token).OfType<LocalScalingNotification>().ToListAsync(timeout.Token);
        await Assert.That(targetChanges.Select(e => e.Target).ToArray()).IsEquivalentTo([0, 1]);
        var deadLetters = observer.ReadDeadLetters("a");
        await Assert.That(deadLetters.All(item => item.Captured)).IsTrue();
        await Assert.That(matching.Last().Captured).IsTrue();
        await Assert.That(deadLetters[0].WorkId).IsNull();
        await Assert.That(deadLetters[0].AttemptCount).IsEqualTo(0);
        await Assert.That(deadLetters[2].AttemptCount).IsEqualTo(1);
        await Assert.That(deadLetters[0].Payload).IsEqualTo("rejected-2");
        await Assert.That(deadLetters[2].Payload).IsEqualTo("fail");
        await Assert.That(deadLetters[2].State).IsEqualTo(LocalWorkState.Failed);
        await Assert.That(observer.EvictedDeadLetters).IsEqualTo(2L);
        await Assert.That(observer.ReadDeadLetters("b").Count).IsEqualTo(0);
    }

    [Test]
    public async Task CancelledReaderDetachesAndMetadataOnlyCaptureOmitsThePayload()
    {
        var fixture = Compile();
        var limits = Limits(4, 1, 1);
        limits["shared"] = limits["shared"] with { Observation = new() { SubscriberLimit = 1, BufferPerSubscriber = 8, DeadLetterCapacity = 1 } };
        var clock = new FakeTimeProvider(Start);
        var worker = Bind(fixture, (_, input, _) => ValueTask.FromResult(input));
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        var observer = local.GetPoolObserver("shared") ?? throw new InvalidOperationException("Expected non-null value.");
        using var cancellation = new CancellationTokenSource();
        using var first = observer.SubscribeWork("a");
        await using var reader = first.ReadAllAsync(cancellation.Token).GetAsyncEnumerator();
        var pending = reader.MoveNextAsync().AsTask();
        await cancellation.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() => pending.WaitAsync(Timeout));
        using var next = observer.SubscribeWork("a");
        local.SetPoolConcurrencyTarget("shared", 0);
        var accepted = local.TryDispatch(fixture.First, Request("a", "sensitive", clock));
        local.TryDispatch(fixture.First, Request("a", "private", clock));
        await Assert.That(observer.ReadDeadLetters("a").Single().Payload).IsNull();
        local.SetPoolConcurrencyTarget("shared", 1);
        await Assert.That(await (accepted.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout)).IsEqualTo("sensitive");
    }
}
