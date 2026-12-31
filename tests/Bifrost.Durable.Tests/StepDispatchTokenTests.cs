// =============================================================================
// <copyright file="StepDispatchTokenTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Tests;

/// <summary>Competing handoffs, including one that arrives after the first completed, cannot enter twice.</summary>
public sealed class StepDispatchTokenTests
{
    [Test]
    public async Task ConcurrentAndLateCopiesCannotMintASecondDispatch()
    {
        var registry = new PoolGrantRegistry();
        var run = Guid.NewGuid();
        var request = Request();
        var executor = new Counter();
        await Task.WhenAll(Enumerable.Range(0, 128).Select(_ => Task.Run(CompeteAsync)));

        async Task CompeteAsync()
        {
            var copy = request with { AttemptId = Guid.NewGuid() };
            using var dispatch = registry.TryActivate(run, 3, 1, copy.LeaseId);
            if (dispatch.IsValid)
            {
                await registry.ExecuteAsync(executor, copy, in dispatch, CancellationToken.None);
            }
        }

        await Assert.That(executor.Entries).IsEqualTo(1);
        using var late = registry.TryActivate(run, 3, 1, request.LeaseId);
        await Assert.That(late.IsValid).IsFalse();

        var rotated = request with { LeaseId = Guid.NewGuid(), AttemptNumber = 2 };
        using var next = registry.TryActivate(run, 3, 2, rotated.LeaseId);
        await Assert.That(next.IsValid).IsTrue();
        using var crossed = registry.TryActivate(Guid.NewGuid(), 3, 2, rotated.LeaseId);
        await Assert.That(crossed.IsValid).IsFalse();
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await registry.ExecuteAsync(executor, request, in next, CancellationToken.None));
        await registry.ExecuteAsync(executor, rotated, in next, CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await registry.ExecuteAsync(executor, rotated, in next, CancellationToken.None));
        await Assert.That(executor.Entries).IsEqualTo(2);

        var broken = new Counter();
        await broken.ExecuteAsync(request);
        await broken.ExecuteAsync(request);
        await Assert.That(broken.Entries).IsEqualTo(2);
    }

    private static StepExecutionRequest Request() => new()
    {
        Address = new("tenant", "run", 1, Guid.NewGuid()),
        WorkId = Guid.NewGuid(),
        LeaseId = Guid.NewGuid(),
        AttemptId = Guid.NewGuid(),
        EffectId = Guid.NewGuid(),
        ActivationId = "compiled",
        GraphDigest = "graph",
        Executable = new(new("step", 1), "handler", "artifact", "handler", "input", "result"),
        OperationKey = "carry",
        InputSchema = "in",
        InputUtf8 = "1"u8.ToArray(),
        ResultSchema = "out",
        ExpectedRunRevision = 3,
        ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1),
    };

    private sealed class Counter : IStepExecutor
    {
        internal int Entries;

        public ValueTask<StepExecutionOutcome> ExecuteAsync(StepExecutionRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.Entries);
            return ValueTask.FromResult(new StepExecutionOutcome { Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded) });
        }
    }
}
