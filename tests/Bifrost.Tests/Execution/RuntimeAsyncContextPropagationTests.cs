// =============================================================================
// <copyright file="RuntimeAsyncContextPropagationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Execution;

namespace Bifrost.Tests.Execution;

/// <summary>
/// Verifies <see cref="Activity.Current"/> and <see cref="AsyncLocal{T}"/> flow and
/// copy-on-write isolation across <c>async Task</c>, <c>async ValueTask</c>, and
/// custom <see cref="ResettableWakeSignal"/> boundaries under both <c>net10.0</c>
/// state machines and <c>net11.0</c> <c>runtime-async=on</c>.
/// </summary>
public sealed class RuntimeAsyncContextPropagationTests
{
    private const string ActivitySourceName = "Bifrost.Tests.RuntimeAsyncContext";

    private static readonly ActivitySource Source = new(ActivitySourceName);

    [Test]
    public async Task AsyncTaskAndValueTaskChain_PreservesActivityAndAsyncLocalAcrossAwaits()
    {
        using var listener = CreateAllListener();
        var local = new AsyncLocal<string?>();
        local.Value = "outer-tenant";

        using var root = Source.StartActivity("root-op");
        await Assert.That(root).IsNotNull();
        string expectedTraceId = root!.TraceId.ToString();

        var (observedLocal, observedTraceId) = await HopThroughTaskAndValueTaskAsync(local);

        await Assert.That(observedLocal).IsEqualTo("outer-tenant");
        await Assert.That(observedTraceId).IsEqualTo(expectedTraceId);
        await Assert.That(local.Value).IsEqualTo("outer-tenant");
        await Assert.That(Activity.Current).IsEqualTo(root);
    }

    [Test]
    public async Task CalleeMutation_DoesNotLeakAsyncLocalOrActivityToCaller()
    {
        using var listener = CreateAllListener();
        var local = new AsyncLocal<string?>();
        local.Value = "caller-value";

        using var callerActivity = Source.StartActivity("caller-op");
        await Assert.That(callerActivity).IsNotNull();

        await MutateContextInCalleeAsync(local);

        await Assert.That(local.Value).IsEqualTo("caller-value");
        await Assert.That(Activity.Current).IsEqualTo(callerActivity);
    }

    [Test]
    public async Task ResettableWakeSignal_RestoresWaiterContextWhenPulsedFromForeignContext()
    {
        using var listener = CreateAllListener();
        var local = new AsyncLocal<string?>();
        local.Value = "waiter-context";

        using var waiterActivity = Source.StartActivity("waiter-op");
        await Assert.That(waiterActivity).IsNotNull();

        var signal = new ResettableWakeSignal();
        long ticket = signal.PrepareWait();

        // Suspend the waiter first, so the pulse must resume a parked continuation.
        var wait = signal.WaitAsync(ticket);
        await Assert.That(wait.IsCompleted).IsFalse();

        // Pulse from a thread-pool work item with an intentionally different ExecutionContext.
        var signaler = Task.Run(() =>
        {
            local.Value = "signaler-context-must-not-bleed";
            using var signalerActivity = Source.StartActivity("signaler-op");
            signal.Pulse();
        });

        await wait;
        await signaler;

        await Assert.That(local.Value).IsEqualTo("waiter-context");
        await Assert.That(Activity.Current).IsEqualTo(waiterActivity);
    }

    [Test]
    public async Task ConcurrentBranches_KeepDistinctAsyncLocalAndActivityScopes()
    {
        using var listener = CreateAllListener();
        var local = new AsyncLocal<string?>();

        Task<(string? Local, string? OperationName)> RunBranchAsync(int index) =>
            Task.Run(async () =>
            {
                local.Value = $"branch-{index}";
                using var branchActivity = Source.StartActivity($"branch-op-{index}");
                await Task.Yield();
                await Task.Delay(5);
                return ((string?)local.Value, Activity.Current?.OperationName);
            });

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(RunBranchAsync));

        for (int i = 0; i < results.Length; i++)
        {
            await Assert.That(results[i].Local).IsEqualTo($"branch-{i}");
            await Assert.That(results[i].OperationName).IsEqualTo($"branch-op-{i}");
        }
    }

    private static ActivityListener CreateAllListener()
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private static async Task<(string? Local, string? TraceId)> HopThroughTaskAndValueTaskAsync(AsyncLocal<string?> local)
    {
        await Task.Yield();
        return await InnerValueTaskAsync(local);
    }

    private static async ValueTask<(string? Local, string? TraceId)> InnerValueTaskAsync(AsyncLocal<string?> local)
    {
        await Task.Delay(5);
        return (local.Value, Activity.Current?.TraceId.ToString());
    }

    private static async Task MutateContextInCalleeAsync(AsyncLocal<string?> local)
    {
        await Task.Yield();
        local.Value = "mutated-in-callee";
        using var nested = Source.StartActivity("nested-op");
        await Task.Delay(5);
        await Assert.That(local.Value).IsEqualTo("mutated-in-callee");
        await Assert.That(Activity.Current).IsEqualTo(nested);
    }
}
