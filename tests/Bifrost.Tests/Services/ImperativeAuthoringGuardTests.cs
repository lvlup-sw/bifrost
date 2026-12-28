// =============================================================================
// <copyright file="ImperativeAuthoringGuardTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using Bifrost.Services;

namespace Bifrost.Tests.Services;

[Property("Category", "Unit")]
public sealed class ImperativeAuthoringGuardTests
{
    private static int s_bodyEntryCount;

    [DurableBody("guard-probe", 1, "guard.v1")]
    private static async WorkflowTask<int> GuardedBodyAsync(WorkflowContext<int> workflow, int state)
    {
        Interlocked.Increment(ref s_bodyEntryCount);
        await workflow.DelayAsync("wait", TimeSpan.FromSeconds(1));
        return workflow.Finish("done", state);
    }

    [Test]
    public async Task DirectCallThrowsBeforeBodyEntry()
    {
        var before = Volatile.Read(ref s_bodyEntryCount);

        await Assert.That(() => GuardedBodyAsync(new WorkflowContext<int>(), 42))
            .Throws<InvalidOperationException>();

        await Assert.That(Volatile.Read(ref s_bodyEntryCount)).IsEqualTo(before);
    }

    [Test]
    public async Task DelegateCallThrowsBeforeBodyEntry()
    {
        var before = Volatile.Read(ref s_bodyEntryCount);
        Func<WorkflowContext<int>, int, WorkflowTask<int>> invoker = GuardedBodyAsync;

        await Assert.That(() => invoker(new WorkflowContext<int>(), 42))
            .Throws<InvalidOperationException>();

        await Assert.That(Volatile.Read(ref s_bodyEntryCount)).IsEqualTo(before);
    }

    [Test]
    public async Task ReflectionInvokeThrowsBeforeBodyEntry()
    {
        var before = Volatile.Read(ref s_bodyEntryCount);
        var method = typeof(ImperativeAuthoringGuardTests).GetMethod(
            nameof(GuardedBodyAsync),
            BindingFlags.Static | BindingFlags.NonPublic)
            ?? throw new MissingMethodException(typeof(ImperativeAuthoringGuardTests).FullName, nameof(GuardedBodyAsync));

        var exception = await Assert.That(() => method.Invoke(null, [new WorkflowContext<int>(), 42]))
            .Throws<TargetInvocationException>();

        await Assert.That(exception!.InnerException).IsTypeOf<InvalidOperationException>();
        await Assert.That(Volatile.Read(ref s_bodyEntryCount)).IsEqualTo(before);
    }

    [Test]
    public async Task ContextIntrinsicsThrowWhenInvokedDirectly()
    {
        var context = new WorkflowContext<int>();

        await Assert.That(() => { _ = context.DelayAsync("wait", TimeSpan.FromSeconds(1)); })
            .Throws<InvalidOperationException>();
        await Assert.That(() => { _ = context.ApproveAsync("review", "billing.review", TimeSpan.FromMinutes(1)); })
            .Throws<InvalidOperationException>();
        await Assert.That(() => context.Step("step", 1))
            .Throws<InvalidOperationException>();
        await Assert.That(() => context.Finish("done", 1))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task DurableBodyAttributeValidatesArguments()
    {
        var valid = new DurableBodyAttribute("reminder", 1, "invoice.v1");
        await Assert.That(valid.Key).IsEqualTo("reminder");
        await Assert.That(valid.Version).IsEqualTo(1);
        await Assert.That(valid.StateSchema).IsEqualTo("invoice.v1");

        await Assert.That(() => new DurableBodyAttribute("reminder", 0, "invoice.v1"))
            .Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => new DurableBodyAttribute("reminder", 1, " "))
            .Throws<ArgumentException>();
    }
}
