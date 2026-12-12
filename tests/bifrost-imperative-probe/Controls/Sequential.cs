using System;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ImperativeProbe;

[Service("sequential")]
[IncludesWorkflow<Twice>]
[IncludesWorkflow<Direct>]
internal static partial class SequentialCatalog
{
    public static Pool BillingPool { get; } = new("billing");

    public static Job<int, int> Increment { get; } = new("increment", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = BillingPool,
        HandlerKey = "billing.increment",
        Recovery = JobRecovery.Idempotent,
    };
}

internal sealed record Counter(int Value, DateTimeOffset Deadline);

internal static class CounterBindings
{
    [Binding("counter.value")]
    public static int Value(Counter state) => state.Value;

    [Binding("counter.deadline")]
    public static DateTimeOffset Deadline(Counter state) => state.Deadline;

    [Binding("counter.apply")]
    public static Counter Apply(Counter state, int value) => state with { Value = value };

    [Binding("counter.review")]
    public static Counter Review(Counter state, DispatchReviewRequired review) => state;
}

#if !IMPERATIVE_BODY
[Workflow("twice", 1, "counter.v1")]
internal sealed class Twice : Workflow<Counter>
{
    public override WorkflowPlan<Counter> Flow =>
    [
        Dispatch("first", SequentialCatalog.Increment, CounterBindings.Value, CounterBindings.Deadline, CounterBindings.Apply,
            onReviewRequired: CounterBindings.Review),
        Dispatch("second", SequentialCatalog.Increment, CounterBindings.Value, CounterBindings.Deadline, CounterBindings.Apply,
            onReviewRequired: CounterBindings.Review),
        Finish("done"),
    ];
}

[Workflow("direct", 1, "counter.v1")]
internal sealed class Direct : Workflow<Counter>
{
    public override WorkflowPlan<Counter> Flow =>
    [
        Dispatch("first", SequentialCatalog.Increment, CounterBindings.Value, CounterBindings.Deadline, CounterBindings.Apply,
            onReviewRequired: CounterBindings.Review),
        Dispatch("second", SequentialCatalog.Increment, CounterBindings.Value, CounterBindings.Deadline, CounterBindings.Apply,
            onReviewRequired: CounterBindings.Review),
        Dispatch("third", SequentialCatalog.Increment, CounterBindings.Value, CounterBindings.Deadline, CounterBindings.Apply,
            onReviewRequired: CounterBindings.Review),
        Finish("done"),
    ];
}
#endif
