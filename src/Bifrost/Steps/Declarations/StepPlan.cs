using System.Collections;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Bifrost.Contracts.Generated;

namespace Bifrost.Steps.Declarations;

/// <summary>Ordered, typed declaration of a Wolverine step workflow. The first and last elements are typed steps.</summary>
/// <typeparam name="TState">The workflow state type.</typeparam>
[CollectionBuilder(typeof(StepPlanCollection), nameof(StepPlanCollection.Create))]
public sealed class StepPlan<TState> : IReadOnlyList<StepPlanNode<TState>>
    where TState : class, IWorkflowState
{
    /// <summary>Gets the main path in execution order.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }

    /// <inheritdoc />
    public int Count => Steps.Length;

    /// <inheritdoc />
    public StepPlanNode<TState> this[int index] => Steps[index];

    /// <summary>Builds a fresh workflow definition from the current descriptor values.</summary>
    /// <param name="name">The workflow name.</param>
    /// <returns>The compiled <see cref="WorkflowDefinition{TState}"/>.</returns>
    public WorkflowDefinition<TState> Compile(string name) => new StepPlanCompiler<TState>().Compile(name, Steps);

    /// <summary>Returns an enumerator over the declared workflow steps.</summary>
    /// <returns>An enumerator over <see cref="Steps"/>.</returns>
    public ImmutableArray<StepPlanNode<TState>>.Enumerator GetEnumerator() => Steps.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<StepPlanNode<TState>> IEnumerable<StepPlanNode<TState>>.GetEnumerator() =>
        ((IEnumerable<StepPlanNode<TState>>)Steps).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Steps).GetEnumerator();
}

/// <summary>Collection-expression factory for <see cref="StepPlan{TState}"/>.</summary>
public static class StepPlanCollection
{
    /// <summary>Creates a <see cref="StepPlan{TState}"/> from an ordered span of step declarations.</summary>
    /// <typeparam name="TState">The workflow state type.</typeparam>
    /// <param name="items">The ordered step declarations.</param>
    /// <returns>A constructed <see cref="StepPlan{TState}"/>.</returns>
    public static StepPlan<TState> Create<TState>(ReadOnlySpan<StepPlanNode<TState>> items)
        where TState : class, IWorkflowState =>
        new() { Steps = [.. items] };
}

/// <summary>A declaration within a typed workflow path.</summary>
public abstract class StepPlanNode<TState> where TState : class, IWorkflowState
{
    private protected StepPlanNode() { }

    internal abstract void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler);

    internal InvalidOperationException UnsupportedScope(StepPlanPath<TState> path) =>
        new($"{GetType().Name} is unavailable in the {path.Kind} path.");
}

/// <summary>Runs a registered workflow step.</summary>
public sealed partial class RunStep<TState, TStep> : StepPlanNode<TState>
    where TState : class, IWorkflowState where TStep : class, IWorkflowStep<TState>
{
    /// <summary>Gets the optional occurrence name.</summary>
    public string? InstanceName { get; init; }
    /// <summary>Gets the policies and bindings for this occurrence.</summary>
    public StepOptions<TState>? Options { get; init; }
}

/// <summary>Runs an inline delegate as a named intermediate step.</summary>
public sealed partial class InlineStep<TState> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the step name.</summary>
    public required string Name { get; init; }
    /// <summary>Gets the in-process implementation.</summary>
    public required StepDelegate<TState> Run { get; init; }
}

/// <summary>Repeats a named body until its condition is satisfied or its iteration limit is reached.</summary>
public sealed partial class Repeat<TState> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the loop name.</summary>
    public required string Name { get; init; }
    /// <summary>Gets the exit condition.</summary>
    public required Func<TState, bool> Until { get; init; }
    /// <summary>Gets the ordered loop body.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Body { get; init; }
    /// <summary>Gets the iteration ceiling.</summary>
    public int MaxIterations { get; init; } = 100;
}

/// <summary>Evaluates ordered boolean predicate cases and an optional fallback path.</summary>
public sealed partial class GuardSwitch<TState> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the ordered predicate cases.</summary>
    public required ImmutableArray<GuardCase<TState>> Cases { get; init; }

    /// <summary>Gets the optional fallback path executed when no guard holds.</summary>
    public ImmutableArray<StepPlanNode<TState>> Otherwise { get; init; }
}

/// <summary>One boolean guard case in a <see cref="GuardSwitch{TState}"/>.</summary>
public sealed class GuardCase<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the optional case label.</summary>
    public string? Label { get; init; }

    /// <summary>Gets the boolean guard predicate.</summary>
    public required Func<TState, bool> Guard { get; init; }

    /// <summary>Gets the selected path executed when <see cref="Guard"/> holds.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }
}

/// <summary>Selects a matching case or the default path.</summary>
public sealed partial class Choose<TState, TValue> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the discriminator.</summary>
    public required Func<TState, TValue> Select { get; init; }
    /// <summary>Gets the ordered cases.</summary>
    public required ImmutableArray<Choice<TState, TValue>> Cases { get; init; }
}

/// <summary>One branch case. Omitting Value declares the default case.</summary>
public sealed class Choice<TState, TValue> where TState : class, IWorkflowState
{
    /// <summary>Gets the discriminator value to match, including an explicitly supplied default value.</summary>
    public TValue? Value
    {
        get;
        init
        {
            field = value;
            HasValue = true;
        }
    }

    internal bool HasValue { get; private init; }
    /// <summary>Gets the selected path.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }

    /// <summary>Converts a type-inferred default branch choice into a typed <see cref="Choice{TState, TValue}"/>.</summary>
    /// <param name="choice">The untyped default branch choice.</param>
    public static implicit operator Choice<TState, TValue>(DefaultChoice<TState> choice) =>
        new() { Steps = choice.Steps };
}

/// <summary>Represents a fallback branch case before target-typing to the switch discriminator type.</summary>
/// <typeparam name="TState">The workflow state type.</typeparam>
public readonly struct DefaultChoice<TState>
    where TState : class, IWorkflowState
{
    internal DefaultChoice(ImmutableArray<StepPlanNode<TState>> steps)
    {
        Steps = steps;
    }

    /// <summary>Gets the selected fallback path.</summary>
    public ImmutableArray<StepPlanNode<TState>> Steps { get; }
}

/// <summary>Runs parallel paths followed by a typed join.</summary>
public sealed partial class ParallelPaths<TState, TJoin> : StepPlanNode<TState>
    where TState : class, IWorkflowState where TJoin : class, IWorkflowStep<TState>
{
    /// <summary>Gets the fork arms in declaration order.</summary>
    public required ImmutableArray<ImmutableArray<StepPlanNode<TState>>> Paths { get; init; }
    /// <summary>Gets the join step configuration.</summary>
    public StepOptions<TState>? Options { get; init; }
}

/// <summary>Declares the workflow or fork arm's failure handler.</summary>
public sealed partial class OnFailure<TState> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the ordered handler path.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }
}

/// <summary>Completes a branch or handler.</summary>
public sealed partial class Complete<TState> : StepPlanNode<TState> where TState : class, IWorkflowState;

/// <summary>Rejoins the main path from a branch.</summary>
public sealed partial class Rejoin<TState> : StepPlanNode<TState> where TState : class, IWorkflowState;

/// <summary>Declares a diagnostic fork attached to named workflow steps.</summary>
public sealed partial class DiagnosticFork<TState> : StepPlanNode<TState> where TState : class, IWorkflowState
{
    /// <summary>Gets the allowed anchor step identities.</summary>
    public required ImmutableArray<string> Anchors { get; init; }
    /// <summary>Gets the permitted triggers and their evidence requirements.</summary>
    public required ImmutableArray<DiagnosticTrigger> Triggers { get; init; }
    /// <summary>Gets the compensation seed step.</summary>
    public required string CompensationSeed { get; init; }
    /// <summary>Gets the upper bound on forks.</summary>
    public required int MaxForks { get; init; }
}

/// <summary>Identifies one diagnostic trigger and the fields required to support it.</summary>
public sealed class DiagnosticTrigger
{
    /// <summary>Gets the trigger kind.</summary>
    public required ForkTrigger Trigger { get; init; }
    /// <summary>Gets the required evidence field names.</summary>
    public required ImmutableArray<string> Evidence { get; init; }
}
