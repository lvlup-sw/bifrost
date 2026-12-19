using System.Runtime.InteropServices;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>
/// The checks that the local runner applies to a format 4 program: the budget of each transition (DR-4), the check of each
/// application input at ingestion and of each new state before it is committed, and the decision failure that ends a run
/// in review when one of them refuses (DR-5). A legacy catalog gets none of them.
/// </summary>
public sealed partial class LocalWorkflowRunner
{
    /// <summary>The failure code of a job result that does not fit its pinned result schema.</summary>
    internal const string InvalidResultCode = "invalid-result";

    /// <summary>
    /// Gets a value that makes the expired-dispatch fold ignore the budget that is left, and fold each expired dispatch
    /// into the same transition up to the hop limit. Only a test sets it, as a broken control: a fold that does not ask
    /// <see cref="PortableBudget.Fits"/> can pass the limit of one transition.
    /// </summary>
    internal bool FoldIgnoresBudget { get; init; }

    /// <summary>Makes the budget of a meter current for one synchronous part of a transition. Without a meter, it does nothing.</summary>
    private static PortableBudget.Scope Enter(TransitionMeter? meter) => meter is null ? default : meter.Enter();

    /// <summary>
    /// Checks an application input of a format 4 program once, when it arrives: against its schema when the program pins
    /// it, and for size, repeated names, U+0000 and exponents. A legacy catalog accepts every input here.
    /// </summary>
    private PortableInputFault? CheckIngested(string tenant, string schema, JsonElement value)
    {
        if (!this.portable)
        {
            return null;
        }

        if (this.functions is PortableFunctions program)
        {
            return program.CheckIngested(schema, JsonMarshal.GetRawUtf8Value(value));
        }

        using var lease = this.programs!.Acquire(new PortableProgramKey(tenant, this.service.Digest, PortableProgramCache.SemanticsVersion), this.service);
        return lease.Functions.CheckIngested(schema, JsonMarshal.GetRawUtf8Value(value));
    }

    /// <summary>
    /// Follows the transitions of one run of a format 4 program. It holds the budget of the transition that runs, the last
    /// state that was committed, the node where that state was committed and the input that began the transition.
    /// A transition begins at the entry of a run and at each outcome of a boundary: a job outcome, an approval decision, a
    /// signal, a timer, a child or the arms of a fork. It ends at the next boundary, where the new state is checked and
    /// committed. A fork arm has its own meter, because the arms run at the same time.
    /// </summary>
    /// <param name="digest">The digest of the program.</param>
    /// <param name="node">The key of the entry node.</param>
    /// <param name="state">The first state.</param>
    private sealed class TransitionMeter(string digest, string node, JsonElement state)
    {
        private PortableBudget budget = new();
        private int hops;
        private string input = "start input";

        /// <summary>Gets the last state that was committed. A decision failure keeps it, because the input was not consumed.</summary>
        public JsonElement Committed { get; private set; } = state;

        /// <summary>Gets the key of the node where the last state was committed.</summary>
        public string Node { get; private set; } = node;

        /// <summary>Gives the meter of a fork arm, which starts from the state that this meter committed at the fork.</summary>
        /// <param name="label">The label of the arm.</param>
        /// <returns>The meter of the arm.</returns>
        public TransitionMeter Arm(string label) => new(digest, this.Node, this.Committed) { input = "fork arm '" + label + "'" };

        /// <summary>
        /// Checks the state at a boundary against the state schema and the size limit, and commits it when it fits.
        /// The transition goes on with the preparation at the boundary, so the budget does not change.
        /// </summary>
        /// <param name="planner">The planner of the workflow.</param>
        /// <param name="at">The key of the boundary node, or null when the run ends on an edge without a target.</param>
        /// <param name="next">The new state.</param>
        /// <returns>The reason of the refusal, or null when the state is committed.</returns>
        public string? Commit(WorkflowPlanner planner, string? at, JsonElement next)
        {
            var program = (PortableFunctions)planner.Functions;
            if (program.CheckIngested(planner.Table.StateSchema, JsonMarshal.GetRawUtf8Value(next)) is { } fault)
            {
                return $"the new state does not fit the state schema '{planner.Table.StateSchema}': {fault}";
            }

            this.Committed = next;
            this.Node = at ?? this.Node;
            return null;
        }

        /// <summary>Begins the budget of a new transition at an outcome of a boundary.</summary>
        /// <param name="outcome">The input that begins the transition, for the reason of a decision failure.</param>
        public void Begin(string outcome)
        {
            this.budget = new PortableBudget();
            this.hops = 0;
            this.input = outcome;
        }

        /// <summary>
        /// Joins the failure of an expired dispatch to the transition that runs, when its worst case still fits the budget
        /// that is left and the fold has hops left (DR-4). Otherwise the hop begins a new transition, so the fold never
        /// causes a limit failure.
        /// </summary>
        /// <param name="bound">The worst case of the hop, from the cost model.</param>
        /// <param name="ignoreBudget">True only for the broken control of a test.</param>
        /// <param name="outcome">The input of the hop.</param>
        public void Fold(PortableHopBound bound, bool ignoreBudget, string outcome)
        {
            if (this.hops < PortableLimits.MaximumFoldHops && (ignoreBudget || this.budget.Fits(bound)))
            {
                this.hops++;
                this.input = outcome;
                return;
            }

            this.Begin(outcome);
        }

        /// <summary>Makes the budget current on this thread for one synchronous part of the transition.</summary>
        /// <returns>The scope.</returns>
        public PortableBudget.Scope Enter() => this.budget.Enter();

        /// <summary>Ends the run in review with the last committed state.</summary>
        /// <param name="reason">The fault or the limit.</param>
        /// <param name="tracker">The visits of the run.</param>
        /// <param name="what">The input that was refused, or null for the input that began the transition.</param>
        /// <returns>The result of the run.</returns>
        public LocalWorkflowJsonResult Review(string reason, VisitTracker tracker, string? what = null) =>
            new(EdgeKind.ReviewRequired, this.Committed, tracker.Snapshot(), RolledBack: false)
            {
                ReviewReason = $"Program {digest}, node '{this.Node}': {reason}. Input: {what ?? this.input}.",
            };

        /// <summary>Ends the run in review after a fault of an expression or a limit of the budget.</summary>
        /// <param name="fault">The fault.</param>
        /// <param name="tracker">The visits of the run.</param>
        /// <returns>The result of the run.</returns>
        public LocalWorkflowJsonResult Review(PortableEvaluationException fault, VisitTracker tracker) =>
            this.Review(fault.Kind + ": " + fault.Message, tracker);
    }
}

/// <summary>
/// Ends a run of a format 4 program in review from inside a visit (DR-5). The runner catches it where the run is metered
/// and gives the last committed state with the reason and the refused input, so the visit is held for review and is not
/// rolled back.
/// </summary>
/// <param name="reason">The reason of the decision failure.</param>
/// <param name="input">The input that was refused, kept as evidence.</param>
internal sealed class PortableReviewException(string reason, string input) : InvalidOperationException(reason)
{
    /// <summary>Gets the input that was refused.</summary>
    public string Input { get; } = input;
}
