namespace Bifrost.Services.Routes;

/// <summary>Declares an entry or the outgoing edges of any named node.</summary>
public abstract partial class WorkflowRoute<TState>
{
    /// <summary>Starts at a node that can follow a single successor.</summary>
    public SuccessRoute<TState> StartWith(WorkflowNode node) => throw new NotSupportedException();
    /// <summary>Starts at a fork.</summary>
    public ForkRoute StartWith(Fork fork) => throw new NotSupportedException();
    /// <summary>Starts at an ordered branch.</summary>
    public BranchRoute<TState> StartWith(Branch branch) => throw new NotSupportedException();
    /// <summary>Starts at a bounded loop.</summary>
    public LoopRoute StartWith(Loop<TState> loop) => throw new NotSupportedException();
    /// <summary>Starts at a join.</summary>
    public JoinRoute<TState> StartWith(Join join) => throw new NotSupportedException();
    /// <summary>Starts at an external signal wait.</summary>
    public SignalRoute<TState> StartWith<TPayload>(Signal<TState, TPayload> signal) => throw new NotSupportedException();
    /// <summary>Declares the successor of a step, sleep, or child call.</summary>
    public SuccessRoute<TState> From(WorkflowNode node) => throw new NotSupportedException();
    /// <summary>Declares the approved and rejected paths.</summary>
    public ApprovalRoute<TState> From(Approval approval) => throw new NotSupportedException();
    /// <summary>Declares the signaled and optional timed-out paths.</summary>
    public SignalRoute<TState> From<TPayload>(Signal<TState, TPayload> signal) => throw new NotSupportedException();
    /// <summary>Declares job outcome destinations.</summary>
    public DispatchRoute<TState> From<TRequest, TResult>(Dispatch<TState, TRequest, TResult> dispatch) => throw new NotSupportedException();
    /// <summary>Declares the fork's arms in order.</summary>
    public ForkRoute From(Fork fork) => throw new NotSupportedException();
    /// <summary>Declares guards and a fallback in evaluation order.</summary>
    public BranchRoute<TState> From(Branch branch) => throw new NotSupportedException();
    /// <summary>Declares the bounded loop's body and exit.</summary>
    public LoopRoute From(Loop<TState> loop) => throw new NotSupportedException();
    /// <summary>Declares the join's arrival requirement and successor.</summary>
    public JoinRoute<TState> From(Join join) => throw new NotSupportedException();
}

/// <summary>Sets the rejected destination or completes that path on rejection.</summary>
public abstract partial class ApprovalRoute<TState>
{
    /// <summary>Sets a named or implicit destination with an optional portable edge label.</summary>
    public SuccessRoute<TState> IfRejectedOrTimedOut(WorkflowNode? target = null, string label = "rejected") => throw new NotSupportedException();
}

/// <summary>Continues a path with an optional explicit edge label.</summary>
public abstract partial class SuccessRoute<TState>
{
    /// <summary>Continues to a named node. The default label follows the source node's disposition.</summary>
    public SuccessRoute<TState> Then(WorkflowNode target, string? label = null) => throw new NotSupportedException();
    /// <summary>Continues to an external signal wait.</summary>
    public SignalRoute<TState> Then<TPayload>(Signal<TState, TPayload> signal, string? label = null) => throw new NotSupportedException();
    /// <summary>Enters an explicit terminal through a named edge.</summary>
    public void FinishWith(End<TState> end, string label) => throw new NotSupportedException();
    /// <summary>Completes the selected path directly with a null target.</summary>
    public void Complete(string? label = null) => throw new NotSupportedException();
}

/// <summary>Declares the optional timeout destination before continuing the signaled path.</summary>
public abstract class SignalRoute<TState> : SuccessRoute<TState>
{
    /// <summary>Sets a named or implicit timeout destination with an optional portable edge label.</summary>
    public SignalRoute<TState> IfTimedOut(WorkflowNode? target = null, string label = "timed-out") => throw new NotSupportedException();
}

/// <summary>Declares optional dispatch outcome destinations before the success destination.</summary>
public abstract class DispatchRoute<TState> : SuccessRoute<TState>
{
    /// <summary>Handles failure or completes that path.</summary>
    public abstract DispatchRoute<TState> IfFailed(WorkflowNode? target = null, string label = "failure");
    /// <summary>Handles cancellation or completes that path.</summary>
    public abstract DispatchRoute<TState> IfCancelled(WorkflowNode? target = null, string label = "cancelled");
    /// <summary>Handles supersession or completes that path.</summary>
    public abstract DispatchRoute<TState> IfSuperseded(WorkflowNode? target = null, string label = "superseded");
    /// <summary>Routes to a review approval or keeps reconciliation suspended.</summary>
    public abstract DispatchRoute<TState> IfReviewRequired(Approval? target = null, string label = "review-required");
}

/// <summary>Declares ordered fork arms.</summary>
public abstract class ForkRoute
{
    /// <summary>Uses each destination's stable node key as its arm label.</summary>
    public abstract void ForkTo(params WorkflowNode[] targets);
    /// <summary>Uses independent portable labels for the declared arms.</summary>
    public abstract void ForkTo(params ForkArm[] arms);
}

/// <summary>Declares the incoming nodes of a join.</summary>
public abstract class JoinRoute<TState>
{
    /// <summary>Waits for each listed predecessor.</summary>
    public abstract SuccessRoute<TState> WaitFor(params WorkflowNode[] sources);
}

/// <summary>Declares ordered conditional destinations.</summary>
public abstract class BranchRoute<TState>
{
    /// <summary>Declares a labeled guard and its destination.</summary>
    public abstract BranchRoute<TState> When(string label, Func<TState, bool> guard, WorkflowNode target);
    /// <summary>Declares the fallback.</summary>
    public abstract void Otherwise(WorkflowNode target, string label = "otherwise");
}

/// <summary>Declares the bounded body and the loop exit.</summary>
public abstract class LoopRoute
{
    /// <summary>Selects the body when the guard holds and the budget permits.</summary>
    public abstract LoopExitRoute Iterate(WorkflowNode body, string label = "iterate");
}

/// <summary>Declares the destination after the loop finishes.</summary>
public abstract class LoopExitRoute
{
    /// <summary>Selects the exit after reaching the bound or when the guard fails.</summary>
    public abstract void ExitTo(WorkflowNode exit, string label = "exit");
}
