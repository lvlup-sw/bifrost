namespace Bifrost.Contracts;

/// <summary>A versioned workflow declaration and the schema of its normalized initial state.</summary>
public sealed record WorkflowHandle<TState>(string Service, string Workflow, int Version, string StateSchema);

/// <summary>The pinned workflow lineage returned even when no job has been issued yet.</summary>
public sealed record WorkflowStartReceipt(string Tenant, string Scope, long Generation, string Service,
    string Workflow, int Version, string GraphDigest, string ActivationId)
{
    /// <summary>The first issued invocation, when the workflow started by issuing a job.</summary>
    public Guid? FirstInvocation { get; init; }
}

/// <summary>The admission decision for a delivery. Execution can still be pending after acceptance.</summary>
#if NET11_0_OR_GREATER
public closed record WorkflowStartResult
#else
public abstract record WorkflowStartResult
#endif
{
    private WorkflowStartResult() { }

    /// <summary>A new admission or an authorized replay of its original receipt.</summary>
    public sealed record Accepted(WorkflowStartReceipt Receipt, bool Replayed) : WorkflowStartResult;

    /// <summary>The reason the coordinator declined this start.</summary>
    public sealed record Rejected(JobStartFailure Reason) : WorkflowStartResult;
}

/// <summary>A producer bound to a trusted application scope and coordinator activation.</summary>
public interface IWorkflowClient
{
    /// <summary>Starts a workflow from normalized initial state or replays the original admission for this delivery.</summary>
    ValueTask<WorkflowStartResult> StartWorkflowAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default);
}
