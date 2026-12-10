namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>A tenant-owned workflow scope in the independent recovery control store.</summary>
public sealed record RecoveryScope(string Tenant, string Scope);

/// <summary>An installation epoch obtained when a host or its credentials are issued.</summary>
public sealed record RecoveryEpoch(string Installation, long Value);

/// <summary>The external writer control phase.</summary>
public enum RecoveryRuntimePhase
{
    /// <summary>Normal operation.</summary>
    Running,

    /// <summary>No new permits may be granted. Previously registered work may still be unsettled.</summary>
    Paused,

    /// <summary>Only scopes explicitly cleared by independent reconciliation may resume.</summary>
    Recovering,
}

/// <summary>A mutation boundary that cannot reuse credentials from an older epoch.</summary>
public enum RecoveryMutation
{
    /// <summary>New ingress or accepted request.</summary>
    Ingress,

    /// <summary>Admission, allocation or another claim.</summary>
    Claim,

    /// <summary>Mutation of workflow state or durable messages.</summary>
    WorkflowWrite,

    /// <summary>External worker or effect start.</summary>
    WorkerLaunch,

    /// <summary>Acceptance of a result or destination callback.</summary>
    Callback,
}

/// <summary>Snapshot of the independent write-control gate.</summary>
public sealed record RecoveryRuntimeStatus(RecoveryEpoch Epoch, RecoveryRuntimePhase Phase, long InFlight, long Uncertain)
{
    /// <summary>Gets a value indicating whether all permits have a known disposition.</summary>
    public bool WritesSettled => this.InFlight == 0 && this.Uncertain == 0;
}

/// <summary>An independently recorded mutation without a proved final disposition.</summary>
public sealed record RecoveryUnsettledMutation(RecoveryEpoch Epoch, Guid PermitId, Guid OperationId, RecoveryMutation Mutation,
    DateTimeOffset StartedAt);

/// <summary>An independently recorded permit that must be accounted for after rewind.</summary>
/// <remarks>A null scope means the original permit did not identify which scope it affected.</remarks>
public sealed record RecoveryRewindPermit(RecoveryEpoch Epoch, Guid PermitId, Guid OperationId, RecoveryScope? Scope,
    RecoveryMutation Mutation, bool Acknowledged, bool RequiresWorkloadReceipt, DateTimeOffset StartedAt);

/// <summary>Independent assertion that a former writer and its credentials have been fenced.</summary>
public sealed record RecoveryFenceEvidence(RecoveryEpoch Epoch, string EvidenceId, string RestorePointId, DateTimeOffset RestorePoint);

/// <summary>Verifies provider evidence outside the workload database and its recovery lineage.</summary>
public interface IRecoveryFenceAuthority
{
    /// <summary>Verifies former writer, session, credential and callback revocation plus the independently certified restore point.</summary>
    ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken);
}

/// <summary>Indicates that the independent gate does not authorize this mutation.</summary>
public sealed class RecoveryGateException(string message) : InvalidOperationException(message)
{
    internal RecoveryGateException(string message, bool scopeQuarantined) : this(message) =>
        this.ScopeQuarantined = scopeQuarantined;

    /// <summary>Gets whether this scope alone is closed for reconciliation.</summary>
    public bool ScopeQuarantined { get; }
}

/// <summary>Completes a registered mutation while preserving unknown outcomes for reconciliation.</summary>
public interface IRecoveryMutationPermit : IAsyncDisposable
{
    /// <summary>Records an acknowledged completion after the protected operation commits.</summary>
    ValueTask RecordCommittedAsync(CancellationToken cancellationToken = default);

    /// <summary>Records positively known rollback or refusal. Disposal alone records uncertainty.</summary>
    ValueTask RecordNoMutationAsync(CancellationToken cancellationToken = default);
}

/// <summary>Authorizes a durable work boundary against an independently persisted epoch and scope gate.</summary>
public interface IRecoveryRuntimeGate
{
    /// <summary>Registers an attempt before performing the actual mutation.</summary>
    ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryEpoch epoch, RecoveryScope? scope, RecoveryMutation mutation,
        Guid operationId, CancellationToken cancellationToken = default);
}

/// <summary>A host-local epoch and the gate used to verify it.</summary>
/// <remarks>On the protected gate the epoch is the issued epoch. On a managed gate it follows each renewal of the installation epoch.</remarks>
public sealed record RecoveryRuntimeSession(IRecoveryRuntimeGate Gate, RecoveryEpoch Epoch)
{
    private readonly RecoveryEpoch issued = Epoch;

    /// <summary>Gets the epoch that new permits, launches and callbacks must carry.</summary>
    public RecoveryEpoch Epoch
    {
        get => this.Gate is ManagedRecoveryRuntimeGate { CurrentEpoch: { } renewed } ? renewed : this.issued;
        init => this.issued = value;
    }

    /// <summary>Registers a boundary using this host's current epoch.</summary>
    public ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryScope? scope, RecoveryMutation mutation, Guid operationId,
        CancellationToken cancellationToken = default) => this.Gate.EnterAsync(this.Epoch, scope, mutation, operationId, cancellationToken);

    internal ValueTask<IRecoveryMutationPermit> EnterWorkloadAsync(RecoveryScope? scope, RecoveryMutation mutation,
        Guid operationId, CancellationToken cancellationToken) =>
        this.Gate is PostgresRecoveryRuntimeGate native
            ? native.EnterWorkloadAsync(this.Epoch, scope, mutation, operationId, cancellationToken)
            : this.EnterAsync(scope, mutation, operationId, cancellationToken);

    /// <summary>Rejects a stale inbound worker or credential epoch before registering the callback.</summary>
    public ValueTask<IRecoveryMutationPermit> EnterCallbackAsync(RecoveryEpoch issuedEpoch, RecoveryScope scope, Guid operationId,
        CancellationToken cancellationToken = default)
    {
        if (issuedEpoch != this.Epoch)
        {
            throw new RecoveryGateException("The incoming callback belongs to a different recovery epoch.");
        }

        return this.Gate.EnterAsync(issuedEpoch, scope, RecoveryMutation.Callback, operationId, cancellationToken);
    }
}
