using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Marten;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>The immutable activation facts and current cursor of one workflow generation.</summary>
public sealed record WorkflowRunDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    WorkflowActivationInputs Inputs,
    string ActivationManifest,
    string InitialState,
    JsonElement State,
    long Revision,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? FirstInvocation,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? CurrentInvocation,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? NextNode,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? CursorId,
    ImmutableDictionary<string, int> LoopIterations)
{
    /// <summary>The logical partition held through nonterminal waits and recovery.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Partition { get; init; }

    /// <summary>The original authenticated ingress actor, absent on workflows created without authenticated ingress.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? IngressActor { get; init; }

    /// <summary>The normalized producer delivery, when this run originated through a workflow handle.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowProducerOrigin? ProducerOrigin { get; init; }

    /// <summary>The exact parent call that created this child workflow, when present.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? ParentCallId { get; init; }

    /// <summary>The caller's work class granted at start, applied to every visit of this run and its child runs.</summary>
    /// <remarks>Absent on runs started without a granted class; their visits keep the class of their route.</remarks>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowWorkClass? WorkClass { get; init; }

    /// <summary>The final authorized disposition when the workflow has no next cursor.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public EdgeKind? TerminalOutcome { get; init; }

    /// <summary>The last dispatch whose committed outcome ended this workflow.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? LastTerminalInvocation { get; init; }

    /// <summary>Ordered journal of completed compensable forward visits in this workflow generation.</summary>
    public ImmutableArray<CompletedVisitEntry> CompletedVisits { get; init; } = [];

    /// <summary>Active or completed multi-visit rollback state when unwinding compensations.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowRollbackState? Rollback { get; init; }

    /// <summary>Computes the persistent document key for the original workflow generation.</summary>
    public static Guid Key(WorkflowRunIdentity run)
    {
        ArgumentNullException.ThrowIfNull(run);
        var key = FormattableString.Invariant(
            $"bifrost-run-v1:{run.Tenant.Length}:{run.Tenant}{run.Scope.Length}:{run.Scope}{run.Generation}:{run.Workflow.Version}:{run.Workflow.Name}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(key)).AsSpan(0, 16));
    }
}

/// <summary>The immutable canonical activation manifest shared by every workflow run pinned to <paramref name="Id"/>.</summary>
public sealed record WorkflowActivationDocument(
    string Id,
    string GraphDigest,
    string Service,
    string CanonicalJson);

/// <summary>The immutable initial state captured once when a workflow generation starts without a delivery envelope.</summary>
public sealed record WorkflowRunSeedDocument(
    Guid Id,
    WorkflowRunIdentity Run,
    JsonElement InitialState);

/// <summary>The original request and admission policy for one durable visit.</summary>
public sealed record WorkflowVisitDocument(
    Guid Id,
    DispatchVisit Visit,
    DurableJobRoute Route,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] DateTimeOffset? WakeAt = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] WorkflowForkArmAddress? ForkArm = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? WakeToken = null,
    bool PendingReserved = false,
    bool PendingOverloaded = false)
{
    /// <summary>Ordered operator decisions controlling recovery of this visit.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<WorkflowRecoveryDecision> RecoveryDecisions { get; init; }

    /// <summary>Whether this visit follows an earlier cursor under a bounded continuation preference.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool IsContinuation { get; init; }

    /// <summary>Another pool wake may serve this visit before its capacity retry timer fires.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool CapacityRetry { get; init; }

    /// <summary>The fairness key computed once from this visit's original compiled input.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? FairnessKey { get; init; }

    /// <summary>The immutable standalone admission policy supplied by the issuing dispatcher.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public StandaloneSubmissionPolicy? Submission { get; init; }

    /// <summary>The trusted external policy selected for this visit's original input.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Bifrost.Core.DispatchExternalWorkOptions? ExternalWork { get; init; }

    /// <summary>The database admission time plus the original external lifetime.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? ExternalDeadline { get; init; }

    internal WorkflowVisitDocument LinkReceipt(AllocationReceipt receipt, DateTimeOffset? inheritedDeadline = null)
    {
        DateTimeOffset? deadline = ExternalWork is { } policy
            ? receipt.AdmittedAt.AddTicks(policy.Lifetime.Ticks - (policy.Lifetime.Ticks % TimeSpan.TicksPerMicrosecond)) : null;
        if (Visit.Intent.ExecutionDeadline is { } cutoff && (!inheritedDeadline.HasValue || cutoff < inheritedDeadline))
            inheritedDeadline = cutoff;
        return this with
        {
            Visit = Visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = receipt.WorkId },
            ExternalDeadline = deadline < inheritedDeadline ? deadline : inheritedDeadline ?? deadline,
        };
    }

    /// <summary>The original parent and root work of this replacement.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowWorkLineage? RerunLineage { get; init; }

    /// <summary>The operator admission key for a replacement, committed with its parent decision.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? RerunDecisionId { get; init; }

    /// <summary>The original journal case authorized for this replacement.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowEffectTransfer? EffectTransfer { get; init; }

    /// <summary>The immutable producer delivery that issued this standalone visit.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public StandaloneOrigin? Origin { get; init; }

    /// <summary>The recorded operator review, bound to this producer work and its exact failed revision.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public ProducerRepeatApproval? RepeatApproval { get; init; }

    /// <summary>The worker effect identity inherited from the reviewed parent launch.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? InheritedEffectId { get; init; }

    /// <summary>The receipt issued when this original work was replaced.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowWorkRerunDecision? IssuedRerun { get; init; }

    /// <summary>The exact cursor state captured before an operator cancelled unclaimed work.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowStoppedCursor? StoppedCursor { get; init; }

    /// <summary>The operator decision that stopped this exact work item.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Guid? StopDecisionId { get; init; }

    /// <summary>Identifies the forward completed visit when this visit executes an asynchronous compensating job.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowCompensationTarget? CompensationOf { get; init; }
}

/// <summary>One completed compensable forward visit recorded in execution order.</summary>
public sealed record CompletedVisitEntry(
    long Sequence,
    string Node,
    Guid InvocationId,
    Guid WorkId,
    long Revision,
    string EffectId,
    Guid? ForkId = null,
    int? ArmIndex = null,
    bool RolledBack = false);

/// <summary>Active or completed multi-visit rollback state for a workflow generation.</summary>
public sealed record WorkflowRollbackState(
    Guid RollbackId,
    string Reason,
    string? Actor,
    EdgeKind FinalOutcome,
    Guid? QuiescingForkId = null,
    long? ActiveSequence = null,
    Guid? ActiveCompensationInvocationId = null,
    int ActiveAttempt = 0,
    bool Completed = false);

/// <summary>Links a compensating dispatch visit back to the forward completed visit it unwinds.</summary>
public sealed record WorkflowCompensationTarget(
    Guid RollbackId,
    long Sequence,
    Guid ForwardInvocationId,
    string Node,
    string CompensationKey,
    int Attempt = 1);

/// <summary>Immutable workflow state and loop positions at the cancelled dispatch.</summary>
public sealed record WorkflowStoppedCursor(JsonElement State, ImmutableDictionary<string, int> LoopIterations);

/// <summary>The validated result bytes owned by an exact committed outcome revision.</summary>
public sealed record WorkflowResultDocument(
    string Id,
    DispatchAddress Address,
    string ActivationId,
    string Schema,
    string Digest,
    string Json)
{
    /// <summary>The validated JSONB result payload, avoiding double-encoded JSON text on newly recorded results.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public JsonElement? Payload { get; init; }

    internal static string Key(Guid workId, long revision) =>
        string.Create(CultureInfo.InvariantCulture, $"{workId:N}:{revision}");

    /// <summary>
    /// Creates the result document for a validated result. The result is stored as <c>jsonb</c> only when its digest is
    /// the canonical digest and <c>jsonb</c> keeps that digest. Otherwise the document keeps text whose UTF-8 bytes have
    /// the recorded digest: the canonical text for a canonical digest, or the original bytes for a raw digest.
    /// </summary>
    internal static WorkflowResultDocument ForResult(
        string id, DispatchAddress address, string activationId, string schema, string digest, JsonElement value)
    {
        bool canonical = string.Equals(CanonicalJsonDigest.ComputeHex(value), digest, StringComparison.Ordinal);
        if (canonical && CanonicalJsonDigest.JsonbPreserves(value))
        {
            return new(id, address, activationId, schema, digest, string.Empty) { Payload = value.Clone() };
        }

        string text = canonical ? CanonicalJsonDigest.ComputeCanonicalText(value) : value.GetRawText();
        return new(id, address, activationId, schema, digest, text);
    }

    /// <summary>Returns the stored result value from whichever representation the document holds.</summary>
    internal JsonElement ReadValue()
    {
        if (string.IsNullOrEmpty(Json))
        {
            return Payload is { ValueKind: not JsonValueKind.Undefined } payload
                ? payload.Clone()
                : JsonDocument.Parse("null").RootElement.Clone();
        }

        using var document = JsonDocument.Parse(Json);
        return document.RootElement.Clone();
    }

    internal bool HasAuthenticDigest()
    {
        if (string.IsNullOrEmpty(Json))
        {
            return Payload is { ValueKind: not JsonValueKind.Undefined } payload
                && CanonicalJsonDigest.MatchesHex(payload, Digest);
        }

        return CanonicalJsonDigest.MatchesTextHex(Json, Digest);
    }
}

/// <summary>The authenticated actor and pinned inference evidence committed for an exact typed result.</summary>
public sealed record WorkflowInferenceEvidenceDocument(
    string Id, DispatchAddress Address, string ActivationId, ActivatedJobExecutable Executable,
    string Digest, WorkerInferenceProvenance Provenance)
{
    /// <summary>The original isolated launch whose artifact was verified by the trusted host.</summary>
    public Guid? IsolatedLaunchId { get; init; }

    /// <summary>The exact versioned artifact verified by the trusted host for an isolated result.</summary>
    public WorkerResultArtifact? Artifact { get; init; }
}

/// <summary>A visit or outcome revision requiring reconciliation.</summary>
public sealed record WorkflowReconciliationDocument(
    string Id,
    DispatchAddress Address,
    long Revision,
    string Reason,
    DateTimeOffset OpenedAt)
{
    /// <summary>The actor who restored this admission intent to the original queue.</summary>
    public string? RecoveredBy { get; init; }

    /// <summary>The database time of the authorized recovery.</summary>
    public DateTimeOffset? RecoveredAt { get; init; }

    internal static string Key(Guid invocation, long revision) =>
        string.Create(CultureInfo.InvariantCulture, $"{invocation:N}:{revision}");
}

/// <summary>Registers the documents that share the workflow transaction boundary.</summary>
public static class DurableWorkflowDocuments
{
    /// <summary>Adds the run, visit, result and reconciliation document mappings.</summary>
    public static void Configure(StoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Schema.For<WorkflowRunDocument>();
        options.Schema.For<WorkflowPartitionOwner>();
        options.Schema.For<WorkflowActivationDocument>();
        options.Schema.For<WorkflowRunSeedDocument>();
        options.Schema.For<WorkflowHistoryDocument>().UniqueIndex(Marten.Schema.UniqueIndexType.Computed, row => row.RunId, row => row.Entry.Sequence);
        options.Schema.For<WorkflowDeliveryDocument>();
        options.Schema.For<WorkflowVisitDocument>();
        options.Schema.For<WorkflowResultDocument>();
        options.Schema.For<WorkflowInferenceEvidenceDocument>();
        options.Schema.For<WorkflowReconciliationDocument>();
        options.Schema.For<WorkflowForkDocument>();
        options.Schema.For<WorkflowChildCallDocument>();
        options.Schema.For<WorkflowChildTerminalDocument>();
        options.Schema.For<WorkflowChildWait>().Index(wait => wait.ParentId);
        options.Schema.For<WorkflowChildConsumption>();
        options.Schema.For<WorkflowChildSequence>();
        options.Schema.For<WorkflowApprovalDocument>();
        options.Schema.For<WorkflowSleepDocument>();
        options.Schema.For<WorkflowSignalCursorDocument>();
        options.Schema.For<WorkflowBufferedSignalDocument>();
        options.Schema.For<WorkflowSignalMailboxDocument>();
        options.Schema.For<WorkflowEmissionReceipt>();
        options.Schema.For<WorkflowCompensationDocument>();
        options.Schema.For<WorkflowCompensationDecisionDocument>();
        options.Schema.For<WorkflowSupervisorLaunch>().Index(launch => launch.WorkId);
        options.Schema.For<WorkflowSupervisorBudget>();
        options.Schema.For<WorkflowDependencyBucket>();
        options.Schema.For<WorkflowBatchItem>()
            .Index([member => member.Budget, member => member.Pending])
            .Index([member => member.Partition, member => member.Pending])
            .Index(member => member.Group);
        options.Schema.For<WorkflowBatchGroup>()
            .Index([group => group.Partition, group => group.Open])
            .Index(group => group.CheckAt)
            .Index(group => group.CleanupAt);
        options.Schema.For<WorkflowOperation>()
            .Index([operation => operation.Resource, operation => operation.Holding])
            .Index(operation => operation.LaunchId)
            .Index(operation => operation.WorkId);
        options.Schema.For<WorkflowDependencyTransition>().Index([entry => entry.WorkId, entry => entry.Revision]);
        options.Schema.For<InProcessLaunchOutputDocument>().Index(document => document.ExpiresAt);
    }

    internal static async Task OpenCaseAsync(
        WorkflowTransactionContext context, DispatchAddress address, long revision, string reason,
        DateTimeOffset openedAt, CancellationToken cancellationToken)
    {
        string id = WorkflowReconciliationDocument.Key(address.InvocationId, revision);
        if (await context.Documents.LoadAsync<WorkflowReconciliationDocument>(id, cancellationToken) is null)
        {
            context.Documents.Insert(new WorkflowReconciliationDocument(id, address, revision, reason, openedAt));
            await context.ObserveWriteAsync("reconciliation", cancellationToken);
        }
    }
}
