using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Independent deployment limits for isolated job execution.</summary>
public sealed record SupervisorLimits
{
    private static readonly TimeSpan Tick = TimeSpan.FromMicroseconds(1);
    private static readonly TimeSpan DefaultLauncherCallTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Enroll runners that accept dispatcher-recorded progress in their strict launch payload.</summary>
    public bool IncludeHandlerProgress { get; init; }

    /// <summary>The deployment-defined accounting period and provider.</summary>
    public required string Budget
    {
        get;
        init
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value, nameof(Budget));
            field = value;
        }
    }

    /// <summary>The maximum admitted CPU workers.</summary>
    public required int CpuSlots { get; init => field = Positive(value); }

    /// <summary>The maximum in-flight provider operations, including external waits.</summary>
    public required int ProviderPermits { get; init => field = Positive(value); }

    /// <summary>The optional concurrent provider limit per tenant within this shared budget.</summary>
    public int? TenantProviderPermits { get; init; }

    /// <summary>The provider spend allowance in deployment-defined integer units.</summary>
    public required long SpendLimit { get; init => field = Positive(value); }

    /// <summary>The spend authorization for one launch. It cannot exceed <see cref="SpendLimit"/>.</summary>
    public required long LaunchSpend { get; init => field = Positive(value); }

    /// <summary>The maximum simultaneous waits that can release a CPU slot.</summary>
    public required int WaitSlots
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value, nameof(WaitSlots));
            field = value;
        }
    }

    /// <summary>The maximum duration of one external wait.</summary>
    public required TimeSpan ExternalWait { get; init => field = AtLeastTick(value); }

    /// <summary>The heartbeat duration reserved for the trusted supervisor.</summary>
    public required TimeSpan HeartbeatLease { get; init => field = AtLeastTick(value); }

    /// <summary>The deployment default for jobs that omit an execution timeout.</summary>
    public required TimeSpan ExecutionTimeout { get; init => field = AtLeastTick(value); }

    /// <summary>The longest the supervisor waits for one launcher call before it treats the call as uncertain.</summary>
    /// <remarks>
    /// When unset, the supervisor uses 30 seconds or a third of <see cref="HeartbeatLease"/>, whichever is shorter. An explicit
    /// value must be less than half the heartbeat lease, so a slow provider call can never let a claim's lease lapse. A timed-out
    /// lookup reads as <see cref="IsolatedWorkerState.Unknown"/>, and a timed-out start or stop as uncertain. The value is a
    /// per-host setting and is not part of the budget limits that hosts sharing a budget must agree on.
    /// </remarks>
    public TimeSpan? LauncherCallTimeout { get; init => field = value is { } timeout ? AtLeastTick(timeout) : null; }

    internal TimeSpan EffectiveLauncherCallTimeout => LauncherCallTimeout ?? TimeSpan.FromTicks(Math.Min(DefaultLauncherCallTimeout.Ticks, HeartbeatLease.Ticks / 3));

    internal SupervisorLimits Validated()
    {
        if (LaunchSpend > SpendLimit)
        {
            throw new ArgumentOutOfRangeException(nameof(LaunchSpend), LaunchSpend, "LaunchSpend cannot exceed SpendLimit.");
        }

        if (LauncherCallTimeout is { } timeout && timeout >= HeartbeatLease / 2)
        {
            throw new ArgumentOutOfRangeException(nameof(LauncherCallTimeout), timeout,
                $"LauncherCallTimeout ({timeout}) must be less than half of HeartbeatLease ({HeartbeatLease}).");
        }

        return this;
    }

    // The settings that hosts sharing one budget document must agree on.
    internal SupervisorLimits Pinned => this with { IncludeHandlerProgress = false, LauncherCallTimeout = null };

    private static int Positive(int value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, name);
        return value;
    }

    private static long Positive(long value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, name);
        return value;
    }

    private static TimeSpan AtLeastTick(TimeSpan value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(value, Tick, name);
        return value;
    }
}

/// <summary>Active provider reservations for a trusted dispatcher, across its budget and for one tenant.</summary>
public sealed record SupervisorProviderOccupancy(int Total, int Tenant, int Waiting, int TenantWaiting);

/// <summary>The existing dispatcher claim and its exact durable workflow visit.</summary>
public sealed record SupervisedClaim(DispatchAddress Address, Guid WorkId, Guid LeaseId);

/// <summary>The isolated worker payload. The runner resolves the executable to a restricted deployment identity.</summary>
public sealed record IsolatedWorkerRequest(
    Guid LaunchId, DispatchAddress Address, Guid EffectId, string ActivationId,
    ActivatedJobExecutable Executable, string InputSchema, string ResultSchema, JsonElement Input,
    DateTimeOffset ExecutionDeadline, long SpendLimit)
{
    /// <summary>Original submission metadata for a standalone invocation with a dispatcher-bound submission policy.</summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public DurableSubmittedWork? SubmittedWork { get; init; }

    /// <summary>The trusted deployment policy for a handler allowed to yield a verified result and resume on another claim.</summary>
    public string? HandlerReentryPolicy { get; init; }

    /// <summary>The exact completed handler launch whose verified yield authorizes this resume callback.</summary>
    public Guid? PreviousYield { get; init; }

    /// <summary>The counters and external horizon pinned when the supervisor issued this handler invocation.</summary>
    public DurableAttemptProgress? DurableProgress { get; init; }

    /// <summary>The independent epoch the runner must verify at actual container or effect acceptance.</summary>
    public RecoveryEpoch? RecoveryEpoch { get; init; }

    /// <summary>The immutable admitted work item. Older provider requests can omit it.</summary>
    public Guid WorkId { get; init; }

    /// <summary>The original admitted operation. Older provider requests can omit it.</summary>
    public string? OperationKey { get; init; }

    /// <summary>The original authenticated ingress actor, without publishing credentials.</summary>
    public string? IngressActor { get; init; }
}

/// <summary>The provider's authoritative state for the specified launch.</summary>
public enum IsolatedWorkerState
{
    /// <summary>The provider confirmed that no launch has started under this id.</summary>
    Missing,

    /// <summary>The provider cannot establish whether the launch exists.</summary>
    /// <remarks>The supervisor keeps the reservation and looks again later. It never stops or retries on this state.</remarks>
    Unknown,

    /// <summary>A CPU worker is active.</summary>
    Running,

    /// <summary>The worker released its CPU and is waiting for its existing provider operation.</summary>
    ExternalWait,

    /// <summary>The worker terminated with a candidate immutable result.</summary>
    Succeeded,

    /// <summary>The worker terminated without a successful result.</summary>
    /// <remarks>
    /// The supervisor stops the launch. Once the stop is confirmed with the actual spend, the worker effect reconciler
    /// decides. When it reports the effects safe to retry, the attempt fails and a new launch with the same effect identity
    /// starts after the authored delay while authored attempts remain and the retry falls before the external deadline;
    /// after the last attempt the work ends Failed. Otherwise the work ends ReviewRequired. Report Unknown instead when the
    /// provider cannot tell whether the worker is still running.
    /// </remarks>
    Failed,

    /// <summary>The runner confirmed termination and prevents delayed starts for this id.</summary>
    Stopped,
}

/// <summary>The wire reference and immutable provider object version for the candidate result bytes.</summary>
public sealed record WorkerResultArtifact(ArtifactRefV1 Reference, string ObjectVersion);

/// <summary>The runner's observations, including its independent provenance for terminal results.</summary>
public sealed record IsolatedWorkerObservation(
    [property: JsonRequired] IsolatedWorkerState State, long? ActualSpend = null, WorkerResultArtifact? Artifact = null,
    JsonElement Result = default, string? ActivationId = null, string? ExecutableDigest = null)
{
    /// <summary>For an external wait, releases the dispatcher claim until the next observation or the pinned deadline.</summary>
    public DateTimeOffset? RecheckAt { get; init; }

    /// <summary>A bounded operator-readable reason for this external wait.</summary>
    public string? WaitReason { get; init; }

    /// <summary>The epoch independently verified by the runner.</summary>
    public RecoveryEpoch? RecoveryEpoch { get; init; }

    /// <summary>
    /// The provider's opaque identity for this launch, such as an external job ID, at most 512 UTF-8 bytes.
    /// The supervisor stores the first one a start or lookup reports and passes it back to every later lookup and stop.
    /// </summary>
    public string? ExternalReference { get; init; }
}

/// <summary>Controls isolated launches by durable caller-supplied id.</summary>
public interface IIsolatedWorkerLauncher
{
    /// <summary>Whether the runner enforces the activation, the current supervisor fence, deadline, and restricted identity at acceptance.</summary>
    bool EnforcesLaunchAuthority { get; }

    /// <summary>Whether the runner checks the independently issued epoch at launch, effect and stop acceptance.</summary>
    bool EnforcesRecoveryEpoch => false;

    /// <summary>Reads the existing launch. An ambiguous lookup returns Unknown.</summary>
    ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken);

    /// <summary>Starts or recovers one launch. The runner verifies the authority at acceptance and never includes it in worker input.</summary>
    ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken);

    /// <summary>Stops the launch and records a tombstone so delayed starts cannot create it later.</summary>
    ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken);

    /// <summary>Stops an irreversibly fenced launch and confirms it cannot start later.</summary>
    ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken);

    /// <summary>Stops a claimed launch after checking its current independent recovery epoch.</summary>
    ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, RecoveryEpoch epoch, CancellationToken cancellationToken) =>
        throw new RecoveryGateException("The isolated runner cannot verify the issued recovery epoch at termination.");

    /// <summary>Stops a retired launch using the current independent epoch rather than retired authority.</summary>
    ValueTask<IsolatedWorkerObservation> StopRetiredAsync(
        Guid launchId, RecoveryScope scope, RecoveryEpoch epoch, CancellationToken cancellationToken) =>
        throw new RecoveryGateException("The isolated runner cannot verify the issued recovery epoch at retirement.");

    /// <summary>Reads the existing launch with the provider reference the supervisor stored, or null before one was reported.</summary>
    /// <remarks>The supervisor always calls the overloads that carry the reference. Their defaults ignore it.</remarks>
    ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, string? externalReference, CancellationToken cancellationToken) =>
        this.LookupAsync(launchId, cancellationToken);

    /// <summary>Stops the launch with its stored provider reference and records a tombstone.</summary>
    ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, string? externalReference, SupervisedClaim authority, CancellationToken cancellationToken) =>
        this.StopAsync(launchId, authority, cancellationToken);

    /// <summary>Stops a claimed launch with its stored provider reference after checking the current independent epoch.</summary>
    ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, string? externalReference, SupervisedClaim authority, RecoveryEpoch epoch, CancellationToken cancellationToken) =>
        this.StopAsync(launchId, authority, epoch, cancellationToken);

    /// <summary>Stops an irreversibly fenced launch with its stored provider reference.</summary>
    ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, string? externalReference, CancellationToken cancellationToken) =>
        this.StopRetiredAsync(launchId, cancellationToken);

    /// <summary>Stops a retired launch with its stored provider reference using the current independent epoch.</summary>
    ValueTask<IsolatedWorkerObservation> StopRetiredAsync(
        Guid launchId, string? externalReference, RecoveryScope scope, RecoveryEpoch epoch, CancellationToken cancellationToken) =>
        this.StopRetiredAsync(launchId, scope, epoch, cancellationToken);
}

/// <summary>The launchers a dispatcher host routes to by job name, in addition to its default launcher.</summary>
/// <remarks>Register entries with <c>AddBifrostIsolatedWorkerLauncher</c>. A job without an entry uses the default launcher.</remarks>
public sealed class IsolatedWorkerLaunchers
{
    private readonly Dictionary<string, IIsolatedWorkerLauncher> byJob;

    /// <summary>Creates the routing table from job names to launchers.</summary>
    public IsolatedWorkerLaunchers(IReadOnlyDictionary<string, IIsolatedWorkerLauncher> byJob)
    {
        ArgumentNullException.ThrowIfNull(byJob);
        this.byJob = new(byJob, StringComparer.Ordinal);
        foreach (var (job, launcher) in this.byJob)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(job, nameof(byJob));
            ArgumentNullException.ThrowIfNull(launcher, nameof(byJob));
        }
    }

    /// <summary>The routed launchers, for validation at supervisor construction.</summary>
    public IEnumerable<IIsolatedWorkerLauncher> All => this.byJob.Values;

    /// <summary>Returns the launcher registered for the job name, or null when the default launcher applies.</summary>
    public IIsolatedWorkerLauncher? Find(string job) => this.byJob.GetValueOrDefault(job);
}

/// <summary>A runner response was lost after a launch or termination may have started.</summary>
public sealed class WorkerLaunchUncertainException(string message, Exception? innerException = null) : Exception(message, innerException);

/// <summary>Verifies the exact stored object version, digest, provenance, and typed JSON of a worker result.</summary>
public interface IWorkerArtifactVerifier
{
    /// <summary>Returns true only when the versioned artifact bytes match the pinned launch and result.</summary>
    ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
        JsonElement result, CancellationToken cancellationToken);
}

/// <summary>Determines whether another procedure may reuse the same stable effect identity.</summary>
public enum WorkerEffectDecision
{
    /// <summary>The first worker's effect can safely be attempted with the same identity.</summary>
    SafeToRetry,

    /// <summary>The external effect occurred and requires authorized reconciliation.</summary>
    Occurred,

    /// <summary>The outcome of the external effect is unknown.</summary>
    Unknown,
}

/// <summary>Reads authoritative application-effect evidence before another launch is eligible.</summary>
public interface IWorkerEffectReconciler
{
    /// <summary>Reads authoritative stored evidence after confirmed termination and under the current generation and lease.</summary>
    /// <remarks>Use the caller's database transaction. Do not call an external provider while deciding whether to retry.</remarks>
    ValueTask<WorkerEffectDecision> ReconcileAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken);
}

/// <summary>The authoritative next action after a supervisor poll.</summary>
public enum SupervisorDisposition
{
    /// <summary>Observe the existing claim again.</summary>
    Waiting,

    /// <summary>Keep the existing claim while a launch budget is unavailable.</summary>
    Throttled,

    /// <summary>The supplied workflow or lease fence no longer owns progress.</summary>
    LeaseLost,

    /// <summary>The result entered the normal leased outcome transaction.</summary>
    Committed,

    /// <summary>The external operation keeps its launch reservation and releases the current claim until its scheduled recheck.</summary>
    ScheduledRecheck,
}

/// <summary>A poll result with the saved launch identity when available.</summary>
public sealed record SupervisorResult(SupervisorDisposition Disposition, Guid? LaunchId = null);
