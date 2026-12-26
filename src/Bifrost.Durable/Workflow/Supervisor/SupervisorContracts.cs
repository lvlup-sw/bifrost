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
    private static readonly TimeSpan MaxTimerTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
    private static readonly TimeSpan DefaultLauncherCallTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Hold failed effect-free workflow activities for operator review after automatic retries are exhausted.</summary>
    /// <remarks>Applies to supervised workflow visits with a pinned empty effect plan. Enable on every supervisor before admitting work.</remarks>
    public bool ReviewFailedActivities { get; init; }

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
    /// value must be less than half the heartbeat lease, so a slow provider call can never let a claim's lease lapse. A launcher
    /// can set its own bound with <see cref="IIsolatedWorkerLauncher.CallTimeout"/>, under the same ceiling. A timed-out
    /// lookup reads as <see cref="IsolatedWorkerState.Unknown"/>, and a timed-out start or stop as uncertain. The value is a
    /// per-host setting and is not part of the budget limits that hosts sharing a budget must agree on.
    /// </remarks>
    public TimeSpan? LauncherCallTimeout { get; init => field = value is { } timeout ? AtLeastTick(timeout) : null; }

    /// <summary>The longest the supervisor waits for artifact verification before treating the check as transient.</summary>
    /// <remarks>
    /// When unset, the supervisor uses <see cref="EffectiveLauncherCallTimeout"/>. An explicit value must be less than half
    /// of <see cref="HeartbeatLease"/>. A verifier can override this bound with <see cref="IWorkerArtifactVerifier.VerificationTimeout"/>,
    /// under the same ceiling. The value is a per-host setting and is not part of the shared budget limits.
    /// </remarks>
    public TimeSpan? VerificationTimeout { get; init => field = value is { } timeout ? AtLeastTick(timeout) : null; }

    internal TimeSpan EffectiveLauncherCallTimeout => LauncherCallTimeout ?? TimeSpan.FromTicks(Math.Min(DefaultLauncherCallTimeout.Ticks, HeartbeatLease.Ticks / 3));

    internal TimeSpan EffectiveVerificationTimeout => VerificationTimeout ?? EffectiveLauncherCallTimeout;

    internal SupervisorLimits Validated()
    {
        if (LaunchSpend > SpendLimit)
        {
            throw new ArgumentOutOfRangeException(nameof(LaunchSpend), LaunchSpend, "LaunchSpend cannot exceed SpendLimit.");
        }

        if (LauncherCallTimeout is { } timeout && (timeout >= HeartbeatLease / 2 || timeout > MaxTimerTimeout))
        {
            throw new ArgumentOutOfRangeException(nameof(LauncherCallTimeout), timeout,
                $"LauncherCallTimeout ({timeout}) must be less than half of HeartbeatLease ({HeartbeatLease}) and at most {MaxTimerTimeout}.");
        }

        if (VerificationTimeout is { } verificationTimeout && (verificationTimeout >= HeartbeatLease / 2 || verificationTimeout > MaxTimerTimeout))
        {
            throw new ArgumentOutOfRangeException(nameof(VerificationTimeout), verificationTimeout,
                $"VerificationTimeout ({verificationTimeout}) must be less than half of HeartbeatLease ({HeartbeatLease}) and at most {MaxTimerTimeout}.");
        }

        if (EffectiveVerificationTimeout > MaxTimerTimeout)
        {
            throw new ArgumentOutOfRangeException(nameof(VerificationTimeout), EffectiveVerificationTimeout,
                $"Effective VerificationTimeout ({EffectiveVerificationTimeout}) must be at most {MaxTimerTimeout}.");
        }

        return this;
    }

    // The settings that hosts sharing one budget document must agree on.
    internal SupervisorLimits Pinned => this with { IncludeHandlerProgress = false, LauncherCallTimeout = null, VerificationTimeout = null };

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
    /// <summary>Most recent committed failure for this work item, if available.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkerFailure? PreviousFailure { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal bool IsBatch { get; init; }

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

    /// <summary>The provider refused the start for now and ran nothing; start again at <see cref="IsolatedWorkerObservation.RecheckAt"/>.</summary>
    /// <remarks>
    /// Build it with <see cref="IsolatedWorkerObservation.Deferred"/>. The supervisor accepts it from the start of a reserved
    /// launch, and from a lookup of a reserved launch that has no provider identity: no stored external reference and none in
    /// the observation. A launcher that starts its provider work in the background reports a refusal this way. The supervisor
    /// closes the launch with no outcome, releases its CPU slot, provider permit and spend, refunds its dependency start token,
    /// and releases the claim until the retry. A deferral does not count as an attempt. A deferral at or past the external
    /// deadline ends the work Failed with reason DeferredPastDeadline. A deferral with no time, from a stop, from a launch in an
    /// external wait, or from a launch that has a provider identity reads as Unknown.
    /// </remarks>
    Deferred,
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

    /// <summary>Defers a start that the provider refused for now without running anything, until <paramref name="retryAt"/>.</summary>
    public static IsolatedWorkerObservation Deferred(DateTimeOffset retryAt, string? reason = null) =>
        new(IsolatedWorkerState.Deferred) { RecheckAt = retryAt, WaitReason = reason };

    /// <summary>Reports a failure that another attempt cannot fix, so the supervisor schedules no retry.</summary>
    /// <param name="reason">The outcome reason. The supervisor keeps at most 256 characters of it.</param>
    /// <param name="actualSpend">The spend the worker used, when the provider knows it.</param>
    /// <remarks>
    /// The supervisor stops the launch as for any failure and asks the effect reconciler. When the reconciler reports the
    /// effects safe to retry, the work ends Failed with <paramref name="reason"/>, whatever attempts remain. Otherwise it goes
    /// to review. The supervisor remembers the first final failure of a launch, so a later lookup or stop may report the
    /// launch as Failed or Stopped without the mark.
    /// </remarks>
    public static IsolatedWorkerObservation FinalFailure(string? reason = null, long? actualSpend = null) =>
        new(IsolatedWorkerState.Failed, actualSpend) { IsFinalFailure = true, FailureReason = reason };

    /// <summary>Whether this failed observation reports a failure that another attempt cannot fix.</summary>
    /// <remarks>Build it with <see cref="FinalFailure"/>. The supervisor reads it only on the Failed state.</remarks>
    public bool IsFinalFailure { get; init; }

    /// <summary>The outcome reason of a final failure, at most 256 characters of which are kept.</summary>
    public string? FailureReason { get; init; }

    /// <summary>Optional sanitized diagnostics for the failed launch.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkerFailure? Failure { get; init; }

    /// <summary>
    /// The provider's opaque identity for this launch, such as an external job ID, at most 512 UTF-8 bytes.
    /// The supervisor stores the first one a start or lookup reports and passes it back to every later lookup and stop.
    /// </summary>
    public string? ExternalReference { get; init; }
}

/// <summary>One stored launch as the supervisor hands it to its launcher.</summary>
/// <param name="Request">The pinned request the launch was reserved with; it never changes for the life of the launch.</param>
/// <param name="ExternalReference">
/// The provider's identity for this launch that a start or lookup reported, or null before one was reported or when the
/// reported one was empty or longer than 512 UTF-8 bytes.
/// </param>
public sealed record IsolatedWorkerLaunch(IsolatedWorkerRequest Request, string? ExternalReference = null)
{
    /// <summary>The durable launch id, which is the request's launch id.</summary>
    public Guid LaunchId => this.Request.LaunchId;

    // Set only for the advance whose transaction reserved the launch: no runner can have run it, so a launcher may skip
    // reading a stored result. Launch authority is still checked when the launch starts.
    internal bool ReservedHere { get; init; }
}

/// <summary>How the supervisor asks a launcher to stop a launch.</summary>
/// <remarks>
/// <see cref="Authority"/> is the current claim for a claimed stop and null when the launch is retired: its work permanently
/// lost eligibility, so no claim exists. <see cref="Epoch"/> is the current independent recovery epoch, set only for a launcher
/// whose <see cref="IIsolatedWorkerLauncher.EnforcesRecoveryEpoch"/> is true; the supervisor never sends an epoch stop to any
/// other launcher.
/// </remarks>
public sealed record IsolatedWorkerStop
{
    /// <summary>The current claim, or null when the launch is retired.</summary>
    public SupervisedClaim? Authority { get; init; }

    /// <summary>The recovery scope of the launch's work.</summary>
    public required RecoveryScope Scope { get; init; }

    /// <summary>The current independent recovery epoch, or null when the host runs without recovery.</summary>
    public RecoveryEpoch? Epoch { get; init; }

    /// <summary>Whether the launch is retired rather than claimed.</summary>
    public bool Retired => this.Authority is null;
}

/// <summary>Controls isolated launches by durable caller-supplied id.</summary>
/// <remarks>
/// The supervisor bounds every call by <see cref="CallTimeout"/>, or by <see cref="SupervisorLimits.LauncherCallTimeout"/> when
/// the launcher sets none. A call that throws or times out never stops the host: a lookup reads as
/// <see cref="IsolatedWorkerState.Unknown"/> and a start or stop as uncertain.
/// </remarks>
public interface IIsolatedWorkerLauncher
{
    /// <summary>Whether the runner enforces the activation, the current supervisor fence, deadline, and restricted identity at acceptance.</summary>
    bool EnforcesLaunchAuthority { get; }

    /// <summary>Whether the runner checks the independently issued epoch at launch, effect and stop acceptance.</summary>
    bool EnforcesRecoveryEpoch => false;

    /// <summary>The longest the supervisor waits for one call to this launcher, or null to use the host's bound.</summary>
    /// <remarks>
    /// The value must be less than half of <see cref="SupervisorLimits.HeartbeatLease"/>, or the supervisor refuses the launcher
    /// at construction. Set the launcher's own provider timeout below this value, so the provider call ends before the
    /// supervisor abandons it. A provider operation that takes longer runs in the background: report it as
    /// <see cref="IsolatedWorkerState.Running"/>, and report a later refusal as <see cref="IsolatedWorkerObservation.Deferred"/>
    /// from a lookup.
    /// </remarks>
    TimeSpan? CallTimeout => null;

    /// <summary>
    /// Optional fallback recheck interval when a lookup of a launch with a recorded <see cref="IsolatedWorkerLaunch.ExternalReference"/>
    /// returns <see cref="IsolatedWorkerState.Unknown"/> without an explicit <see cref="IsolatedWorkerObservation.RecheckAt"/>,
    /// including after a lookup timeout or fault.
    /// </summary>
    /// <remarks>
    /// Leave null to use the default 1s–60s unknown-state backoff. Launches without a recorded provider identity always use
    /// the default backoff. The supervisor still clamps the resulting recheck to the execution and external deadlines.
    /// </remarks>
    TimeSpan? KnownJobUnknownRecheckInterval => null;

    /// <summary>Reads the existing launch. An ambiguous lookup returns Unknown.</summary>
    /// <remarks>
    /// Return <see cref="IsolatedWorkerObservation.Deferred"/> when a start that runs in the background was refused for now and
    /// the provider ran nothing. The supervisor accepts it only while the launch has no provider identity.
    /// </remarks>
    ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken);

    /// <summary>Starts or recovers one launch. The runner verifies the authority at acceptance and never includes it in worker input.</summary>
    /// <remarks>
    /// Return <see cref="IsolatedWorkerObservation.Deferred"/> when the provider refuses the start for now without running
    /// anything, such as a rate limit; the supervisor releases every reservation and starts the launch again at that time.
    /// </remarks>
    ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken);

    /// <summary>Stops the launch and records a tombstone so delayed starts cannot create it later.</summary>
    ValueTask<IsolatedWorkerObservation> StopAsync(
        IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken);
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
    /// <summary>The longest the supervisor waits for one verification call, or null to use the host's bound.</summary>
    /// <remarks>The value must be less than half of <see cref="SupervisorLimits.HeartbeatLease"/>.</remarks>
    TimeSpan? VerificationTimeout => null;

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
[Bifrost.Conventions.ClosedOutcome]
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
