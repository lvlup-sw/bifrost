using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Transport;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>Accepts exact fenced worker assignments and retains stable provider launch and stop identities.</summary>
public sealed class TrustedWorkerRunner : IIsolatedWorkerLauncher
{
    private readonly NpgsqlDataSource workload;
    private readonly NpgsqlDataSource runnerDatabase;
    private readonly WorkerRunnerAuthority authority;
    private readonly WorkerRunnerLedger ledger;
    private readonly IWorkerIsolationDeployments deployments;
    private readonly IWorkerIsolationBackend backend;
    private readonly RecoveryRuntimeSession? recovery;

    /// <summary>Composes the trusted launch authority, runner ledger, and deployment-owned provider.</summary>
    public TrustedWorkerRunner(NpgsqlDataSource workload, VisitAndResultStore documents, PostgresAllocator allocator,
        NpgsqlDataSource runnerDatabase, IWorkerIsolationDeployments deployments, IWorkerIsolationBackend backend,
        RecoveryRuntimeSession? recovery = null)
    {
        ArgumentNullException.ThrowIfNull(workload);
        ArgumentNullException.ThrowIfNull(documents);
        ArgumentNullException.ThrowIfNull(allocator);
        ArgumentNullException.ThrowIfNull(runnerDatabase);
        this.deployments = deployments ?? throw new ArgumentNullException(nameof(deployments));
        this.backend = backend ?? throw new ArgumentNullException(nameof(backend));
        this.recovery = recovery;
        this.workload = workload;
        this.runnerDatabase = runnerDatabase;
        this.authority = new WorkerRunnerAuthority(workload, documents, allocator);
        this.ledger = new WorkerRunnerLedger(runnerDatabase);
        if (recovery is not null && !backend.EnforcesRecoveryEpoch)
        {
            throw new RecoveryGateException("The isolated backend must enforce the independent recovery epoch at acceptance.");
        }
    }

    internal PinnedWorkerIsolationDeployments RequirePinnedDeployments(RecoveryRuntimeSession? session) =>
        ReferenceEquals(this.recovery, session) && this.deployments is PinnedWorkerIsolationDeployments pinned
            ? pinned
            : throw new InvalidOperationException("The runner requires pinned deployments and the coordinator's recovery session.");

    /// <summary>Provisions the durable runner ledger before accepting traffic.</summary>
    public static Task MigrateAsync(NpgsqlDataSource runnerDatabase, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(runnerDatabase);
        return WorkerRunnerLedger.InitializeAsync(runnerDatabase, cancellationToken);
    }

    /// <summary>Checks that protected operation uses a ledger outside the workload PostgreSQL lineage.</summary>
    /// <remarks>The managed profile accepts a ledger on the workload cluster. A failover then moves both stores under one epoch.</remarks>
    public async Task VerifyStorageAsync(CancellationToken cancellationToken = default)
    {
        if (this.recovery is null or { Gate: ManagedRecoveryRuntimeGate })
        {
            return;
        }

        const string systemIdentifier = "SELECT system_identifier::text FROM pg_catalog.pg_control_system()";
        await using var workload = this.workload.CreateCommand(systemIdentifier);
        await using var runner = this.runnerDatabase.CreateCommand(systemIdentifier);
        var workloadSystem = await workload.ExecuteScalarAsync(cancellationToken) as string;
        var runnerSystem = await runner.ExecuteScalarAsync(cancellationToken) as string;
        if (string.IsNullOrEmpty(workloadSystem) || string.IsNullOrEmpty(runnerSystem) || workloadSystem == runnerSystem)
        {
            throw new RecoveryGateException("The protected runner ledger must use a different PostgreSQL cluster from the workload.");
        }
    }

    /// <inheritdoc/>
    public bool EnforcesLaunchAuthority => true;

    // A managed epoch lives in the workload database, and the coordinator can renew it before this host notices.
    // Refresh once from the epoch row, then compare.
    private async ValueTask<bool> IsCurrentEpochAsync(RecoveryEpoch? epoch, CancellationToken cancellationToken)
    {
        if (this.recovery is not { Gate: ManagedRecoveryRuntimeGate managed })
        {
            return epoch == this.recovery?.Epoch;
        }

        var retry = BackoffRetry.Immediate(maxAttempts: 2);
        while (epoch is not null && managed.CurrentEpoch is { } current)
        {
            try
            {
                return await CheckManagedEpochAsync(managed, current, epoch, cancellationToken);
            }
            catch (RecoveryGateException error) when (retry.ShouldRetry(error))
            {
                await retry.DelayNextAsync(cancellationToken);
            }
            catch (RecoveryGateException)
            {
                return false;
            }
        }

        return false;
    }

    private static async ValueTask<bool> CheckManagedEpochAsync(ManagedRecoveryRuntimeGate managed,
        RecoveryEpoch current, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        if (current != epoch)
        {
            await managed.VerifySendAsync(current, cancellationToken);
            return false;
        }

        await using var permit = await managed.EnterWorkerAsync(current, cancellationToken);
        await permit.RecordNoMutationAsync(CancellationToken.None);
        return true;
    }

    /// <inheritdoc/>
    public bool EnforcesRecoveryEpoch => this.recovery is not null && this.backend.EnforcesRecoveryEpoch;

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        return this.LookupAsync(launch.LaunchId, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        return this.StartAsync(launch.Request, authority, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> StopAsync(
        IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(stop);
        return this.StopCoreAsync(launch.LaunchId, stop.Authority, stop is { Retired: true, Epoch: not null } ? stop.Scope : null,
            stop.Epoch, cancellationToken);
    }

    // The control-plane endpoints address a launch by id alone: the runner reads its canonical request from its own store.
    internal ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        return this.ledger.LockedAsync(launchId, (owner: this, launchId),
        static async ValueTask<IsolatedWorkerObservation> (state, _, entry, ct) =>
        {
            var (owner, launchId) = state;
            if (entry is null)
            {
                return new(IsolatedWorkerState.Missing);
            }

            if (entry.Stopping)
            {
                return entry.Tombstone ?? Unknown();
            }

            return await owner.backend.LookupAsync(launchId, ct);
        }, cancellationToken);
    }

    internal async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentOutOfRangeException.ThrowIfEqual(request.LaunchId, Guid.Empty);
        await this.VerifyStorageAsync(cancellationToken);
        var canonical = await this.authority.ReadAsync(request.LaunchId, cancellationToken);
        if (canonical is null || !await this.IsCurrentEpochAsync(request.RecoveryEpoch, cancellationToken) ||
            !WorkerRunnerAuthority.EqualRequests(canonical.Request, request) ||
            !await this.authority.ValidateAsync(canonical, authority, start: true, null, cancellationToken))
        {
            return Unknown();
        }

        bool reserved = await this.ledger.LockedAsync(request.LaunchId, (owner: this, request, canonical),
        static async (state, tx, entry, ct) =>
        {
            var (owner, request, canonical) = state;
            if (entry is not null)
            {
                return !entry.Stopping && WorkerRunnerAuthority.EqualRequests(entry.Request, request);
            }

            var deployment = owner.deployments.Resolve(canonical.Request);
            if (deployment?.IsPinnedTo(canonical.Request.Executable.ArtifactDigest) != true)
            {
                return false;
            }

            await WorkerRunnerLedger.WriteAsync(tx, new WorkerRunnerEntry(canonical.Request, deployment), ct);
            return true;
        }, cancellationToken);
        if (!reserved)
        {
            return Unknown();
        }

        return await this.ledger.LockedAsync(request.LaunchId, (owner: this, request, authority, canonical),
        static async (state, _, entry, ct) =>
        {
            var (owner, request, authority, canonical) = state;
            if (entry is not { Stopping: false, Deployment: { } deployment } ||
                !WorkerRunnerAuthority.EqualRequests(entry.Request, request))
            {
                return Unknown();
            }

            var observed = await owner.backend.LookupAsync(request.LaunchId, ct);
            if (observed.State != IsolatedWorkerState.Missing)
            {
                return await owner.CheckObservationAsync(observed, request.RecoveryEpoch, ct);
            }

            if (owner.deployments.Resolve(entry.Request) != deployment)
            {
                return Unknown();
            }

            return await owner.InvokeAsync(canonical, authority, new WorkerIsolationLaunch(entry.Request, deployment), null, null, ct);
        }, cancellationToken);
    }

    internal ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(authority);
        return this.StopCoreAsync(launchId, authority, null, null, cancellationToken);
    }

    internal ValueTask<IsolatedWorkerObservation> StopAsync(
        Guid launchId, SupervisedClaim authority, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(authority);
        ArgumentNullException.ThrowIfNull(epoch);
        return this.StopCoreAsync(launchId, authority, null, epoch, cancellationToken);
    }

    internal ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken) =>
        this.StopCoreAsync(launchId, null, null, null, cancellationToken);

    internal ValueTask<IsolatedWorkerObservation> StopRetiredAsync(
        Guid launchId, RecoveryScope scope, RecoveryEpoch epoch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(epoch);
        return this.StopCoreAsync(launchId, null, scope, epoch, cancellationToken);
    }

    private async ValueTask<IsolatedWorkerObservation> StopCoreAsync(
        Guid launchId, SupervisedClaim? claim, RecoveryScope? retirement, RecoveryEpoch? epoch, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        await this.VerifyStorageAsync(cancellationToken);
        var canonical = await this.authority.ReadAsync(launchId, cancellationToken);
        if (canonical is null || !await this.IsCurrentEpochAsync(epoch, cancellationToken) ||
            (canonical.Request.RecoveryEpoch is not null && this.recovery is null) ||
            !await this.authority.ValidateAsync(canonical, claim, start: false, retirement, cancellationToken))
        {
            return Unknown();
        }

        bool stopping = await this.ledger.LockedAsync(launchId, canonical,
        static async (canonical, tx, entry, ct) =>
        {
            if (entry is not null && !WorkerRunnerAuthority.EqualRequests(entry.Request, canonical.Request))
            {
                return false;
            }

            var pinned = entry ?? new WorkerRunnerEntry(canonical.Request, null);
            if (!pinned.Stopping)
            {
                await WorkerRunnerLedger.WriteAsync(tx, pinned with { Stopping = true }, ct);
            }

            return true;
        }, cancellationToken);
        if (!stopping)
        {
            return Unknown();
        }

        return await this.ledger.LockedAsync(launchId, (owner: this, launchId, claim, retirement, epoch, canonical),
        static async (state, tx, entry, ct) =>
        {
            var (owner, launchId, claim, retirement, epoch, canonical) = state;
            if (entry is not { Stopping: true })
            {
                return Unknown();
            }

            if (entry.Tombstone is { } prior && prior.RecoveryEpoch == epoch)
            {
                return prior;
            }

            var stopped = await owner.InvokeAsync(canonical, claim, null, retirement, epoch, ct);
            if (stopped is not { State: IsolatedWorkerState.Stopped, ActualSpend: { } spend } ||
                spend < 0 || spend > canonical.Request.SpendLimit)
            {
                return Unknown();
            }

            await WorkerRunnerLedger.WriteAsync(tx, entry with { Tombstone = stopped }, ct);
            return stopped;
        }, cancellationToken);
    }

    // A timed start deferral without a provider identity passes even when the backend never asked for acceptance: the provider ran
    // nothing, so a permit taken for it records a known refusal instead of an uncertain mutation. Every other answer needs acceptance and the current epoch.
    private async ValueTask<IsolatedWorkerObservation> InvokeAsync(WorkflowSupervisorLaunch launch, SupervisedClaim? claim,
        WorkerIsolationLaunch? startRequest, RecoveryScope? retirement, RecoveryEpoch? stopEpoch, CancellationToken cancellationToken)
    {
        bool start = startRequest is not null;
        if (!await this.authority.ValidateAsync(launch, claim, start, retirement, cancellationToken))
        {
            return Unknown();
        }

        var issued = startRequest is null ? stopEpoch : startRequest.Request.RecoveryEpoch;
        await using var permitBox = new RecoveryPermitBox(this, launch, claim, startRequest, retirement, issued);
        var observed = startRequest is not null
            ? await this.backend.StartAsync(startRequest, permitBox.AcceptAsync, cancellationToken)
            : await this.backend.StopAsync(launch.Id, stopEpoch, permitBox.AcceptAsync, cancellationToken);
        if (start && observed is { State: IsolatedWorkerState.Deferred, RecheckAt: not null } &&
            (!permitBox.Requested ||
                (observed.ExternalReference is null && observed.RecoveryEpoch == this.recovery?.Epoch)))
        {
            await permitBox.RecordNoMutationAsync();
            return await this.CheckObservationAsync(observed, issued, cancellationToken);
        }

        if (!permitBox.Accepted || observed.RecoveryEpoch != this.recovery?.Epoch ||
            (start ? observed.State is IsolatedWorkerState.Missing or IsolatedWorkerState.Unknown : observed.State != IsolatedWorkerState.Stopped))
        {
            return Unknown();
        }

        await permitBox.RecordCommittedAsync();
        return await this.CheckObservationAsync(observed, issued, cancellationToken);
    }

    private async ValueTask<IsolatedWorkerObservation> CheckObservationAsync(IsolatedWorkerObservation observed,
        RecoveryEpoch? issued, CancellationToken cancellationToken)
    {
        if (this.recovery?.Gate is ManagedRecoveryRuntimeGate &&
            (observed.RecoveryEpoch != issued || !await this.IsCurrentEpochAsync(issued, cancellationToken)))
        {
            return Unknown();
        }

        return observed;
    }

    private async ValueTask<bool> TryAcceptInvocationAsync(
        WorkflowSupervisorLaunch launch,
        SupervisedClaim? claim,
        bool start,
        RecoveryScope? retirement,
        RecoveryPermitBox permitBox,
        RecoveryEpoch? issued,
        CancellationToken ct)
    {
        if (!permitBox.TryMarkRequested() || issued != this.recovery?.Epoch ||
            !await this.authority.ValidateAsync(launch, claim, start, retirement, ct))
        {
            return false;
        }

        if (this.recovery?.Gate is ManagedRecoveryRuntimeGate managed && issued is not null)
        {
            return await this.AcceptManagedAsync(launch, claim, start, retirement, permitBox, managed, issued, ct);
        }

        if (this.recovery is { } session)
        {
            permitBox.Permit = await session.EnterAsync(
                SupervisorStore.Scope(launch.Request.Address),
                RecoveryMutation.WorkerLaunch,
                launch.Id,
                ct);
        }

        permitBox.Accepted = true;
        return true;
    }

    private async ValueTask<bool> AcceptManagedAsync(WorkflowSupervisorLaunch launch, SupervisedClaim? claim,
        bool start, RecoveryScope? retirement, RecoveryPermitBox permitBox, ManagedRecoveryRuntimeGate gate,
        RecoveryEpoch issued, CancellationToken cancellationToken)
    {
        try
        {
            permitBox.Permit = await gate.EnterWorkerAsync(issued, cancellationToken);
        }
        catch (RecoveryGateException)
        {
            return false;
        }

        if (!await this.authority.ValidateAsync(launch, claim, start, retirement, cancellationToken))
        {
            await permitBox.RecordNoMutationAsync();
            return false;
        }

        permitBox.Accepted = true;
        return true;
    }

    private static IsolatedWorkerObservation Unknown() => new(IsolatedWorkerState.Unknown);

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private sealed class RecoveryPermitBox(
        TrustedWorkerRunner owner, WorkflowSupervisorLaunch launch, SupervisedClaim? claim,
        WorkerIsolationLaunch? startRequest, RecoveryScope? retirement, RecoveryEpoch? issued) : IAsyncDisposable
    {
        private int requested;

        public IRecoveryMutationPermit? Permit { get; set; }

        public bool Accepted { get; set; }

        public bool Requested => Volatile.Read(ref this.requested) != 0;

        public ValueTask<bool> AcceptAsync(CancellationToken cancellationToken)
        {
            if (startRequest is not null && owner.deployments.Resolve(startRequest.Request) != startRequest.Deployment)
            {
                return ValueTask.FromResult(false);
            }

            return owner.TryAcceptInvocationAsync(launch, claim, startRequest is not null, retirement, this, issued, cancellationToken);
        }

        public bool TryMarkRequested() => Interlocked.Exchange(ref this.requested, 1) == 0;

        public ValueTask RecordNoMutationAsync() =>
            this.Permit is { } active ? active.RecordNoMutationAsync(CancellationToken.None) : ValueTask.CompletedTask;

        public ValueTask RecordCommittedAsync() =>
            this.Permit is { } active ? active.RecordCommittedAsync(CancellationToken.None) : ValueTask.CompletedTask;

        public ValueTask DisposeAsync() =>
            this.Permit is { } active ? active.DisposeAsync() : ValueTask.CompletedTask;
    }
}
