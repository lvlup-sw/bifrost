using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Concurrency;
using Bifrost.Collections;
using Bifrost.Contracts;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>The action to authorize against a pinned workflow generation.</summary>
public enum WorkflowRunOperation
{
    /// <summary>Admit or replay a workflow delivery.</summary>
    Start,

    /// <summary>Open a handle to an existing run.</summary>
    Connect,

    /// <summary>Read state or a terminal result.</summary>
    Read,

    /// <summary>Read committed history or follow progress.</summary>
    Observe,

    /// <summary>Deliver a signal.</summary>
    Signal,

    /// <summary>Request cancellation of a run.</summary>
    Cancel,

    /// <summary>Authorize compensation of committed work.</summary>
    Compensate,
}

/// <summary>Application policy evaluated for every operation on a workflow run.</summary>
public interface IWorkflowRunAccess
{
    /// <summary>Checks the current actor's grant for this operation on the exact run.</summary>
    /// <param name="principal">The authenticated caller supplied by the host.</param>
    /// <param name="run">The generation and activation addressed by the operation.</param>
    /// <param name="operation">The requested operation.</param>
    /// <param name="cancellationToken">Cancels the authorization check.</param>
    /// <returns>True only when the caller is authorized.</returns>
    ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
        WorkflowRunOperation operation, CancellationToken cancellationToken);
}

/// <summary>One local activation retains delivery keys for its lifetime. Capacity exhaustion never evicts a live run.</summary>
internal sealed class LocalWorkflowRegistry(
    CompiledService service, JsonSerializerOptions serializers, IContinuationBindings bindings, WorkflowSignalCatalog signals,
    LocalWorkflowJobs jobs, LocalDispatcher dispatcher, TimeProvider clock, int capacity) : IDisposable, IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly Dictionary<WorkflowRunIdentity, LocalWorkflowEntry> deliveries = [];
    private readonly Dictionary<WorkflowRunId, LocalWorkflowEntry> runs = [];
    private readonly string activation = Guid.NewGuid().ToString("N");

    // Each run gets its own runner. A format 4 program takes its compiled functions from this cache, so a run compiles nothing.
    private readonly PortableProgramCache? programs = PortableFunctions.IsPortable(service) ? new PortableProgramCache(PortableProgramCacheLimits.Default) : null;
    private TaskCompletionSource? shutdown;

    internal WorkflowRunIdentity? Identify<TState>(WorkflowHandle<TState> handle, string tenant, string deliveryKey)
    {
        var key = new VersionedKey(handle.Workflow, handle.Version);
        return handle.Service == service.Graph.ServiceKey &&
            service.Coordinator.Workflows.Any((handle, key), static (state, flow) => flow.Key == state.key && flow.StateSchema == state.handle.StateSchema)
            ? new WorkflowRunIdentity(tenant, deliveryKey, 1, key, service.Digest) { ActivationId = this.activation }
            : null;
    }

    internal bool TryFind<TState>(WorkflowHandle<TState> handle, WorkflowRunId id, [NotNullWhen(true)] out LocalWorkflowEntry? entry)
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.shutdown is not null, this);
            if (this.runs.TryGetValue(id, out entry) && handle.Equals(entry.Handle))
            {
                return true;
            }

            entry = null;
            return false;
        }
    }

    internal WorkflowStartResult<TState> Admit<TState>(WorkflowHandle<TState> handle, WorkflowRunIdentity run,
        TState state, LocalWorkflowClient client, CancellationToken cancellationToken)
    {
        var reader = this.Reader<TState>();
        var input = JsonSerializer.SerializeToElement(state, reader);
        if (this.programs is { } cache)
        {
            using var lease = cache.Acquire(new PortableProgramKey(run.Tenant, service.Digest, PortableProgramCache.SemanticsVersion), service);
            if (lease.Functions.CheckIngested(handle.StateSchema, JsonMarshal.GetRawUtf8Value(input)) is not null)
            {
                return new WorkflowStartResult<TState>.Rejected(JobStartFailure.InvalidRequest);
            }
        }

        LocalWorkflowEntry entry;
        bool replay;
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.shutdown is not null, this);
            cancellationToken.ThrowIfCancellationRequested();
            replay = this.deliveries.TryGetValue(run, out var existing);
            if (existing is not null)
            {
                entry = existing;
            }
            else
            {
                if (this.runs.Count >= capacity)
                {
                    return new WorkflowStartResult<TState>.Rejected(JobStartFailure.Full);
                }

                var runner = new LocalWorkflowRunner(service, bindings, dispatcher, jobs, clock, approvalHandler: null, this.programs);
                this.deliveries.Add(run, new LocalWorkflowEntry(run, handle, input, runner, signals, capacity));
                entry = this.deliveries[run];
                this.runs.Add(entry.Id, entry);
            }
        }

        if (replay && (!handle.Equals(entry.Handle) || !JsonElement.DeepEquals(entry.Initial, input)))
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.Conflict);
        }

        var receipt = new WorkflowStartReceipt(run.Tenant, run.Scope, run.Generation, handle.Service, handle.Workflow,
            handle.Version, run.GraphDigest, run.ActivationId!);
        return new WorkflowStartResult<TState>.Accepted(new LocalRun<TState>(entry, client, reader), receipt, replay);
    }

    internal WorkflowRun<TState> Bind<TState>(LocalWorkflowEntry entry, LocalWorkflowClient client) =>
        new LocalRun<TState>(entry, client, this.Reader<TState>());

    public void Dispose() => _ = this.CloseAsync();

    public ValueTask DisposeAsync() => new(this.CloseAsync());

    private Task CloseAsync()
    {
        lock (this.gate)
        {
            var drain = TrackedLoopOwner.StopOnceAsync(ref this.shutdown, this.runs.Values, TrackedLoopOwner.DisposeAllAsync);
            return this.runs.Values.Any(static entry => entry.Lifetime.InOperation) ? Task.CompletedTask : drain;
        }
    }

    private JsonTypeInfo<TState> Reader<TState>()
    {
        if (!serializers.IsReadOnly)
        {
            serializers.MakeReadOnly();
        }

        var reader = (JsonTypeInfo<TState>)serializers.GetTypeInfo(typeof(TState));
        HostPreflight.ValidateSerializerContract(reader);
        return reader;
    }
}

internal sealed class LocalWorkflowClient(
    LocalWorkflowRegistry registry, RemoteJobPrincipal principal, IWorkflowRunAccess policy) : IWorkflowRunClient
{
    private bool Authenticated => !ReferenceEquals(principal, InProcessJobAccess.Principal) &&
        !string.IsNullOrWhiteSpace(principal.TenantId) && !string.IsNullOrWhiteSpace(principal.ActorId);

    public async ValueTask<WorkflowStartResult<TState>> StartAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        cancellationToken.ThrowIfCancellationRequested();
        if (!this.Authenticated)
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.Unauthenticated);
        }

        try
        {
            _ = WireJson.Serialize(new JobStartKeyV1(1, new(workflow.Service, workflow.Workflow, workflow.Version), deliveryKey));
        }
        catch (JsonException)
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.InvalidRequest);
        }

        if (registry.Identify(workflow, principal.TenantId, deliveryKey) is not { } run)
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.InvalidRequest);
        }

        if (!await this.AllowsAsync(run, WorkflowRunOperation.Start, cancellationToken) ||
            !await this.AllowsAsync(run, WorkflowRunOperation.Connect, cancellationToken))
        {
            return new WorkflowStartResult<TState>.Rejected(JobStartFailure.NotFound);
        }

        return registry.Admit(workflow, run, initialState, this, cancellationToken);
    }

    public async ValueTask<WorkflowRun<TState>?> GetRunAsync<TState>(WorkflowHandle<TState> workflow, WorkflowRunId id,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(id);
        cancellationToken.ThrowIfCancellationRequested();
        return registry.TryFind(workflow, id, out var entry) &&
            await this.AllowsAsync(entry.Identity, WorkflowRunOperation.Connect, cancellationToken)
            ? registry.Bind<TState>(entry, this)
            : null;
    }

    internal async ValueTask DemandAsync(WorkflowRunIdentity run, WorkflowRunOperation operation, LocalWorkflowLifetime.Lease lease)
    {
        if (!await this.AllowsAsync(run, operation, lease.Token))
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        lease.ThrowIfCancellationRequested();
    }

    internal async ValueTask<bool> AllowsAsync(WorkflowRunIdentity run, WorkflowRunOperation operation, LocalWorkflowLifetime.Lease lease)
    {
        bool allowed = await this.AllowsAsync(run, operation, lease.Token);
        lease.ThrowIfCancellationRequested();
        return allowed;
    }

    private ValueTask<bool> AllowsAsync(WorkflowRunIdentity run, WorkflowRunOperation operation, CancellationToken cancellationToken) =>
        this.Authenticated && run.Tenant == principal.TenantId
            ? policy.AuthorizeAsync(principal, run, operation, cancellationToken)
            : ValueTask.FromResult(false);
}

/// <summary>Isolates each run's mailbox and execution lifetime from the caller's DI scope and cancellation token.</summary>
internal sealed class LocalWorkflowEntry : IAsyncDisposable
{
    private readonly TaskCompletionSource<LocalWorkflowJsonResult> execution = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly LocalWorkflowRunner runner;
    private readonly LocalWorkflowScope scope;
    private readonly WorkflowSignalCatalog signals;
    private readonly int capacity;
    private readonly HashSet<(string Name, string Key)> deliveries = [];

    internal LocalWorkflowEntry(WorkflowRunIdentity run, object handle, JsonElement initial, LocalWorkflowRunner runner,
        WorkflowSignalCatalog signals, int capacity)
    {
        this.Identity = run;
        this.Handle = handle;
        this.Initial = initial;
        this.runner = runner;
        this.Lifetime = new(initial);
        runner.Lifetime = this.Lifetime;
        this.signals = signals;
        this.capacity = capacity;
        this.scope = new() { Tenant = run.Tenant, Scope = run.Scope, Generation = run.Generation };
        TrackedLoopOwner.Publish(this.execution, this.ExecuteAsync());
    }

    internal WorkflowRunId Id { get; } = new(Guid.NewGuid().ToString("N"));

    internal WorkflowRunIdentity Identity { get; }

    internal object Handle { get; }

    internal JsonElement Initial { get; }

    internal LocalWorkflowLifetime Lifetime { get; }

    internal Task<LocalWorkflowJsonResult> Execution => this.execution.Task;

    public ValueTask DisposeAsync() => this.Lifetime.DisposeAsync();

    internal async ValueTask<WorkflowSignalDisposition> SignalAsync<T>(WorkflowSignal<T> signal, T payload,
        string deliveryKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryKey);
        using var signalLease = await this.Lifetime.Signals.AcquireAsync(cancellationToken);
        var key = (signal.Name, deliveryKey);
        if (!this.deliveries.Contains(key))
        {
            if (this.Execution.IsCompleted)
            {
                return WorkflowSignalDisposition.Ignored;
            }

            if (this.deliveries.Count >= this.capacity)
            {
                throw new InvalidOperationException("Local signal capacity exhausted. Increase AddLocalWorkflows capacity.");
            }
        }

        var delivery = await this.runner.SignalAsync(this.Identity.Workflow, this.scope, this.signals, signal, payload,
            deliveryKey, cancellationToken);
        if (delivery is WorkflowSignalDisposition.Buffered or WorkflowSignalDisposition.Consumed)
        {
            this.deliveries.Add(key);
        }

        return delivery;
    }

    private async Task<LocalWorkflowJsonResult> ExecuteAsync()
    {
        using var execution = this.Lifetime.Enter(default);
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        return await this.runner.RunJsonAsync(this.Identity.Workflow, this.scope, this.Initial, this.Lifetime.Forward);
    }
}

internal sealed class LocalRun<TState>(LocalWorkflowEntry entry, LocalWorkflowClient client, JsonTypeInfo<TState> reader)
    : WorkflowRun<TState>(entry.Id)
{
    public override async ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal,
        TPayload payload, string deliveryKey, CancellationToken cancellationToken = default)
    {
        using var lease = entry.Lifetime.Enter(cancellationToken);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Signal, lease);
        return await entry.SignalAsync(signal, payload, deliveryKey, lease.Token);
    }

    public override async ValueTask<WorkflowSnapshot<TState>> GetSnapshotAsync(CancellationToken cancellationToken = default)
    {
        using var lease = entry.Lifetime.Enter(cancellationToken);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, lease);
        if (!entry.Execution.IsCompleted)
        {
            return new(
                entry.Lifetime.Position.Deserialize(reader)
                    ?? throw new InvalidOperationException("Workflow position deserialized to null."),
                null);
        }

        var completion = this.Project(await entry.Execution.WaitAsync(lease.Token));
        return new(completion.State, completion);
    }

    public override async ValueTask<WorkflowCompletion<TState>> WaitForCompletionAsync(CancellationToken cancellationToken = default)
    {
        using var lease = entry.Lifetime.Enter(cancellationToken);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, lease);
        var result = await entry.Execution.WaitAsync(lease.Token);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, lease);
        return this.Project(result);
    }

    public override async ValueTask<WorkflowCancellationResult<TState>> RequestCancellationAsync(CancellationToken cancellationToken = default)
    {
        using var lease = entry.Lifetime.Enter(cancellationToken);
        if (!await entry.Lifetime.RequestAsync(client, entry.Identity, lease))
        {
            return new WorkflowCancellationResult<TState>.Refused();
        }

        if (!entry.Execution.IsCompleted)
        {
            return new WorkflowCancellationResult<TState>.Pending();
        }

        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, lease);
        return new WorkflowCancellationResult<TState>.Completed(this.Project(await entry.Execution.WaitAsync(lease.Token)));
    }

    private WorkflowCompletion<TState> Project(LocalWorkflowJsonResult result)
    {
        var state = result.State.Deserialize(reader)
            ?? throw new InvalidOperationException("Workflow state deserialized to null.");
        return result.Outcome switch
        {
            EdgeKind.Success => new WorkflowCompletion<TState>.Succeeded(state),
            EdgeKind.Cancelled => new WorkflowCompletion<TState>.Cancelled(state),
            EdgeKind.Superseded => new WorkflowCompletion<TState>.Superseded(state),
            _ => new WorkflowCompletion<TState>.Failed(state, result.Outcome.ToString()),
        };
    }
}
