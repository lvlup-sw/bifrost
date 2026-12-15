using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Execution.Continuation;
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
    LocalWorkflowJobs jobs, LocalDispatcher dispatcher, TimeProvider clock, int capacity) : IDisposable
{
    private readonly Lock gate = new();
    private readonly Dictionary<WorkflowRunIdentity, LocalWorkflowEntry> deliveries = [];
    private readonly Dictionary<WorkflowRunId, LocalWorkflowEntry> runs = [];
    private readonly string activation = Guid.NewGuid().ToString("N");
    private bool disposed;

    internal WorkflowRunIdentity? Identify<TState>(WorkflowHandle<TState> handle, string tenant, string deliveryKey)
    {
        var key = new VersionedKey(handle.Workflow, handle.Version);
        return handle.Service == service.Graph.ServiceKey &&
            service.Coordinator.Workflows.Any(flow => flow.Key == key && flow.StateSchema == handle.StateSchema)
            ? new WorkflowRunIdentity(tenant, deliveryKey, 1, key, service.Digest) { ActivationId = this.activation }
            : null;
    }

    internal LocalWorkflowEntry? Find<TState>(WorkflowHandle<TState> handle, WorkflowRunId id)
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            return this.runs.TryGetValue(id, out var entry) && handle.Equals(entry.Handle) ? entry : null;
        }
    }

    internal WorkflowStartResult<TState> Admit<TState>(WorkflowHandle<TState> handle, WorkflowRunIdentity run,
        TState state, LocalWorkflowClient client, CancellationToken cancellationToken)
    {
        var reader = (JsonTypeInfo<TState>)serializers.GetTypeInfo(typeof(TState));
        var input = JsonSerializer.SerializeToElement(state, reader);
        LocalWorkflowEntry entry;
        bool replay;
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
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

                var runner = new LocalWorkflowRunner(service, bindings, dispatcher, jobs, clock);
                entry = new LocalWorkflowEntry(run, handle, input, runner, signals, capacity);
                this.deliveries.Add(run, entry);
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
        new LocalRun<TState>(entry, client, (JsonTypeInfo<TState>)serializers.GetTypeInfo(typeof(TState)));

    public void Dispose()
    {
        lock (this.gate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
        }

        foreach (var entry in this.runs.Values)
        {
            entry.Dispose();
        }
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
        return registry.Find(workflow, id) is { } entry &&
            await this.AllowsAsync(entry.Identity, WorkflowRunOperation.Connect, cancellationToken)
            ? registry.Bind<TState>(entry, this)
            : null;
    }

    internal async ValueTask DemandAsync(WorkflowRunIdentity run, WorkflowRunOperation operation, CancellationToken cancellationToken)
    {
        if (!await this.AllowsAsync(run, operation, cancellationToken))
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private ValueTask<bool> AllowsAsync(WorkflowRunIdentity run, WorkflowRunOperation operation, CancellationToken cancellationToken) =>
        this.Authenticated && run.Tenant == principal.TenantId
            ? policy.AuthorizeAsync(principal, run, operation, cancellationToken)
            : ValueTask.FromResult(false);
}

/// <summary>Isolates each run's mailbox and execution lifetime from the caller's DI scope and cancellation token.</summary>
internal sealed class LocalWorkflowEntry : IDisposable
{
    private readonly Lock positionGate = new();
    private JsonElement position;
    private readonly LocalWorkflowRunner runner;
    private readonly LocalWorkflowScope scope;
    private readonly WorkflowSignalCatalog signals;
    private readonly int capacity;
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly HashSet<(string Name, string Key)> deliveries = [];
    private readonly CancellationTokenSource stop = new();

    internal LocalWorkflowEntry(WorkflowRunIdentity run, object handle, JsonElement initial, LocalWorkflowRunner runner,
        WorkflowSignalCatalog signals, int capacity)
    {
        this.Identity = run;
        this.Handle = handle;
        this.Initial = initial;
        this.position = initial;
        this.runner = runner;
        runner.OnRootPosition = state =>
        {
            lock (this.positionGate)
            {
                this.position = state;
            }
        };
        this.signals = signals;
        this.capacity = capacity;
        this.scope = new() { Tenant = run.Tenant, Scope = run.Scope, Generation = run.Generation };
        this.Execution = this.ExecuteAsync(this.stop.Token);
    }

    internal WorkflowRunId Id { get; } = new(Guid.NewGuid().ToString("N"));

    internal WorkflowRunIdentity Identity { get; }

    internal object Handle { get; }

    internal JsonElement Initial { get; }

    internal JsonElement Position
    {
        get
        {
            lock (this.positionGate)
            {
                return this.position;
            }
        }
    }

    internal Task<LocalWorkflowJsonResult> Execution { get; }

    internal Task CancelAsync() => this.stop.CancelAsync();

    internal async ValueTask<WorkflowSignalDisposition> SignalAsync<T>(WorkflowSignal<T> signal, T payload,
        string deliveryKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryKey);
        await this.gate.WaitAsync(cancellationToken);
        try
        {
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
        finally
        {
            this.gate.Release();
        }
    }

    public void Dispose()
    {
        this.stop.Cancel();
        this.stop.Dispose();
        this.gate.Dispose();
    }

    private async Task<LocalWorkflowJsonResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        await Task.Yield();
        try
        {
            return await this.runner.RunJsonAsync(this.Identity.Workflow, this.scope, this.Initial, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new LocalWorkflowJsonResult(EdgeKind.Cancelled, this.Position, [], false);
        }
    }
}

internal sealed class LocalRun<TState>(LocalWorkflowEntry entry, LocalWorkflowClient client, JsonTypeInfo<TState> reader)
    : WorkflowRun<TState>(entry.Id)
{
    public override async ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal,
        TPayload payload, string deliveryKey, CancellationToken cancellationToken = default)
    {
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Signal, cancellationToken);
        return await entry.SignalAsync(signal, payload, deliveryKey, cancellationToken);
    }

    public override async ValueTask<WorkflowSnapshot<TState>> GetSnapshotAsync(CancellationToken cancellationToken = default)
    {
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, cancellationToken);
        if (!entry.Execution.IsCompleted)
        {
            return new(entry.Position.Deserialize(reader)!, null);
        }

        var completion = this.Project(await entry.Execution.WaitAsync(cancellationToken));
        return new(completion.State, completion);
    }

    public override async ValueTask<WorkflowCompletion<TState>> WaitForCompletionAsync(CancellationToken cancellationToken = default)
    {
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, cancellationToken);
        var result = await entry.Execution.WaitAsync(cancellationToken);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, cancellationToken);
        return this.Project(result);
    }

    public override async ValueTask<WorkflowCancellationResult<TState>> RequestCancellationAsync(CancellationToken cancellationToken = default)
    {
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, cancellationToken);
        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Cancel, cancellationToken);
        if (!entry.Execution.IsCompleted)
        {
            await entry.CancelAsync();
        }

        if (!entry.Execution.IsCompleted)
        {
            return new WorkflowCancellationResult<TState>.Pending();
        }

        await client.DemandAsync(entry.Identity, WorkflowRunOperation.Read, cancellationToken);
        return new WorkflowCancellationResult<TState>.Completed(this.Project(await entry.Execution.WaitAsync(cancellationToken)));
    }

    private WorkflowCompletion<TState> Project(LocalWorkflowJsonResult result)
    {
        var state = result.State.Deserialize(reader)!;
        return result.Outcome switch
        {
            EdgeKind.Success => new WorkflowCompletion<TState>.Succeeded(state),
            EdgeKind.Cancelled => new WorkflowCompletion<TState>.Cancelled(state),
            EdgeKind.Superseded => new WorkflowCompletion<TState>.Superseded(state),
            _ => new WorkflowCompletion<TState>.Failed(state, result.Outcome.ToString()),
        };
    }
}
