using System.Collections.Immutable;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Testing;

/// <summary>Describes the last drive. A step starts the runner or fires all workflow timers at one instant.</summary>
public sealed record WorkflowHarnessProgress<TState>(int Steps, bool BudgetExhausted, DateTimeOffset? NextTimer,
    LocalApprovalPrompt? Approval, LocalWorkflowRunResult<TState>? Result);

/// <summary>Drives a compiled local workflow with typed test jobs and virtual time.</summary>
/// <remarks>Use one driver at a time. Supply deterministic bindings and isolated test handlers.
/// Restart replays inputs and recorded handler outcomes in memory. It does not test durable recovery.</remarks>
public sealed class WorkflowHarness<TState> : IAsyncDisposable
{
    private readonly CompiledService service;
    private readonly IContinuationBindings bindings;
    private readonly JsonSerializerOptions serializers;
    private readonly VersionedKey key;
    private readonly JsonTypeInfo<TState> stateInfo;
    private readonly JsonElement initial;
    private readonly LocalWorkflowScope scope;
    private readonly WorkflowClock clock;
    private readonly WorkflowSignalCatalog signals;
    private readonly Dictionary<VersionedKey, IJob> jobs = [];
    private readonly WorkflowInputs inputs = new();
    private TaskCompletionSource paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private CancellationTokenSource lifetime = new();
    private LocalDispatcher? dispatcher;
    private LocalWorkflowRunner? runner;
    private LocalScheduleBindings? schedules;
    private TaskCompletionSource<LocalWorkflowRunResult<TState>>? run;
    private TaskCompletionSource<LocalApprovalDecision>? decision;
    private LocalApprovalPrompt? approval;
    private LocalWorkflowRunResult<TState>? result;
    private readonly TaskCompletionSource closing = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Dictionary<string, int> permits = new(StringComparer.Ordinal);
    private readonly WorkflowHarnessReplay history = new();
    private bool draining;
    private bool replaying;
    private bool disposed;

    /// <summary>Creates a driver pinned to a catalog workflow and a snapshot of its initial state.</summary>
    public WorkflowHarness(CompiledService service, IContinuationBindings bindings, JsonSerializerOptions serializers,
        WorkflowHandle<TState> workflow, TState initialState, DateTimeOffset start, LocalWorkflowScope? scope = null)
    {
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(serializers);
        ArgumentNullException.ThrowIfNull(workflow);
        this.key = new(workflow.Workflow, workflow.Version);
        if (service.Graph.ServiceKey != workflow.Service ||
            !service.Transitions.Any(table => table.Key == this.key && table.StateSchema == workflow.StateSchema))
        {
            throw new ArgumentException("The workflow handle must match the service, version and state schema.", nameof(workflow));
        }

        this.service = service;
        this.bindings = bindings;
        this.serializers = serializers;
        this.stateInfo = (JsonTypeInfo<TState>)serializers.GetTypeInfo(typeof(TState));
        this.initial = JsonSerializer.SerializeToElement(initialState, this.stateInfo);
        this.scope = scope ?? new LocalWorkflowScope { Tenant = "test", Scope = "workflow" };
        this.clock = new(start, this.NotifyWaiting);
        this.signals = new(service, bindings);
    }

    /// <summary>Gets the virtual clock shared with handlers. Advance it through the driver.</summary>
    public TimeProvider Clock => this.clock;

    /// <summary>Gets the earliest outstanding workflow deadline, if any.</summary>
    public DateTimeOffset? NextTimer => this.clock.NextTimer;

    /// <summary>Registers a reader for an explicit signal absent from the generated bindings.</summary>
    public WorkflowHarness<TState> AddSignal<TPayload>(WorkflowSignal<TPayload> signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        this.RequireConfigurable();
        this.signals.Add(signal, this.serializers);
        return this;
    }

    /// <summary>Overrides the default single permit for a compiled dependency across all pools.</summary>
    public WorkflowHarness<TState> WithDependencyLimit(string dependency, int limit)
    {
        this.RequireConfigurable();
        ArgumentException.ThrowIfNullOrWhiteSpace(dependency);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        if (!this.service.Dispatcher.Jobs.Any(job => job.Dependency == dependency))
        {
            throw new ArgumentException("Unknown dependency.", nameof(dependency));
        }

        this.permits[dependency] = limit;
        return this;
    }

    /// <summary>Supplies explicit local schedule bindings when the compiled service declares schedules without generated bindings.</summary>
    public WorkflowHarness<TState> WithSchedules(LocalScheduleBindings schedules)
    {
        ArgumentNullException.ThrowIfNull(schedules);
        this.RequireConfigurable();
        if (!schedules.Matches(this.service.Dispatcher))
        {
            throw new ArgumentException("The local schedule bindings do not match the compiled dispatcher.", nameof(schedules));
        }

        this.schedules = schedules;
        return this;
    }

    /// <summary>Supplies a synchronous test result per attempt.</summary>
    public WorkflowHarness<TState> Fake<TRequest, TResult>(TypedJob<TRequest, TResult> job, Func<TRequest, TResult> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return this.Fake(job, (request, _, _) => ValueTask.FromResult(handler(request)));
    }

    /// <summary>Supplies a test handler that can exercise attempt context, memoization and retries.</summary>
    public WorkflowHarness<TState> Fake<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        Func<TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(handler);
        this.RequireConfigurable();
        this.jobs.Add(job.Key, new TestJob<TRequest, TResult>(job, handler, this.serializers));
        return this;
    }

    /// <summary>Returns a typed snapshot of the requests in attempt order, including retries.</summary>
    public ImmutableArray<TRequest> Invocations<TRequest, TResult>(TypedJob<TRequest, TResult> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        return this.jobs.TryGetValue(job.Key, out var fake)
            && fake is TestJob<TRequest, TResult> typed
            && IsEquivalentJob(typed.Job, job)
            ? typed.Invocations()
            : throw new ArgumentException("Register the exact job with Fake before inspecting its invocations.", nameof(job));
    }

    private static bool IsEquivalentJob<TRequest, TResult>(TypedJob<TRequest, TResult> registered, TypedJob<TRequest, TResult> requested) =>
        registered.Key == requested.Key
        && StringComparer.Ordinal.Equals(registered.Input.Id, requested.Input.Id)
        && StringComparer.Ordinal.Equals(registered.Result.Id, requested.Result.Id);

    /// <summary>Starts the run and follows timers until completion, an external wait or budget exhaustion.</summary>
    public Task<WorkflowHarnessProgress<TState>> RunUntilIdleAsync(int maxSteps, CancellationToken cancellationToken = default) =>
        this.DriveAsync(null, maxSteps, cancellationToken);

    /// <summary>Drives deadlines in order up to and including the target instant, subject to the step budget.</summary>
    public Task<WorkflowHarnessProgress<TState>> AdvanceAsync(TimeSpan duration, int maxSteps, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.Zero);
        return this.DriveAsync(duration, maxSteps, cancellationToken);
    }

    /// <summary>Delivers a signal, including before the first step, and drains immediately runnable work.</summary>
    public async ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal,
        TPayload payload, string deliveryKey, CancellationToken cancellationToken = default)
    {
        using var lease = await this.EnterAsync(cancellationToken);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryKey);
        cancellationToken.ThrowIfCancellationRequested();
        this.EnsureRunner();
        await this.FinishInputAsync(cancellationToken);
        if (this.result is not null)
        {
            return WorkflowSignalDisposition.Ignored;
        }

        if (!this.signals.TryResolve(this.key, signal, out var reader))
        {
            return WorkflowSignalDisposition.Conflict;
        }

        var snapshot = JsonSerializer.SerializeToElement(payload, reader);
        var disposition = WorkflowSignalDisposition.Conflict;
        await this.ApplyAsync(async () =>
        {
            disposition = await this.runner!.SignalAsync(this.key, this.scope, this.signals, signal,
                snapshot.Deserialize(reader)!, deliveryKey, this.lifetime.Token);
            return disposition == WorkflowSignalDisposition.Consumed;
        }, cancellationToken);
        return disposition;
    }

    /// <summary>Resolves the pending review and drains immediately runnable work.</summary>
    public async Task DecideAsync(LocalApprovalDecision decision, CancellationToken cancellationToken = default)
    {
        using var lease = await this.EnterAsync(cancellationToken);
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (!Enum.IsDefined(decision))
        {
            throw new ArgumentOutOfRangeException(nameof(decision));
        }

        await this.FinishInputAsync(cancellationToken);
        await this.ApplyAsync(() =>
        {
            var pending = this.decision ?? throw new InvalidOperationException("No approval is pending.");
            this.decision = null;
            this.approval = null;
            pending.SetResult(decision);
        }, cancellationToken);
    }

    /// <summary>Recreates the local runner and replays retained inputs without invoking completed test jobs again.</summary>
    public async Task RestartAsync(CancellationToken cancellationToken = default)
    {
        using var lease = await this.EnterAsync(cancellationToken);
        ObjectDisposedException.ThrowIf(this.disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (this.draining && ((this.run?.Task is { IsCompleted: false } && !this.paused.Task.IsCompleted) ||
            !this.dispatcher!.WaitForIdleAsync(CancellationToken.None).IsCompletedSuccessfully))
        {
            throw new InvalidOperationException("Finish the outstanding handler before restarting.");
        }

        await this.StopAsync();
        this.history.Rewind();
        this.lifetime = new();
        this.clock.Reset();
        this.run = null;
        this.draining = false;
        this.result = null;
        this.approval = null;
        this.decision = null;
        this.replaying = true;
        this.EnsureRunner();
        var replay = this.inputs.Replay();
        while (replay.Count != 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            this.paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
            if (await replay.Take().Body())
            {
                await this.DrainAsync(cancellationToken);
            }
        }

        this.history.VerifyComplete();
        this.replaying = false;
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        this.closing.TrySetResult();
        using var lease = await this.EnterAsync(CancellationToken.None, shutdown: true);
        if (this.disposed)
        {
            return;
        }

        this.disposed = true;
        await this.StopAsync();
    }

    private async ValueTask<KeyedAsyncMutex<object>.Lease> EnterAsync(CancellationToken token, bool shutdown = false)
    {
        using var acquisition = ResourceAcquisition.Own(await WorkflowDriverGates.Transitions.AcquireAsync(this, token));
        ObjectDisposedException.ThrowIf(!shutdown && this.closing.Task.IsCompleted, this);
        return acquisition.Transfer();
    }

    private async Task<WorkflowHarnessProgress<TState>> DriveAsync(TimeSpan? duration, int maxSteps, CancellationToken cancellationToken)
    {
        using var lease = await this.EnterAsync(cancellationToken);
        var target = this.clock.GetUtcNow() + duration;
        ObjectDisposedException.ThrowIf(this.disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(maxSteps);
        cancellationToken.ThrowIfCancellationRequested();
        await this.FinishInputAsync(cancellationToken);
        var steps = 0;
        if (this.run is null && maxSteps > 0)
        {
            this.EnsureRunner();
            await this.ApplyAsync(this.StartRun, cancellationToken);
            steps++;
        }

        while (steps < maxSteps && this.NextTimer is { } due && (target is null || due <= target))
        {
            await this.ApplyAsync(() => this.clock.Time.SetUtcNow(due), cancellationToken);
            steps++;
        }

        var exhausted = this.run is null || (this.NextTimer is { } next && (target is null || next <= target));
        if (!exhausted && target is { } until && until > this.clock.GetUtcNow())
        {
            await this.ApplyAsync(() => this.clock.Time.SetUtcNow(until), cancellationToken, resume: false);
        }

        return new(steps, exhausted, this.NextTimer, this.approval, this.result);
    }

    private void StartRun()
    {
        var execution = this.runner!.RunAsync(
            this.key, this.scope, this.initial.Deserialize(this.stateInfo)!, this.stateInfo, this.lifetime.Token);
        this.run = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TrackedLoopOwner.Publish(this.run, execution);
    }

    private Task ApplyAsync(Action input, CancellationToken cancellationToken, bool resume = true) =>
        this.ApplyAsync(() =>
        {
            input();
            return ValueTask.FromResult(resume);
        }, cancellationToken);

    private async Task ApplyAsync(Func<ValueTask<bool>> input, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        this.paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        if (await this.inputs.DeliverAsync(input))
        {
            await this.DrainAsync(cancellationToken);
        }
    }

    private async Task FinishInputAsync(CancellationToken cancellationToken)
    {
        if (this.replaying)
        {
            throw new InvalidOperationException("Restart did not finish. Retry RestartAsync before driving the workflow.");
        }

        if (this.draining)
        {
            await this.DrainAsync(cancellationToken);
        }
    }

    private void NotifyWaiting() => this.paused.TrySetResult();

    private async Task DrainAsync(CancellationToken cancellationToken)
    {
        this.draining = true;
        var execution = this.run?.Task ?? throw new InvalidOperationException("The workflow has not started.");
        await Task.WhenAny(execution, this.paused.Task, this.closing.Task).WaitAsync(cancellationToken);
        ObjectDisposedException.ThrowIf(this.closing.Task.IsCompleted, this);
        var idle = this.dispatcher!.WaitForIdleAsync(cancellationToken);
        await Task.WhenAny(idle, this.closing.Task).WaitAsync(cancellationToken);
        ObjectDisposedException.ThrowIf(this.closing.Task.IsCompleted, this);
        await idle.WaitAsync(cancellationToken);
        if (execution.IsCompleted)
        {
            this.result = await execution.WaitAsync(cancellationToken);
        }

        this.draining = false;
    }

    private void RequireConfigurable()
    {
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (this.runner is not null)
        {
            throw new InvalidOperationException("Register jobs and signals before starting or delivering input.");
        }
    }

    private void EnsureRunner()
    {
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (this.runner is not null)
        {
            return;
        }

        this.signals.Validate();
        var worker = new WorkerBindings(this.service.Worker, this.service.Digest);
        var adapters = new LocalWorkflowJobs();
        foreach (var job in this.jobs.Values)
        {
            job.Bind(worker, adapters, this);
        }

        var limits = this.service.Dispatcher.Pools.ToDictionary(pool => pool.Key,
            pool => new LocalPoolLimits
            {
                Pending = pool.Capacity,
                PendingPerTenant = pool.Capacity,
                Concurrency = 1,
                DependencyLimits = this.service.Dispatcher.Jobs.Where(job => job.Pool == pool.Key && job.Dependency is not null)
                    .Select(job => job.Dependency!).Distinct(StringComparer.Ordinal)
                    .ToDictionary(name => name, name => this.permits.GetValueOrDefault(name, 1), StringComparer.Ordinal),
            });
        var scheduleBindings = this.schedules ?? LocalScheduleBindings.CreateGenerated(this.service, this.serializers);
        this.dispatcher = new(this.service.Dispatcher, worker.Build(), this.service.Digest, limits, this.clock.Time,
            capabilities: null, schedules: scheduleBindings);
        this.runner = new(this.service, this.bindings, this.dispatcher, adapters, this.clock, this.RequestApprovalAsync)
        {
            ReplayIdentity = this.history.NextIdentity,
            UntimedSignalWaiting = this.NotifyWaiting,
        };
    }

    private ValueTask<LocalApprovalDecision> RequestApprovalAsync(LocalApprovalPrompt prompt, CancellationToken cancellationToken)
    {
        this.approval = prompt;
        this.decision = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = this.decision.Task.WaitAsync(cancellationToken);
        this.NotifyWaiting();
        return new(pending);
    }

    private async Task StopAsync()
    {
        await this.lifetime.CancelAsync();
        if (this.dispatcher is not null)
        {
            await this.dispatcher.DisposeAsync();
            await this.AwaitCanceledRunAsync();
            this.dispatcher = null;
            this.runner = null;
        }

        this.lifetime.Dispose();
    }

    private async Task AwaitCanceledRunAsync()
    {
        if (this.run?.Task is not { } active)
        {
            return;
        }

        try
        {
            await active.WaitAsync(CancellationToken.None);
        }
        catch (OperationCanceledException) when (this.lifetime.IsCancellationRequested)
        {
        }
    }

    private interface IJob
    {
        void Bind(WorkerBindings worker, LocalWorkflowJobs adapters, WorkflowHarness<TState> owner);
    }

    private sealed class TestJob<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        Func<TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, JsonSerializerOptions serializers) : IJob
    {
        private readonly JsonTypeInfo<TRequest> requestInfo = (JsonTypeInfo<TRequest>)serializers.GetTypeInfo(typeof(TRequest));
        private readonly JsonTypeInfo<TResult> resultInfo = (JsonTypeInfo<TResult>)serializers.GetTypeInfo(typeof(TResult));
        private readonly System.Collections.Concurrent.ConcurrentQueue<JsonElement> attempts = new();

        internal TypedJob<TRequest, TResult> Job => job;

        internal ImmutableArray<TRequest> Invocations() =>
            [.. this.attempts.Select(attempt => attempt.Deserialize(this.requestInfo)!)];

        public void Bind(WorkerBindings worker, LocalWorkflowJobs adapters, WorkflowHarness<TState> owner)
        {
            var contract = owner.service.Worker.Jobs.Single(entry => entry.Key == job.Key);
            worker.Bind(job, contract.Handler.Id, (context, request, token) => this.InvokeAsync(owner, context, request, token));
            adapters.Bind(job, this.requestInfo, this.resultInfo);
        }

        private async ValueTask<TResult> InvokeAsync(WorkflowHarness<TState> owner, JobAttemptContext context,
            TRequest request, CancellationToken cancellationToken)
        {
            var input = JsonSerializer.SerializeToElement(request, this.requestInfo);
            if (owner.replaying)
            {
                return owner.history.Read(job.Key, input, context, this.resultInfo);
            }

            var pinned = owner.history.Pin(context);
            TResult result;
            try
            {
                result = await handler(request, pinned, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                owner.history.Record(job.Key, input, pinned.EffectId, default, ExceptionDispatchInfo.Capture(exception));
                this.attempts.Enqueue(input);
                throw;
            }

            var output = JsonSerializer.SerializeToElement(result, this.resultInfo);
            owner.history.Record(job.Key, input, pinned.EffectId, output, null);
            this.attempts.Enqueue(input);
            return result;
        }
    }
}

/// <summary>Each driver has an independent gate. Its last waiter releases the entry, including after shutdown.</summary>
internal static class WorkflowDriverGates
{
    internal static KeyedAsyncMutex<object> Transitions { get; } =
        ProcessLifetime.Own(new KeyedAsyncMutex<object>(ReferenceEqualityComparer.Instance)).Value;
}
