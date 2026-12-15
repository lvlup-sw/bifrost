using System.Collections.Immutable;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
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
    private Task<LocalWorkflowRunResult<TState>>? run;
    private TaskCompletionSource<LocalApprovalDecision>? decision;
    private LocalApprovalPrompt? approval;
    private LocalWorkflowRunResult<TState>? result;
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
        return this.jobs.TryGetValue(job.Key, out var fake) && fake is TestJob<TRequest, TResult> typed && typed.Job == job
            ? typed.Invocations()
            : throw new ArgumentException("Register the exact job with Fake before inspecting its invocations.", nameof(job));
    }

    /// <summary>Starts the run and follows timers until completion, an external wait or budget exhaustion.</summary>
    public Task<WorkflowHarnessProgress<TState>> RunUntilIdleAsync(int maxSteps, CancellationToken cancellationToken = default) =>
        this.DriveAsync(null, maxSteps, cancellationToken);

    /// <summary>Drives deadlines in order up to and including the target instant, subject to the step budget.</summary>
    public Task<WorkflowHarnessProgress<TState>> AdvanceAsync(TimeSpan duration, int maxSteps, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.Zero);
        return this.DriveAsync(this.clock.GetUtcNow() + duration, maxSteps, cancellationToken);
    }

    /// <summary>Delivers a signal, including before the first step, and drains immediately runnable work.</summary>
    public async ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal,
        TPayload payload, string deliveryKey, CancellationToken cancellationToken = default)
    {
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
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (!Enum.IsDefined(decision))
        {
            throw new ArgumentOutOfRangeException(nameof(decision));
        }

        if (decision == LocalApprovalDecision.TimedOut)
        {
            throw new NotSupportedException("Local approvals require an explicit approved or rejected edge.");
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
        ObjectDisposedException.ThrowIf(this.disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        await this.StopAsync();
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

        foreach (var job in this.jobs.Values)
        {
            job.CheckReplay();
        }

        this.replaying = false;
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (!this.disposed)
        {
            this.disposed = true;
            await this.StopAsync();
        }
    }

    private async Task<WorkflowHarnessProgress<TState>> DriveAsync(DateTimeOffset? target, int maxSteps, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(this.disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(maxSteps);
        cancellationToken.ThrowIfCancellationRequested();
        await this.FinishInputAsync(cancellationToken);
        var steps = 0;
        if (this.run is null && maxSteps > 0)
        {
            this.EnsureRunner();
            await this.ApplyAsync(() =>
                this.run = this.runner!.RunAsync(this.key, this.scope, this.initial.Deserialize(this.stateInfo)!,
                    this.stateInfo, this.lifetime.Token), cancellationToken);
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
        await Task.WhenAny(this.run!, this.paused.Task).WaitAsync(cancellationToken);
        await this.dispatcher!.WaitForIdleAsync(cancellationToken);
        if (this.run is { IsCompleted: true })
        {
            this.result = await this.run.WaitAsync(cancellationToken);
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
            pool => new LocalPoolLimits { Pending = pool.Capacity, PendingPerTenant = pool.Capacity, Concurrency = 1 });
        this.dispatcher = new(this.service.Dispatcher, worker.Build(), this.service.Digest, limits, this.clock.Time);
        this.runner = new(this.service, this.bindings, this.dispatcher, adapters, this.clock, this.RequestApprovalAsync)
        {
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
            if (this.run is { } active)
            {
                try
                {
                    await active.WaitAsync(CancellationToken.None);
                }
                catch (OperationCanceledException) when (this.lifetime.IsCancellationRequested)
                {
                }
            }

            this.dispatcher = null;
            this.runner = null;
        }

        this.lifetime.Dispose();
    }

    private interface IJob
    {
        void Bind(WorkerBindings worker, LocalWorkflowJobs adapters, WorkflowHarness<TState> owner);

        void CheckReplay();
    }

    private sealed class TestJob<TRequest, TResult>(TypedJob<TRequest, TResult> job,
        Func<TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler, JsonSerializerOptions serializers) : IJob
    {
        private readonly JsonTypeInfo<TRequest> requestInfo = (JsonTypeInfo<TRequest>)serializers.GetTypeInfo(typeof(TRequest));
        private readonly JsonTypeInfo<TResult> resultInfo = (JsonTypeInfo<TResult>)serializers.GetTypeInfo(typeof(TResult));
        private readonly List<(JsonElement Request, JsonElement Result, ExceptionDispatchInfo? Error)> attempts = [];
        private int replayed;
        private bool mismatch;

        internal TypedJob<TRequest, TResult> Job => job;

        internal ImmutableArray<TRequest> Invocations() =>
            [.. this.attempts.Select(attempt => attempt.Request.Deserialize(this.requestInfo)!)];

        public void Bind(WorkerBindings worker, LocalWorkflowJobs adapters, WorkflowHarness<TState> owner)
        {
            this.replayed = 0;
            this.mismatch = false;
            var contract = owner.service.Worker.Jobs.Single(entry => entry.Key == job.Key);
            worker.Bind(job, contract.Handler.Id, (context, request, token) => this.InvokeAsync(owner, context, request, token));
            adapters.Bind(job, this.requestInfo, this.resultInfo);
        }

        public void CheckReplay()
        {
            if (this.mismatch || this.replayed != this.attempts.Count)
            {
                throw new InvalidOperationException($"Restart diverged while replaying '{job.Key.Name}'.");
            }
        }

        private async ValueTask<TResult> InvokeAsync(WorkflowHarness<TState> owner, JobAttemptContext context,
            TRequest request, CancellationToken cancellationToken)
        {
            var input = JsonSerializer.SerializeToElement(request, this.requestInfo);
            if (owner.replaying)
            {
                if (this.replayed >= this.attempts.Count || !JsonElement.DeepEquals(input, this.attempts[this.replayed].Request))
                {
                    this.mismatch = true;
                    throw new InvalidOperationException("The job input differs from the recorded attempt.");
                }

                var attempt = this.attempts[this.replayed++];
                attempt.Error?.Throw();
                return attempt.Result.Deserialize(this.resultInfo)!;
            }

            try
            {
                var result = await handler(request, context, cancellationToken);
                this.attempts.Add((input, JsonSerializer.SerializeToElement(result, this.resultInfo), null));
                return result;
            }
            catch (Exception exception)
            {
                this.attempts.Add((input, default, ExceptionDispatchInfo.Capture(exception)));
                throw;
            }
        }
    }
}
