using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Bifrost.Transport;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Runs supervised launches on the handlers bound in this process, for a trusted single-image host.</summary>
/// <remarks>
/// <para>
/// The launcher gives up the isolation of a separate worker: step code shares the supervisor's process, credentials and
/// launch authority. Use it only when every bound handler is trusted to run beside the supervisor.
/// </para>
/// <para>
/// Each launch runs under its own cancellation, which ends at the request's execution deadline, when the supervisor stops
/// the launch, or when the host disposes the launcher. Provider permits and spend stay with the supervisor, which reserves
/// them for every launch exactly as it does for an isolated runner, including any dependency quota of the job's route.
/// </para>
/// <para>
/// Running launches live in memory. When the host has durable workflow storage, the launcher also records each completed
/// output there before reporting it, until a day after the launch's execution deadline. A failed write is retried, without
/// running the handler again, until it succeeds or the execution deadline passes. After a process restart a completed
/// launch therefore still reads as succeeded, and the supervisor collects its output without running the handler again.
/// A launch that was still running when the process stopped reads as missing, and the supervisor starts it again under the
/// same effect identity, so handlers must be idempotent on <see cref="Execution.JobAttemptContext.EffectId"/>.
/// </para>
/// <para>
/// A handler that throws is logged once with its exception, and the launch's execution span records the exception with an
/// error status, before the launch reads as failed. A handler that throws <see cref="Execution.NonRetryableJobException"/>
/// reads as a final failure, so the supervisor schedules no retry for it.
/// </para>
/// <para>
/// A handler that throws <see cref="Execution.JobDeferredException"/> is not a failure: the launch reads as
/// <see cref="IsolatedWorkerState.Deferred"/> with the exception's time and reason, and the supervisor closes it with nothing
/// held and no attempt spent. A deferred launch lost to a process restart before the supervisor reads it reads as missing,
/// and the supervisor starts it again under the same effect identity.
/// </para>
/// </remarks>
public sealed partial class InProcessWorkerLauncher : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IDisposable
{
    internal WorkerLogPolicy? LogPolicy { get; init; }

    private const string ObjectVersion = "in-process";
    private static readonly TimeSpan RetainedStop = TimeSpan.FromDays(1);
    private static readonly TimeSpan RetainedOutput = TimeSpan.FromDays(1);
    private static readonly TimeSpan SweepInterval = TimeSpan.FromHours(1);
    private static readonly TimeSpan InitialPersistRetry = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan MaxPersistRetry = TimeSpan.FromSeconds(5);
    private readonly DurableWorkerHandlers handlers;
    private readonly IServiceScopeFactory scopes;
    private readonly TimeProvider clock;
    private readonly VisitAndResultStore? outputs;
    private readonly ILogger<InProcessWorkerLauncher> logger;
    private readonly Lock admission = new();
    private readonly ConcurrentDictionary<Guid, Launch> launches = new();
    private readonly ConcurrentDictionary<Guid, DateTimeOffset> stopped = new();
    private readonly CancellationTokenSource disposal = new();
    private long nextSweep;

    /// <summary>Runs launches on the bound handlers and keeps their completed outputs in durable workflow storage across restarts.</summary>
    /// <param name="handlers">The handlers bound in this process.</param>
    /// <param name="scopes">Creates the scopes used to verify launch authority.</param>
    /// <param name="outputs">The durable workflow document store, or null to keep outputs in memory only.</param>
    /// <param name="clock">The clock for execution deadlines, or the system clock.</param>
    /// <param name="logger">Logs handler failures, or null to discard them.</param>
    public InProcessWorkerLauncher(DurableWorkerHandlers handlers, IServiceScopeFactory scopes, VisitAndResultStore? outputs = null,
        TimeProvider? clock = null, ILogger<InProcessWorkerLauncher>? logger = null)
    {
        this.handlers = handlers ?? throw new ArgumentNullException(nameof(handlers));
        this.scopes = scopes ?? throw new ArgumentNullException(nameof(scopes));
        this.outputs = outputs;
        this.clock = clock ?? TimeProvider.System;
        this.logger = logger ?? NullLogger<InProcessWorkerLauncher>.Instance;
    }

    /// <inheritdoc/>
    public bool EnforcesLaunchAuthority => true;

    /// <inheritdoc/>
    public bool EnforcesRecoveryEpoch => this.ManagedGate is not null;

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> LookupAsync(IsolatedWorkerLaunch launch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        return await this.ObserveAuthorizedAsync(launch.Request, launch.Request.RecoveryEpoch, launch.ReservedHere,
            static (owner, request, fresh, token) => owner.LookupCoreAsync(request.LaunchId, fresh, token), cancellationToken);
    }

    // A launch reserved by the current advance has no stored output yet, so its lookup is answered from memory.
    private async ValueTask<IsolatedWorkerObservation> LookupCoreAsync(Guid launchId, bool reservedHere, CancellationToken cancellationToken)
    {
        if (this.stopped.ContainsKey(launchId))
        {
            return Stopped();
        }

        if (this.launches.TryGetValue(launchId, out var launch))
        {
            return Observe(launch);
        }

        return !reservedHere && await this.RestoreAsync(launchId, cancellationToken) is { } restored
            ? Observe(restored) : new IsolatedWorkerObservation(IsolatedWorkerState.Missing);
    }

    /// <inheritdoc/>
    public async ValueTask<IsolatedWorkerObservation> StartAsync(
        IsolatedWorkerLaunch launch, SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(authority);
        return await this.ObserveAuthorizedAsync(launch.Request, launch.Request.RecoveryEpoch, (launch.ReservedHere, authority),
            static (owner, request, start, token) => owner.StartCoreAsync(request, start.ReservedHere, start.authority, token), cancellationToken);
    }

    private async ValueTask<IsolatedWorkerObservation> StartCoreAsync(IsolatedWorkerRequest request, bool reservedHere,
        SupervisedClaim authority, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(this.disposal.IsCancellationRequested, this);
        this.Prune();
        if (this.ManagedGate is not null && !await this.VerifyAuthorityAsync(authority, request.LaunchId, cancellationToken))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        if (this.stopped.ContainsKey(request.LaunchId))
        {
            return Stopped();
        }

        if (this.launches.TryGetValue(request.LaunchId, out var existing))
        {
            return Observe(existing);
        }

        if (!reservedHere && await this.RestoreAsync(request.LaunchId, cancellationToken) is { } restored)
        {
            return Observe(restored);
        }

        if (request.ExecutionDeadline <= this.clock.GetUtcNow() ||
            (this.ManagedGate is null && !await this.VerifyAuthorityAsync(authority, request.LaunchId, cancellationToken)))
        {
            return new(IsolatedWorkerState.Unknown);
        }

        return this.AdmitVerified(request, authority);
    }

    // Verification can outlive the deadline or a stop. Publish the candidate and check the stop
    // together so a stop either bars this start or sees its completion and waits for it.
    internal IsolatedWorkerObservation AdmitVerified(IsolatedWorkerRequest request, SupervisedClaim authority)
    {
        using var candidate = ResourceAcquisition.Own(new Launch(request, this.disposal.Token, this.clock));
        var running = candidate.Value;
        if (!running.TryArmDeadline())
        {
            return new(IsolatedWorkerState.Unknown);
        }

        bool admitted;
        lock (this.admission)
        {
            if (this.stopped.ContainsKey(request.LaunchId))
            {
                return Stopped();
            }

            admitted = this.launches.TryAdd(request.LaunchId, running);
        }

        if (!admitted)
        {
            return this.launches.TryGetValue(request.LaunchId, out var competing)
                ? Observe(competing)
                : new(IsolatedWorkerState.Unknown);
        }

        candidate.TransferTo(this.launches);
        running.Run(this, authority, Activity.Current?.Context ?? default);
        return Observe(running);
    }

    /// <inheritdoc/>
    public ValueTask<IsolatedWorkerObservation> StopAsync(IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(launch);
        ArgumentNullException.ThrowIfNull(stop);
        return this.ObserveAuthorizedAsync(launch.Request, stop.Epoch, stop,
            static (owner, request, stop, token) => owner.StopAuthorizedAsync(request, stop, token), cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(artifact);
        if (this.ManagedGate is not null)
        {
            return await this.VerifyManagedAsync(request, artifact, result, cancellationToken);
        }

        return await this.VerifyCoreAsync(request, artifact, result, cancellationToken);
    }

    private async ValueTask<bool> VerifyCoreAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, JsonElement result,
        CancellationToken cancellationToken)
    {
        var completed = this.launches.TryGetValue(request.LaunchId, out var launch)
            ? launch.Completed
            : await this.RestoreAsync(request.LaunchId, cancellationToken);
        return completed is { } output && output.EffectId == request.EffectId &&
            (this.ManagedGate is null || (output.ActivationId == request.ActivationId && output.ExecutableDigest == request.Executable.ArtifactDigest)) &&
            artifact == CreateArtifact(request.LaunchId, output.Value) && JsonElement.DeepEquals(output.Value, result);
    }

    /// <summary>Cancels every running launch when the host shuts down.</summary>
    public void Dispose() => this.disposal.Cancel();

    /// <summary>Cancels every running launch and waits for each one to end.</summary>
    /// <remarks>
    /// The launcher takes no new launch after this call. The result is false when a handler is still running when the wait
    /// ends, because it ignored its cancellation or the caller cancelled the wait.
    /// </remarks>
    internal async Task<bool> ShutdownAsync(CancellationToken cancellationToken)
    {
        await this.disposal.CancelAsync();
        foreach (var launch in this.launches.Values)
        {
            var execution = launch.Execution;
            try
            {
                await execution.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception) when (execution.IsCompleted)
            {
            }
        }

        return true;
    }

    private async ValueTask<IsolatedWorkerObservation> StopCoreAsync(IsolatedWorkerRequest request, CancellationToken cancellationToken)
    {
        var retainUntil = this.clock.GetUtcNow() + RetainedStop;
        Launch? launch;
        lock (this.admission)
        {
            this.launches.TryGetValue(request.LaunchId, out launch);
            var deadline = launch?.Request.ExecutionDeadline ?? request.ExecutionDeadline;
            this.stopped.TryAdd(request.LaunchId, launch is null && retainUntil > deadline ? retainUntil : deadline);
        }

        if (launch is null)
        {
            return Stopped();
        }

        await launch.CancelAsync();
        var execution = launch.Execution;
        try
        {
            await execution.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new(IsolatedWorkerState.Unknown);
        }
        catch (Exception) when (execution.IsCompleted)
        {
        }

        return Stopped();
    }

    private async Task<bool> VerifyAuthorityAsync(SupervisedClaim authority, Guid launchId, CancellationToken cancellationToken)
    {
        await using var scope = this.scopes.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>()
            .VerifyLaunchAuthorityAsync(authority, launchId, cancellationToken);
    }

    private async Task RecordAsync(IsolatedWorkerRequest request, JsonElement output, CancellationToken token)
    {
        if (this.outputs is null)
        {
            return;
        }

        await this.ConfirmEpochAsync(request.RecoveryEpoch, token);
        var writeToken = this.ManagedGate is null ? CancellationToken.None : token;
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.outputs.DataSource, writeToken);
        await using var transaction = this.ManagedGate is null ? null : await scope.Connection.BeginTransactionAsync(token);
        await using var permit = transaction is null ? null : await this.StageOutputAsync(transaction, request, token);
        await SqlSupervisorAndBatchStore.StoreLaunchOutputAsync(
            scope.Connection,
            SqlSupervisorAndBatchStore.SchemaOf(this.outputs),
            new InProcessLaunchOutputDocument(request.LaunchId, request.EffectId, request.ActivationId,
                request.Executable.ArtifactDigest, output.GetRawText(), request.ExecutionDeadline + RetainedOutput),
            writeToken);
        if (transaction is null || permit is null)
        {
            return;
        }

        await FencedCommit.CommitOnceAsync(transaction, CancellationToken.None);
        await permit.RecordCommittedAsync(CancellationToken.None);
    }

    private async Task<CompletedOutput?> RestoreAsync(Guid launchId, CancellationToken cancellationToken)
    {
        if (this.outputs is null)
        {
            return null;
        }

        var document = await SqlSupervisorAndBatchStore.LoadLaunchOutputAsync(this.outputs, launchId, cancellationToken);
        if (document is null || document.ExpiresAt < this.clock.GetUtcNow())
        {
            return null;
        }

        return new(document.Id, document.EffectId, document.ActivationId, document.ExecutableDigest, DetachedJson.ParseElement(document.ResultJson));
    }

    private async Task SweepAsync(DateTimeOffset now)
    {
        if (this.outputs is null || now.UtcTicks < Interlocked.Read(ref this.nextSweep))
        {
            return;
        }

        Interlocked.Exchange(ref this.nextSweep, (now + SweepInterval).UtcTicks);
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.outputs.DataSource, this.disposal.Token);
        await SqlSupervisorAndBatchStore.DeleteExpiredLaunchOutputsAsync(
            scope.Connection,
            SqlSupervisorAndBatchStore.SchemaOf(this.outputs),
            now,
            this.disposal.Token);
    }

    private void Prune()
    {
        var now = this.clock.GetUtcNow();
        _ = this.SweepAsync(now).ContinueWith(static sweep => _ = sweep.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        foreach (var (id, launch) in this.launches)
        {
            if (launch.Request.ExecutionDeadline < now && launch.Execution.IsCompleted)
            {
                this.launches.TryRemove(new KeyValuePair<Guid, Launch>(id, launch));
            }
        }

        foreach (var (id, until) in this.stopped)
        {
            if (until < now)
            {
                this.stopped.TryRemove(new KeyValuePair<Guid, DateTimeOffset>(id, until));
            }
        }
    }

    private static IsolatedWorkerObservation Stopped() => new(IsolatedWorkerState.Stopped, ActualSpend: 0);

    private void ReportFault(IsolatedWorkerRequest request, Exception error)
    {
        if (this.LogPolicy is { } policy)
        {
            policy.Report(this.logger, request, true);
            return;
        }

        LogHandlerFailed(this.logger, request.Executable.Job.Name, request.LaunchId, request.EffectId, error.GetType().Name,
            error is Bifrost.Execution.NonRetryableJobException, error);
    }

    [LoggerMessage(EventId = 1210, Level = LogLevel.Error,
        Message = "In-process handler for job {Job} failed in launch {LaunchId} (effect {EffectId}) with {ErrorType} (final: {Final}).")]
    private static partial void LogHandlerFailed(
        ILogger logger, string job, Guid launchId, Guid effectId, string errorType, bool final, Exception error);

    private static IsolatedWorkerObservation Observe(Launch launch)
    {
        if (launch.Completed is { } completed)
        {
            return Observe(completed);
        }

        if (launch.Deferral is { } deferral)
        {
            return IsolatedWorkerObservation.Deferred(deferral.RetryAt, deferral.Reason);
        }

        if (launch.Execution is not { IsCompleted: true } execution)
        {
            return new(IsolatedWorkerState.Running);
        }

        var error = execution.Exception?.InnerException;
        var observation = error is Bifrost.Execution.NonRetryableJobException final
            ? IsolatedWorkerObservation.FinalFailure(final.Message, actualSpend: 0)
            : new IsolatedWorkerObservation(IsolatedWorkerState.Failed, ActualSpend: 0);
        return error is null ? observation : observation with { Failure = WorkerFailure.Capture(launch.Request.LaunchId, error) };
    }

    private static IsolatedWorkerObservation Observe(CompletedOutput completed) =>
        new(IsolatedWorkerState.Succeeded, 0, CreateArtifact(completed.LaunchId, completed.Value), completed.Value,
            completed.ActivationId, completed.ExecutableDigest);

    private static WorkerResultArtifact CreateArtifact(Guid launchId, JsonElement result)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(result, DurableDefaultJsonContext.Default.JsonElement);
        return new(new ArtifactRefV1(1, $"in-process/{launchId:N}", Convert.ToHexStringLower(SHA256.HashData(bytes)),
            "application/json", bytes.Length), ObjectVersion);
    }

    /// <summary>
    /// Retries recording a completed output until it is stored or the launch's lifetime ends, so a transient storage failure
    /// never discards a result the handler already produced and never runs the handler again.
    /// </summary>
    internal static Task PersistAsync(Func<Task> record, TimeProvider clock, CancellationToken lifetime) =>
        PersistAsync(record, static invoke => invoke(), clock, lifetime);

    private static async Task PersistAsync<TState>(
        TState state, Func<TState, Task> record, TimeProvider clock, CancellationToken lifetime)
    {
        var retry = BackoffRetry.Start(clock, InitialPersistRetry, MaxPersistRetry);
        while (true)
        {
            lifetime.ThrowIfCancellationRequested();
            try
            {
                await record(state);
                return;
            }
            catch (Exception exception) when (exception is not (OperationCanceledException or RecoveryGateException) && retry.ShouldRetry(exception))
            {
                lifetime.ThrowIfCancellationRequested();
                await retry.DelayNextAsync(lifetime);
            }
        }
    }

    private sealed record CompletedOutput(Guid LaunchId, Guid EffectId, string ActivationId, string ExecutableDigest, JsonElement Value);

    private sealed class Launch(IsolatedWorkerRequest request, CancellationToken disposalToken, TimeProvider clock) : IDisposable
    {
        private readonly DeadlineScope.Cutoff lifetime = new(disposalToken);
        private readonly TaskCompletionSource completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private ITimer? deadlineTimer;
        private CompletedOutput? completed;
        private Execution.JobDeferredException? deferral;

        public IsolatedWorkerRequest Request { get; } = request;

        public Task Execution => this.completion.Task;

        public CompletedOutput? Completed => Volatile.Read(ref this.completed);

        public Execution.JobDeferredException? Deferral => Volatile.Read(ref this.deferral);

        public bool TryArmDeadline()
        {
            var remaining = this.Request.ExecutionDeadline - clock.GetUtcNow();
            if (remaining <= TimeSpan.Zero || this.lifetime.Token.IsCancellationRequested)
            {
                return false;
            }

            if (ReferenceEquals(clock, TimeProvider.System) && remaining <= DeadlineScope.MaxTimerDuration)
            {
                this.lifetime.Arm(remaining);
                return true;
            }

            this.deadlineTimer = clock.CreateTimer(static state => ((Launch)state!).OnDeadlineTick(), this,
                Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return this.deadlineTimer.Change(NextDelay(remaining), Timeout.InfiniteTimeSpan);
        }

        public void Dispose()
        {
            Interlocked.Exchange(ref this.deadlineTimer, null)?.Dispose();
            this.lifetime.Dispose();
        }

        private static TimeSpan NextDelay(TimeSpan remaining) =>
            remaining > DeadlineScope.MaxTimerDuration ? DeadlineScope.MaxTimerDuration : remaining;

        private void OnDeadlineTick()
        {
            try
            {
                var remaining = this.Request.ExecutionDeadline - clock.GetUtcNow();
                if (remaining > TimeSpan.Zero)
                {
                    this.deadlineTimer?.Change(NextDelay(remaining), Timeout.InfiniteTimeSpan);
                    return;
                }

                this.lifetime.CancelNow();
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref this.deadlineTimer) is null)
            {
            }
        }

        public async Task CancelAsync()
        {
            if (this.Execution.IsCompleted)
            {
                return;
            }

            try
            {
                await this.lifetime.CancelAsync();
            }
            catch (ObjectDisposedException) when (this.Execution.IsCompleted)
            {
            }
        }

        public void Run(InProcessWorkerLauncher owner, SupervisedClaim claim, ActivityContext parent) =>
            _ = this.RunAsync(owner, claim, parent);

        private async Task RunAsync(InProcessWorkerLauncher owner, SupervisedClaim claim, ActivityContext parent)
        {
            using var lifetime = this;
            var token = this.lifetime.Token;
            try
            {
                owner.LogPolicy?.Report(owner.logger, this.Request, false);
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                if (clock.GetUtcNow() >= this.Request.ExecutionDeadline)
                {
                    this.lifetime.CancelNow();
                }

                token.ThrowIfCancellationRequested();
                await DurableTracing.TraceInProcessAsync(parent, this.Request, (launch: this, owner, claim, token),
                    static args => args.launch.ExecuteAsync(args.owner, args.claim, args.token));
                this.completion.TrySetResult();
            }
            catch (OperationCanceledException error) when (token.IsCancellationRequested || error.CancellationToken.IsCancellationRequested)
            {
                this.completion.TrySetCanceled(error.CancellationToken);
            }
            catch (Exception error)
            {
                this.completion.TrySetException(error);
                _ = this.Execution.Exception;
            }
        }

        private async ValueTask<bool> ExecuteAsync(InProcessWorkerLauncher owner, SupervisedClaim claim, CancellationToken token)
        {
            await owner.ConfirmEpochAsync(this.Request.RecoveryEpoch, token);
            if (owner.ManagedGate is not null && !await owner.VerifyAuthorityAsync(claim, this.Request.LaunchId, token))
            {
                throw new RecoveryGateException("The local worker lost its launch authority before dispatch.");
            }

            token.ThrowIfCancellationRequested();
            JsonElement output;
            try
            {
                output = (await owner.handlers.InvokeAsync(this.Request, owner.scopes, claim, token)).Clone();
            }
            catch (Execution.JobDeferredException deferred) when (!token.IsCancellationRequested)
            {
                Volatile.Write(ref this.deferral, deferred);
                return false;
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                owner.ReportFault(this.Request, error);
                throw;
            }

            await PersistAsync((owner, this.Request, output, token), static args => args.owner.RecordAsync(args.Request, args.output, args.token),
                clock, token);
            await owner.ConfirmEpochAsync(this.Request.RecoveryEpoch, token);
            Volatile.Write(ref this.completed, new(this.Request.LaunchId, this.Request.EffectId, this.Request.ActivationId,
                this.Request.Executable.ArtifactDigest, output));
            return true;
        }
    }
}

/// <summary>Registers the in-process worker launcher on a trusted single-image supervisor host.</summary>
public static class InProcessWorkerRegistration
{
    /// <summary>Runs every supervised launch on the handlers bound with <c>AddBifrostDurableWorker</c> in this process.</summary>
    /// <remarks>
    /// Call it before <c>UseBifrostWorkflowSupervisor</c>, which then accepts the worker role on the same host. Register an
    /// <see cref="IWorkerEffectReconciler"/> and an <see cref="IDurableResultReader"/> as for any supervised host.
    /// The launcher verifies the launches it runs. A job routed with <c>AddBifrostIsolatedWorkerLauncher</c> is verified by its
    /// own launcher when that launcher implements <see cref="IWorkerArtifactVerifier"/>, and otherwise by a host verifier that
    /// you can register before or after this call.
    /// </remarks>
    public static IServiceCollection AddBifrostInProcessWorker(this IServiceCollection services) =>
        RegisterInProcessWorker(services, directSteps: true);

    internal static IServiceCollection RegisterInProcessWorker(IServiceCollection services, bool directSteps)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(service => service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            return services;
        }

        if (services.Any(service => service.ServiceType == typeof(IIsolatedWorkerLauncher)))
        {
            throw new InvalidOperationException("The in-process worker replaces the host's default launcher. Register only one.");
        }

        services.AddSingleton(provider => new InProcessWorkerLauncher(provider.GetRequiredService<DurableWorkerHandlers>(),
            provider.GetRequiredService<IServiceScopeFactory>(), provider.GetService<VisitAndResultStore>(), provider.GetService<TimeProvider>(),
            provider.GetService<ILogger<InProcessWorkerLauncher>>())
        {
            LogPolicy = provider.GetService<WorkerLogPolicy>(),
            ManagedGate = provider.GetService<RecoveryRuntimeSession>()?.Gate as ManagedRecoveryRuntimeGate,
        });
        services.AddSingleton<IIsolatedWorkerLauncher>(provider => provider.GetRequiredService<InProcessWorkerLauncher>());
        services.TryAddSingleton<IWorkerArtifactVerifier>(provider => provider.GetRequiredService<InProcessWorkerLauncher>());
        if (directSteps)
        {
            services.TryAddSingleton(provider => new InProcessStepExecutor(
                provider.GetRequiredService<DurableWorkerHandlers>(),
                provider.GetService<TimeProvider>(),
                provider.GetService<ILogger<InProcessStepExecutor>>(),
                provider.GetService<Hosting.DurableWorkerDrain>()));
            services.TryAddSingleton<IStepExecutor>(provider => provider.GetRequiredService<InProcessStepExecutor>());
        }

        services.AddSingleton<InProcessWorkerHosting>();
        return services;
    }
}

/// <summary>A completed in-process launch output kept until a day after the launch's execution deadline.</summary>
internal sealed record InProcessLaunchOutputDocument(
    Guid Id, Guid EffectId, string ActivationId, string ExecutableDigest, string ResultJson, DateTimeOffset ExpiresAt);

/// <summary>Marks a host whose supervisor runs worker handlers in its own process.</summary>
internal sealed class InProcessWorkerHosting;
