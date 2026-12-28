// =============================================================================
// <copyright file="InProcessStepExecutor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Text.Json;

using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Executes leased workflow steps directly on the bound <see cref="DurableWorkerHandlers"/> in this process.</summary>
internal sealed partial class InProcessStepExecutor(
    DurableWorkerHandlers handlers,
    TimeProvider? clock = null,
    ILogger<InProcessStepExecutor>? logger = null,
    Hosting.DurableWorkerDrain? drain = null) : IStepExecutor
{
    /// <summary>The longest delay that <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> accepts.</summary>
    private static readonly TimeSpan MaxCancelDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly DurableWorkerHandlers handlers = handlers ?? throw new ArgumentNullException(nameof(handlers));
    private readonly TimeProvider clock = clock ?? TimeProvider.System;
    private readonly ILogger<InProcessStepExecutor> logger = logger ?? NullLogger<InProcessStepExecutor>.Instance;

    // A synchronous handler can block before returning a ValueTask. Keep the lease owner
    // independent and never give the detached invocation a route to publish its result.
    // Stop waiting even if user code ignores cancellation.
    // The observer awaits the handler that this method scheduled on the thread pool.
    // Retirement already requires reconciliation, including failed cancellation callbacks.
    /// <inheritdoc/>
    public async ValueTask<StepExecutionOutcome> ExecuteAsync(
        StepExecutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (this.DeadlineElapsed(request))
        {
            return DeadlineElapsedOutcome();
        }

        if (drain is null)
        {
            return await this.InvokeAsync(request, cancellationToken);
        }

        using var cutoff = DeadlineScope.Link(drain.Cutoff, cancellationToken);
        var cutoffToken = cutoff.Token;
        using var attempt = ResourceAcquisition.Own(new CancellationTokenSource());
        var running = this.LaunchDrainingAttemptAsync(drain, request, attempt.Value.Token, cancellationToken);
        var completed = await this.WaitForAttemptAsync(running, request, cutoffToken);
        if (completed is not null)
        {
            return completed;
        }

        _ = ObserveRetiredAsync(attempt.Transfer(), new ValueTask<StepExecutionOutcome>(running));
        return new StepExecutionOutcome
        {
            Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "InProcessAttemptRetired"),
        };
    }

    private async Task<StepExecutionOutcome> LaunchDrainingAttemptAsync(
        Hosting.DurableWorkerDrain activeDrain,
        StepExecutionRequest request,
        CancellationToken attempt,
        CancellationToken cancellationToken)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        using var activity = activeDrain.TryBeginActivity();
        if (activity is null || attempt.IsCancellationRequested || cancellationToken.IsCancellationRequested)
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Draining"),
                YieldRecheckAt = this.clock.GetUtcNow(),
                YieldReason = "Draining",
            };
        }

        return await this.InvokeAsync(request, attempt);
    }

    private async ValueTask<StepExecutionOutcome?> WaitForAttemptAsync(
        Task<StepExecutionOutcome> running,
        StepExecutionRequest request,
        CancellationToken cutoffToken)
    {
        try
        {
            return await this.WaitLoopAsync(running, request, cutoffToken);
        }
        catch (OperationCanceledException) when (cutoffToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private async ValueTask<StepExecutionOutcome?> WaitLoopAsync(
        Task<StepExecutionOutcome> running,
        StepExecutionRequest request,
        CancellationToken cutoffToken)
    {
        while (true)
        {
            var budget = request.ExecutionDeadline - this.clock.GetUtcNow();
            if (budget <= TimeSpan.Zero || cutoffToken.IsCancellationRequested)
            {
                return null;
            }

            var chunk = budget < MaxCancelDelay ? budget : MaxCancelDelay;
            var (finished, outcome) = await this.TryWaitChunkAsync(running, chunk, cutoffToken);
            if (!finished)
            {
                continue;
            }

            if (this.DeadlineElapsed(request) || cutoffToken.IsCancellationRequested)
            {
                return null;
            }

            return outcome;
        }
    }

    private async ValueTask<(bool Finished, StepExecutionOutcome? Outcome)> TryWaitChunkAsync(
        Task<StepExecutionOutcome> running,
        TimeSpan chunk,
        CancellationToken cutoffToken)
    {
        try
        {
            var outcome = await running.WaitAsync(chunk, this.clock, cutoffToken);
            return (true, outcome);
        }
        catch (TimeoutException) when (!running.IsFaulted)
        {
            return (false, null);
        }
    }

    private static async Task ObserveRetiredAsync(CancellationTokenSource attempt, ValueTask<StepExecutionOutcome> running)
    {
        using var ownedAttempt = attempt;
        try
        {
            await Task.WhenAll(ownedAttempt.CancelAsync(), running.AsTask());
        }
        catch (Exception)
        {
        }
    }

    private async ValueTask<StepExecutionOutcome> InvokeAsync(StepExecutionRequest request, CancellationToken cancellationToken)
    {
        JsonElement input = JsonSerializer.Deserialize(
            request.InputUtf8.Span,
            DurableDefaultJsonContext.Default.JsonElement);
        var workerRequest = new IsolatedWorkerRequest(
            request.AttemptId,
            request.Address,
            request.EffectId,
            request.ActivationId,
            request.Executable,
            request.InputSchema,
            request.ResultSchema,
            input,
            request.ExecutionDeadline,
            SpendLimit: 1)
        {
            WorkId = request.WorkId,
            OperationKey = request.OperationKey,
            SubmittedWork = request.SubmittedWork,
        };

        var remaining = request.ExecutionDeadline - this.clock.GetUtcNow();
        if (remaining <= TimeSpan.Zero)
        {
            return DeadlineElapsedOutcome();
        }

        using var deadline = DeadlineScope.Start(cancellationToken, remaining, this.clock);
        try
        {
            var attemptToken = deadline.Token;
            JsonElement output = !DurableTracing.Source.HasListeners()
                ? await this.handlers.InvokeAsync(workerRequest, attemptToken)
                : await this.InvokeTracedAsync(workerRequest, attemptToken);

            cancellationToken.ThrowIfCancellationRequested();
            if (deadline.IsDeadlineExpired || this.DeadlineElapsed(request))
            {
                return DeadlineElapsedOutcome();
            }

            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                Result = new DurableTypedResult(request.ResultSchema, output),
            };
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Execution.JobDeferredException deferred) when (!deadline.IsDeadlineExpired && !cancellationToken.IsCancellationRequested && !this.DeadlineElapsed(request))
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Deferred"),
                YieldRecheckAt = deferred.RetryAt,
                YieldReason = deferred.Reason,
            };
        }
        catch (OperationCanceledException error) when (deadline.Translate(error) is TimeoutException)
        {
            return DeadlineElapsedOutcome();
        }
        catch (Execution.NonRetryableJobException final)
        {
            LogDirectHandlerFailed(
                this.logger,
                request.Executable.Job.Name,
                request.WorkId,
                request.EffectId,
                final.GetType().Name,
                final: true,
                final);
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(
                    AllocationOutcomeKind.Failed,
                    Reason: SupervisorStore.BoundFinalReason(final.Message)),
                IsFinalFailure = true,
            };
        }
        catch (Exception error)
        {
            LogDirectHandlerFailed(
                this.logger,
                request.Executable.Job.Name,
                request.WorkId,
                request.EffectId,
                error.GetType().Name,
                final: false,
                error);
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: error.GetType().Name),
            };
        }
    }

    private ValueTask<JsonElement> InvokeTracedAsync(IsolatedWorkerRequest workerRequest, CancellationToken attemptToken) =>
        DurableTracing.TraceInProcessAsync(
            Activity.Current?.Context ?? default,
            workerRequest,
            (this.handlers, workerRequest, attemptToken),
            static args => args.handlers.InvokeAsync(args.workerRequest, args.attemptToken));

    private static StepExecutionOutcome DeadlineElapsedOutcome() => new()
    {
        Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "ExecutionDeadlineElapsed"),
    };

    private bool DeadlineElapsed(StepExecutionRequest request) => this.clock.GetUtcNow() >= request.ExecutionDeadline;

    [LoggerMessage(
        EventId = 1211,
        Level = LogLevel.Error,
        Message = "Direct in-process handler for job {Job} failed on work {WorkId} (effect {EffectId}) with {ErrorType} (final: {Final}).")]
    private static partial void LogDirectHandlerFailed(
        ILogger logger,
        string job,
        Guid workId,
        Guid effectId,
        string errorType,
        bool final,
        Exception error);
}
