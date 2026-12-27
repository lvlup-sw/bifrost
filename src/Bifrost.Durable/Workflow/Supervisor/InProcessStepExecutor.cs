// =============================================================================
// <copyright file="InProcessStepExecutor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Text.Json;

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

        using var cutoff = CancellationTokenSource.CreateLinkedTokenSource(drain.Cutoff, cancellationToken);
        var attempt = new CancellationTokenSource();
        var running = Task.Run(async () =>
        {
            using var activity = drain.TryBeginActivity();
            if (activity is null || attempt.IsCancellationRequested || cancellationToken.IsCancellationRequested)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Draining"),
                    YieldRecheckAt = this.clock.GetUtcNow(),
                    YieldReason = "Draining",
                };
            }

            return await this.InvokeAsync(request, attempt.Token);
        }, CancellationToken.None);
        try
        {
            while (true)
            {
                var budget = request.ExecutionDeadline - this.clock.GetUtcNow();
                if (budget <= TimeSpan.Zero || cutoff.IsCancellationRequested) break;
                try
                {
                    var outcome = await running.WaitAsync(
                        budget < MaxCancelDelay ? budget : MaxCancelDelay, this.clock, cutoff.Token);
                    if (this.DeadlineElapsed(request) || cutoff.IsCancellationRequested) break;
                    attempt.Dispose();
                    return outcome;
                }
                catch (TimeoutException) when (!running.IsFaulted)
                {
                    continue;
                }
            }
        }
        catch (OperationCanceledException) when (cutoff.IsCancellationRequested)
        {
        }
        catch
        {
            attempt.Dispose();
            throw;
        }

        _ = ObserveRetiredAsync();
        return new StepExecutionOutcome
        {
            Outcome = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "InProcessAttemptRetired"),
        };

        async Task ObserveRetiredAsync()
        {
            using (attempt)
            {
                try
                {
#pragma warning disable VSTHRD003
                    await Task.WhenAll(attempt.CancelAsync(), running);
#pragma warning restore VSTHRD003
                }
                catch (Exception)
                {
                }
            }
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

        var cancelDelay = remaining < MaxCancelDelay ? remaining : MaxCancelDelay;
        using var deadlineCts = cancellationToken.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : new CancellationTokenSource();
        var attemptToken = deadlineCts.Token;

        try
        {
            JsonElement output = default;
            if (!DurableTracing.Source.HasListeners())
            {
                ValueTask<JsonElement> vt = this.handlers.InvokeAsync(workerRequest, attemptToken);
                if (!vt.IsCompleted)
                {
                    deadlineCts.CancelAfter(cancelDelay);
                }

                output = await vt;
            }
            else
            {
                var parentContext = Activity.Current?.Context ?? default;
                await DurableTracing.TraceInProcessAsync(
                    parentContext,
                    workerRequest,
                    async () =>
                    {
                        ValueTask<JsonElement> vt = this.handlers.InvokeAsync(workerRequest, attemptToken);
                        if (!vt.IsCompleted)
                        {
                            deadlineCts.CancelAfter(cancelDelay);
                        }

                        output = await vt;
                    });
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (deadlineCts.IsCancellationRequested || this.DeadlineElapsed(request))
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
        catch (Execution.JobDeferredException deferred) when (!deadlineCts.IsCancellationRequested && !this.DeadlineElapsed(request))
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "Deferred"),
                YieldRecheckAt = deferred.RetryAt,
                YieldReason = deferred.Reason,
            };
        }
        catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested)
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
