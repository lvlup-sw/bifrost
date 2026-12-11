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
    ILogger<InProcessStepExecutor>? logger = null) : IStepExecutor
{
    private readonly DurableWorkerHandlers handlers = handlers ?? throw new ArgumentNullException(nameof(handlers));
    private readonly TimeProvider clock = clock ?? TimeProvider.System;
    private readonly ILogger<InProcessStepExecutor> logger = logger ?? NullLogger<InProcessStepExecutor>.Instance;

    /// <inheritdoc/>
    public async ValueTask<StepExecutionOutcome> ExecuteAsync(
        StepExecutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var remaining = request.ExecutionDeadline - this.clock.GetUtcNow();
        if (remaining <= TimeSpan.Zero)
        {
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "ExecutionDeadlineElapsed"),
            };
        }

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

        using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadlineCts.CancelAfter(remaining);
        var attemptToken = deadlineCts.Token;
        var parentContext = Activity.Current?.Context ?? default;

        try
        {
            JsonElement output = default;
            await DurableTracing.TraceInProcessAsync(
                parentContext,
                workerRequest,
                async () =>
                {
                    output = (await this.handlers.InvokeAsync(workerRequest, attemptToken)).Clone();
                });
            cancellationToken.ThrowIfCancellationRequested();
            if (deadlineCts.IsCancellationRequested)
            {
                return new StepExecutionOutcome
                {
                    Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "ExecutionDeadlineElapsed"),
                };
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
        catch (Execution.JobDeferredException deferred) when (!deadlineCts.IsCancellationRequested)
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
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "ExecutionDeadlineElapsed"),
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
                error);
            return new StepExecutionOutcome
            {
                Outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: error.GetType().Name),
            };
        }
    }

    [LoggerMessage(
        EventId = 1211,
        Level = LogLevel.Error,
        Message = "Direct in-process handler for job {Job} failed on work {WorkId} (effect {EffectId}) with {ErrorType}.")]
    private static partial void LogDirectHandlerFailed(
        ILogger logger,
        string job,
        Guid workId,
        Guid effectId,
        string errorType,
        Exception error);
}
