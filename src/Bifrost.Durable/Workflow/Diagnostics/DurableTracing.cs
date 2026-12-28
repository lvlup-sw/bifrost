using System.Diagnostics;

using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>The telemetry names the durable runtime emits, for OpenTelemetry registration.</summary>
public static class BifrostDurableTelemetry
{
    /// <summary>The activity source for durable admission, coordination, effect journaling and isolated supervision spans.</summary>
    public const string ActivitySourceName = "Bifrost.Durable";

    /// <summary>The meter for durable admission, grants, outcomes and scheduling settlements.</summary>
    public const string DispatchMeterName = "Bifrost.Dispatch.PostgreSql";

    /// <summary>The meter for durable worker scaling.</summary>
    public const string ScalingMeterName = "Bifrost.Durable";
}

/// <summary>Durable admission, coordination, effect and supervision spans. Tags carry identifiers only, never tenant, scope or payload text.</summary>
/// <remarks>A listener failure cannot change a committed admission, claim or outcome.</remarks>
internal static class DurableTracing
{
    internal const string TraceParentHeader = "traceparent";
    internal const string TraceStateHeader = "tracestate";

    internal const string Transaction = "bifrost.durable.transaction";
    internal const string WorkflowStart = "bifrost.durable.workflow.start";
    internal const string WorkflowResume = "bifrost.durable.workflow.resume";
    internal const string EffectAuthorize = "bifrost.durable.effect.authorize";
    internal const string EffectObserve = "bifrost.durable.effect.observe";
    internal const string EffectTransactional = "bifrost.durable.effect.transactional";
    internal const string Admit = "bifrost.durable.admit";
    internal const string Claim = "bifrost.durable.claim";
    internal const string Advance = "bifrost.durable.advance";
    internal const string Launch = "bifrost.durable.launch";
    internal const string Recheck = "bifrost.durable.recheck";
    internal const string Stop = "bifrost.durable.stop";
    internal const string Finish = "bifrost.durable.finish";
    internal const string InProcessExecute = "bifrost.durable.in_process.execute";

    internal const string TransactionStepTag = "bifrost.transaction.step";
    internal const string ContinuationTag = "bifrost.continuation.disposition";
    internal const string EffectDispositionTag = "bifrost.effect.disposition";
    internal const string EffectCaseIdTag = "bifrost.effect.case.id";
    internal const string WorkflowTag = "bifrost.workflow";
    internal const string InvocationIdTag = "bifrost.invocation.id";
    internal const string WorkIdTag = "bifrost.work.id";
    internal const string LeaseIdTag = "bifrost.lease.id";
    internal const string LaunchIdTag = "bifrost.launch.id";
    internal const string EffectIdTag = "bifrost.effect.id";
    internal const string LaunchNumberTag = "bifrost.launch.number";
    internal const string JobTag = "bifrost.job";
    internal const string GenerationTag = "bifrost.generation";
    internal const string AdmissionTag = "bifrost.admission.status";
    internal const string ClaimedTag = "bifrost.claim.acquired";
    internal const string WorkerStateTag = "bifrost.worker.state";
    internal const string DispositionTag = "bifrost.supervisor.disposition";
    internal const string RetiredTag = "bifrost.launch.retired";
    internal const string FinalFailureTag = "bifrost.failure.final";
    internal const string ExternalReferenceRejected = "bifrost.launch.external_reference_rejected";

    internal static readonly ActivitySource Source = ProcessLifetime.Own(new ActivitySource(BifrostDurableTelemetry.ActivitySourceName, "1.0.0")).Value;

    internal static Activity? StartTransaction(ExecutionTransaction step, Guid invocationId, DurableMessageEnvelope? incoming)
    {
        Activity? activity;
        try
        {
            if (TryExtractEnvelopeContext(incoming, out var parentContext))
            {
                activity = Source.StartActivity(Transaction, ActivityKind.Consumer, parentContext);
            }
            else
            {
                activity = Source.StartActivity(Transaction, ActivityKind.Internal);
            }
        }
        catch (Exception)
        {
            return null;
        }

        SafeTag(activity, TransactionStepTag, step.ToString());
        SafeTag(activity, InvocationIdTag, invocationId);
        return activity;
    }

    internal static IReadOnlyDictionary<string, string?>? CaptureOutboxHeaders()
    {
        if (Activity.Current is { IdFormat: ActivityIdFormat.W3C, Id: { Length: > 0 } traceParent } current)
        {
            var headers = new Dictionary<string, string?>(StringComparer.Ordinal)
            {
                [TraceParentHeader] = traceParent,
            };
            if (!string.IsNullOrWhiteSpace(current.TraceStateString))
            {
                headers[TraceStateHeader] = current.TraceStateString;
            }

            return headers;
        }

        return null;
    }

    // Storage exceptions may quote payload bytes. Do not attach exception messages to this span.
    internal static async Task<T> TraceResultAsync<T>(Guid id, int bytes, Func<Task<T>> commit)
    {
        Activity? activity = null;
        try
        {
            activity = Source.StartActivity("bifrost.durable.effect.result", ActivityKind.Internal);
        }
        catch (Exception)
        {
        }

        using (new QuietScope(activity))
        {
            SafeTag(activity, "bifrost.command.id", id);
            SafeTag(activity, "bifrost.result.bytes", bytes);
            try
            {
                return await commit();
            }
            catch (Exception)
            {
                activity?.SetStatus(ActivityStatusCode.Error);
                throw;
            }
        }
    }

    internal static async Task<T> TraceWorkflowStartAsync<T>(string workflowName, int workflowVersion, long generation, Guid runOrDeliveryId, Func<Task<T>> work)
    {
        Activity? activity = null;
        try
        {
            activity = Source.StartActivity(WorkflowStart, ActivityKind.Internal);
        }
        catch (Exception)
        {
        }

        using (new QuietScope(activity))
        {
            if (activity is not null)
            {
                SafeTag(activity, WorkflowTag, $"{workflowName}@{workflowVersion}");
                SafeTag(activity, GenerationTag, generation);
                SafeTag(activity, InvocationIdTag, runOrDeliveryId);
            }

            try
            {
                return await work();
            }
            catch (Exception error)
            {
                Fail(activity, error);
                throw;
            }
        }
    }

    internal static async Task<ContinuationDecision> TraceWorkflowResumeAsync(OutcomeNotification notice, DurableMessageEnvelope? incoming, Func<Task<ContinuationDecision>> work)
    {
        Activity? activity = null;
        try
        {
            if (TryExtractEnvelopeContext(incoming, out var parentContext))
            {
                activity = Source.StartActivity(WorkflowResume, ActivityKind.Consumer, parentContext);
            }
            else
            {
                activity = Source.StartActivity(WorkflowResume, ActivityKind.Internal);
            }
        }
        catch (Exception)
        {
        }

        using (new QuietScope(activity))
        {
            if (notice.Address is { } address)
            {
                SafeTag(activity, InvocationIdTag, address.InvocationId);
                SafeTag(activity, GenerationTag, address.Generation);
            }

            SafeTag(activity, WorkIdTag, notice.WorkId);
            try
            {
                var decision = await work();
                SafeTag(activity, ContinuationTag, decision.Disposition.ToString());
                return decision;
            }
            catch (Exception error)
            {
                Fail(activity, error);
                throw;
            }
        }
    }

    internal static async Task<WorkflowEffectResult> TraceEffectAsync(string spanName, WorkflowEffectClaim claim, Func<Task<WorkflowEffectResult>> work)
    {
        var activity = Start(spanName, claim.Address);
        using var scope = new QuietScope(activity);
        SafeTag(activity, WorkIdTag, claim.WorkId);
        SafeTag(activity, LeaseIdTag, claim.LeaseId);
        try
        {
            var result = await work();
            SafeTag(activity, EffectDispositionTag, result.Disposition.ToString());
            SafeTag(activity, EffectCaseIdTag, result.Case?.Id);
            return result;
        }
        catch (Exception error)
        {
            Fail(activity, error);
            throw;
        }
    }

    internal static void RecordRejectedExternalReference(Guid launchId, int bytes, int limit)
    {
        try
        {
            Activity.Current?.AddEvent(new ActivityEvent(ExternalReferenceRejected, tags: new ActivityTagsCollection
            {
                [LaunchIdTag] = launchId,
                ["bifrost.launch.external_reference.bytes"] = bytes,
                ["bifrost.launch.external_reference.limit"] = limit,
            }));
        }
        catch (Exception)
        {
        }
    }

    internal static void DisposeQuietly(Activity? activity)
    {
        try
        {
            activity?.Dispose();
        }
        catch (Exception)
        {
        }
    }

    private static bool TryExtractEnvelopeContext(DurableMessageEnvelope? incoming, out ActivityContext parentContext)
    {
        parentContext = default;
        if (incoming?.Headers is not { } headers)
        {
            return false;
        }

        if (!headers.TryGetValue(TraceParentHeader, out string? traceParent) || string.IsNullOrWhiteSpace(traceParent))
        {
            return false;
        }

        headers.TryGetValue(TraceStateHeader, out string? traceState);
        return ActivityContext.TryParse(traceParent, traceState, isRemote: true, out parentContext);
    }

    internal static async Task<AdmissionResult> TraceAdmissionAsync(DispatchAddress address, Func<Task<AdmissionResult>> work)
    {
        using var activity = Start(Admit, address);
        try
        {
            var result = await work();
            if (activity is not null)
            {
                SafeTag(activity, AdmissionTag, result.Status.ToString());
                SafeTag(activity, WorkIdTag, result.Receipt?.WorkId);
            }

            return result;
        }
        catch (Exception error)
        {
            Fail(activity, error);
            throw;
        }
    }

    internal static async Task<SupervisedClaim?> TraceClaimAsync(DispatchAddress address, Guid workId, Func<Task<SupervisedClaim?>> work)
    {
        using var activity = Start(Claim, address);
        SafeTag(activity, WorkIdTag, workId);
        try
        {
            var claim = await work();
            SafeTag(activity, ClaimedTag, claim is not null);
            SafeTag(activity, LeaseIdTag, claim?.LeaseId);
            return claim;
        }
        catch (Exception error)
        {
            Fail(activity, error);
            throw;
        }
    }

    internal static async Task<SupervisorResult> TraceSupervisionAsync(
        string name, SupervisedClaim claim, WorkflowSupervisorLaunch? launch, Func<Task<SupervisorResult>> work)
    {
        using var activity = Start(name, claim.Address);
        if (activity is not null)
        {
            SafeTag(activity, WorkIdTag, claim.WorkId);
            SafeTag(activity, LeaseIdTag, claim.LeaseId);
            TagLaunch(activity, launch);
        }

        try
        {
            var result = await work();
            SafeTag(activity, DispositionTag, result.Disposition.ToString());
            SafeTag(activity, LaunchIdTag, result.LaunchId);
            return result;
        }
        catch (Exception error)
        {
            Fail(activity, error);
            throw;
        }
    }

    internal static async ValueTask<IsolatedWorkerObservation> TraceRunnerAsync(string name, WorkflowSupervisorLaunch launch,
        Func<ValueTask<IsolatedWorkerObservation>> call, bool retired = false)
    {
        using var activity = Start(name, launch.Request.Address);
        if (activity is not null)
        {
            SafeTag(activity, WorkIdTag, launch.WorkId);
            TagLaunch(activity, launch);
            if (retired)
            {
                SafeTag(activity, RetiredTag, true);
            }
        }

        try
        {
            var seen = await call();
            SafeTag(activity, WorkerStateTag, seen.State.ToString());
            return seen;
        }
        catch (Exception error)
        {
            Fail(activity, error);
            throw;
        }
    }

    /// <summary>Traces one in-process handler execution as a child of the launch that started it, recording a fault on the span.</summary>
    internal static async Task TraceInProcessAsync(ActivityContext parent, IsolatedWorkerRequest request, Func<Task> execute)
    {
        Activity? activity = null;
        try
        {
            activity = Source.StartActivity(InProcessExecute, ActivityKind.Internal, parent);
        }
        catch (Exception)
        {
        }

        SafeTag(activity, InvocationIdTag, request.Address.InvocationId);
        SafeTag(activity, LaunchIdTag, request.LaunchId);
        SafeTag(activity, EffectIdTag, request.EffectId);
        SafeTag(activity, JobTag, request.Executable.Job.Name);
        try
        {
            await execute();
        }
        catch (Exception error)
        {
            if (error is Bifrost.Execution.NonRetryableJobException)
            {
                SafeTag(activity, FinalFailureTag, true);
            }

            Fail(activity, error);
            throw;
        }
        finally
        {
            DisposeQuietly(activity);
        }
    }

    private static Activity? Start(string name, DispatchAddress address)
    {
        Activity? activity;
        try
        {
            activity = Source.StartActivity(name, ActivityKind.Internal);
        }
        catch (Exception)
        {
            return null;
        }

        SafeTag(activity, InvocationIdTag, address.InvocationId);
        SafeTag(activity, GenerationTag, address.Generation);
        return activity;
    }

    private static void TagLaunch(Activity activity, WorkflowSupervisorLaunch? launch)
    {
        if (launch is null)
        {
            return;
        }

        SafeTag(activity, LaunchIdTag, launch.Id);
        SafeTag(activity, LaunchNumberTag, launch.Number);
        SafeTag(activity, EffectIdTag, launch.Request.EffectId);
        SafeTag(activity, JobTag, launch.Request.Executable.Job.ToString());
    }

    private static void SafeTag(Activity? activity, string key, object? value)
    {
        if (activity is null || value is null)
        {
            return;
        }

        try
        {
            activity.SetTag(key, value is Guid id ? id.ToString("D") : value);
        }
        catch (Exception)
        {
        }
    }

    private static void Fail(Activity? activity, Exception error)
    {
        if (activity is null)
        {
            return;
        }

        try
        {
            activity.SetStatus(ActivityStatusCode.Error, error.GetType().Name);
            activity.AddException(error);
        }
        catch (Exception)
        {
        }
    }

    internal readonly struct QuietScope(Activity? activity) : IDisposable
    {
        public void Dispose() => DisposeQuietly(activity);
    }
}
