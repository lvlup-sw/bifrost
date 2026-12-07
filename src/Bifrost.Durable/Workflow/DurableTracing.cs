using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>The telemetry names the durable runtime emits, for OpenTelemetry registration.</summary>
public static class BifrostDurableTelemetry
{
    /// <summary>The activity source for durable admission and isolated supervision spans.</summary>
    public const string ActivitySourceName = "Bifrost.Durable";

    /// <summary>The meter for durable admission, grants, outcomes and scheduling settlements.</summary>
    public const string DispatchMeterName = "Bifrost.Dispatch.PostgreSql";

    /// <summary>The meter for durable worker scaling.</summary>
    public const string ScalingMeterName = "Bifrost.Durable";
}

/// <summary>Durable admission and supervision spans. Tags carry identifiers only, never tenant, scope or payload text.</summary>
/// <remarks>A listener failure cannot change a committed admission, claim or outcome.</remarks>
internal static class DurableTracing
{
    internal const string Admit = "bifrost.durable.admit";
    internal const string Claim = "bifrost.durable.claim";
    internal const string Advance = "bifrost.durable.advance";
    internal const string Launch = "bifrost.durable.launch";
    internal const string Recheck = "bifrost.durable.recheck";
    internal const string Stop = "bifrost.durable.stop";
    internal const string Finish = "bifrost.durable.finish";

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

    internal static readonly ActivitySource Source = new(BifrostDurableTelemetry.ActivitySourceName, "1.0.0");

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
}
