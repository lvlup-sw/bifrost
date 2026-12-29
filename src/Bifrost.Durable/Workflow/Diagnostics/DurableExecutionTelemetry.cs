using System.Diagnostics.Metrics;

using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow;

internal static class DurableExecutionTelemetry
{
    private static readonly Meter Meter = ProcessLifetime.Own(new Meter("Bifrost.Dispatch.PostgreSql")).Value;
    private static readonly Counter<long> Admissions = Meter.CreateCounter<long>("bifrost.dispatch.admissions", "{attempt}");
    private static readonly Counter<long> Grants = Meter.CreateCounter<long>("bifrost.dispatch.grants", "{receipt}");
    private static readonly Counter<long> Waits = Meter.CreateCounter<long>("bifrost.dispatch.admission_waits", "{attempt}");
    private static readonly Counter<long> ExternalRechecks = Meter.CreateCounter<long>("bifrost.dispatch.external_rechecks", "{wait}");
    private static readonly Counter<long> Outcomes = Meter.CreateCounter<long>("bifrost.dispatch.outcomes", "{revision}");
    private static readonly Counter<long> Failures = Meter.CreateCounter<long>("bifrost.dispatch.failures", "{revision}");

    private static readonly Histogram<double> FirstClaimDelay =
        Meter.CreateHistogram<double>("bifrost.durable.first_start.duration", "s",
            "Elapsed time from durable admission to the first committed supervisor claim.");

    private static readonly Counter<long> ScheduleSettlements =
        Meter.CreateCounter<long>("bifrost.scheduling.settlements", "{occurrence}");
    private static readonly Histogram<double> ScheduleDeliveryLag =
        Meter.CreateHistogram<double>("bifrost.scheduling.nominal_to_delivery", "s");

    private static readonly Counter<long> ScheduleArchives =
        Meter.CreateCounter<long>("bifrost.scheduling.archived", "{occurrence}");

    internal static void RecordExternalRecheck()
    {
        try
        {
            ExternalRechecks.Add(1);
        }
        catch (Exception)
        {
        }
    }

    // Measurement listeners cannot change a committed archive.
    internal static void RecordScheduleArchive(int count)
    {
        try
        {
            ScheduleArchives.Add(count);
        }
        catch (Exception)
        {
        }
    }

    // A measurement listener cannot change the committed claim.
    internal static void RecordFirstClaimDelay(TimeSpan delay)
    {
        try
        {
            FirstClaimDelay.Record(Math.Max(0, delay.TotalSeconds));
        }
        catch (Exception)
        {
        }
    }

    // Measurement listeners cannot change a committed schedule disposition.
    internal static void RecordScheduleSettlement(WorkflowOccurrenceStatus status, int count, TimeSpan? deliveryLag = null)
    {
        if (count == 0)
        {
            return;
        }

        try
        {
            ScheduleSettlements.Add(count, new KeyValuePair<string, object?>("outcome", status.ToString()));
            if (deliveryLag is { } lag)
            {
                ScheduleDeliveryLag.Record(Math.Max(0, lag.TotalSeconds));
            }
        }
        catch (Exception)
        {
        }
    }

    // An in-process measurement listener cannot change the committed receipt.
    internal static async Task<AdmissionResult> ObserveAdmissionAsync(Func<Task<AdmissionResult>> work)
    {
        var result = await work();
        RecordAdmission(result);
        return result;
    }

    internal static void RecordAdmission(AdmissionResult result)
    {
        try
        {
            Admissions.Add(1, new KeyValuePair<string, object?>("outcome", result.Status.ToString()));
            if (result.Status == AdmissionStatus.Accepted)
            {
                Grants.Add(1);
            }
            else if (result.Status == AdmissionStatus.Full)
            {
                Waits.Add(1);
            }
        }
        catch (Exception)
        {
        }
    }

    // Preserve the original committed outcome even if a listener fails.
    internal static async Task<OutcomeResult> ObserveOutcomeAsync(Task<OutcomeResult> work)
    {
        var result = await work.WaitAsync(CancellationToken.None);
        RecordOutcome(result);
        return result;
    }

    internal static void RecordOutcome(OutcomeResult result)
    {
        if (result is not { Status: OutcomeStatus.Applied, Receipt.Outcome.Kind: var kind })
        {
            return;
        }

        try
        {
            Outcomes.Add(1, new KeyValuePair<string, object?>("outcome", kind.ToString()));
            if (kind == AllocationOutcomeKind.Failed)
            {
                Failures.Add(1);
            }
        }
        catch (Exception)
        {
        }
    }
}
