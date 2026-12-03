using System.Diagnostics.Metrics;

using Strategos.Durable.Allocation;

namespace Strategos.Durable.Workflow;

internal static class DurableExecutionTelemetry
{
    private static readonly Meter Meter = new("Bifrost.Dispatch.PostgreSql");
    private static readonly Counter<long> Admissions = Meter.CreateCounter<long>("bifrost.dispatch.admissions", "{attempt}");
    private static readonly Counter<long> Grants = Meter.CreateCounter<long>("bifrost.dispatch.grants", "{receipt}");
    private static readonly Counter<long> Waits = Meter.CreateCounter<long>("bifrost.dispatch.admission_waits", "{attempt}");
    private static readonly Counter<long> Outcomes = Meter.CreateCounter<long>("bifrost.dispatch.outcomes", "{revision}");
    private static readonly Counter<long> Failures = Meter.CreateCounter<long>("bifrost.dispatch.failures", "{revision}");

    internal static async Task<AdmissionResult> ObserveAdmissionAsync(Func<Task<AdmissionResult>> work)
    {
        var result = await work().ConfigureAwait(false);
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
            // An in-process measurement listener cannot change the committed receipt.
        }

        return result;
    }

    internal static async Task<OutcomeResult> ObserveOutcomeAsync(Func<Task<OutcomeResult>> work)
    {
        var result = await work().ConfigureAwait(false);
        if (result is { Status: OutcomeStatus.Applied, Receipt.Outcome.Kind: var kind })
        {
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
                // Preserve the original committed outcome even if a listener fails.
            }
        }

        return result;
    }
}
