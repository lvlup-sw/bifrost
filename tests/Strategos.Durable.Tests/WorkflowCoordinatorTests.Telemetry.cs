using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [NotInParallel]
    public async Task DurableTelemetryCountsOnlyCommittedGrantsAndOutcomeRevisions()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun("tenant-telemetry-private");
        var intent = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var observed = new ConcurrentQueue<(string Name, long Count, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, owner) =>
            {
                if (instrument.Meter.Name == "Bifrost.Dispatch.PostgreSql")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            observed.Enqueue((instrument.Name, value, tags.ToArray())));
        listener.Start();

        fixture.Fault.Cut(ExecutionTransaction.Admit, "workflow-link");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.AdmitAsync(new(intent.Address)));
        await Assert.That(observed).IsEmpty();
        var first = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        var duplicate = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        await Assert.That(first.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(duplicate.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(Total("bifrost.dispatch.grants")).IsEqualTo(1L);
        await Assert.That(Total("bifrost.dispatch.admissions")).IsEqualTo(2L);

        var workId = first.Receipt!.WorkId;
        var lease = (await fixture.ClaimAsync(run.Tenant, workId))!;
        var outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "private-handler-failure");
        fixture.Fault.Cut(ExecutionTransaction.Outcome);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(intent.Address, workId, lease.LeaseId, outcome));
        await Assert.That(Total("bifrost.dispatch.outcomes")).IsEqualTo(0L);
        var committed = await fixture.Writer.CompleteAsync(intent.Address, workId, lease.LeaseId, outcome);
        await fixture.Writer.CompleteAsync(intent.Address, workId, lease.LeaseId, outcome);
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(Total("bifrost.dispatch.outcomes")).IsEqualTo(1L);
        await Assert.That(Total("bifrost.dispatch.failures")).IsEqualTo(1L);
        await Assert.That(observed.SelectMany(record => record.Tags).All(tag => tag.Key == "outcome" &&
            tag.Value is nameof(AdmissionStatus.Accepted) or nameof(AdmissionStatus.Duplicate) or nameof(AllocationOutcomeKind.Failed))).IsTrue();

        long Total(string name) => observed.Where(record => record.Name == name).Sum(record => record.Count);
    }
}
