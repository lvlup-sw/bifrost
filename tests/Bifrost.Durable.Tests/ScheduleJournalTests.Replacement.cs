using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    /// <summary>
    /// A schedule that is replaced while an occurrence waits behind a busy owner keeps one successor (task 3.11). After
    /// the owner ends, exactly one occurrence is claimed and delivered, and no further claim follows. The skipped
    /// minutes are never delivered, so the delivered history has no entry in the gap between the owner and its successor.
    /// </summary>
    [Test]
    public async Task ReplacedScheduleWithAQueuedOccurrenceKeepsOneSuccessorAndDeliversNothingInTheGap()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "replaced");
        var spec = Recurring(fixture, "replaced", ScheduleOverlapPolicy.KeepOnePending, TimeSpan.FromMinutes(1));
        await journal.RegisterAsync(spec);
        var first = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single();
        now = first.DueAt;
        await journal.ReconcileAsync(first, now);
        var original = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease))!;
        var admitted = await fixture.Bindings.DeliverAsync(journal, original, now, Lease);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);

        for (int tick = 0; tick < 3; tick++)
        {
            now = now.AddMinutes(1);
            await journal.ReconcileDueAsync(fixture.ServiceKey, now, 5);
        }

        var replacement = spec with { Anchor = now, Definition = spec.Definition with { Generation = 2 } };
        await Assert.That(await journal.RegisterAsync(replacement)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        for (int tick = 0; tick < 2; tick++)
        {
            now = now.AddMinutes(1);
            await journal.ReconcileDueAsync(fixture.ServiceKey, now, 5);
            await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
        }

        var queued = (await journal.ReadHistoryAsync(spec.Scope)).Occurrences;
        await Assert.That(queued.Count(x => x.Status == WorkflowOccurrenceStatus.Pending)).IsEqualTo(1);

        await CancelPollAsync(source, fixture, admitted!.Value.Receipt!.WorkId);
        await journal.ReconcileDueAsync(fixture.ServiceKey, now, 5);
        var successor = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease))!;
        await Assert.That((await fixture.Bindings.DeliverAsync(journal, successor, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();

        var history = (await journal.ReadHistoryAsync(spec.Scope)).Occurrences;
        var delivered = history.Where(x => x.Status == WorkflowOccurrenceStatus.Delivered).Select(x => x.Occurrence.Id).Order(StringComparer.Ordinal).ToArray();
        await Assert.That(delivered).IsEquivalentTo(new[] { original.Occurrence.Id, successor.Occurrence.Id }.Order(StringComparer.Ordinal));
        await Assert.That(history.Count(x => x.Status == WorkflowOccurrenceStatus.Pending)).IsEqualTo(0);
    }
}
