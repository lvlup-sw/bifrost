using Strategos.Durable.Workflow.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    // These five histories are the original SystematicRegistryRestartReplayTests checkpoint corpus.
    [Test]
    [Arguments(0, "after-run")]
    [Arguments(1, "after-run")]
    [Arguments(2, "after-run")]
    [Arguments(0, "before-checkpoint")]
    [Arguments(0, "after-checkpoint")]
    public async Task OriginalRegistryRestartCutReplaysOnlyUnacknowledgedHandoffs(int fault, string cut)
    {
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var spec = ScheduleAt(now);
        var attempts = new List<string>();
        bool committed = fault != 1 && cut != "before-checkpoint";
        await using (var source = DataSource())
        {
            var first = new PostgresWorkflowScheduleJournal(source);
            await first.InitializeAsync();
            await first.RegisterAsync(spec);
            var state = (await first.ReadScheduleAsync(spec.Scope))!;
            await first.ReconcileAsync(state.Wake!, now);
            var claim = (await first.ClaimAsync(spec.Scope.Service, now, Lease))!;
            attempts.Add(claim.Occurrence.Id);

            if (fault == 1)
            {
                using var cancelled = new CancellationTokenSource();
                await cancelled.CancelAsync();
                await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                    await first.SettleAsync(claim, ScheduleSettlement.Delivered, now, cancellationToken: cancelled.Token));
            }
            else if (committed)
            {
                // For fault 2 the caller loses the response after the database returned.
                bool result = await first.SettleAsync(claim, ScheduleSettlement.Delivered, now);
                if (fault != 2) await Assert.That(result).IsTrue();
            }
        }

        await using var reopened = DataSource();
        var second = new PostgresWorkflowScheduleJournal(reopened);
        var record = (await second.ReadOccurrenceAsync(spec.Scope, attempts[0]))!;
        await Assert.That(record.Status == WorkflowOccurrenceStatus.Delivered).IsEqualTo(committed);
        var retried = await second.ClaimAsync(spec.Scope.Service, now.Add(Lease).AddSeconds(1), Lease);
        await Assert.That(retried is null).IsEqualTo(committed);
        if (retried is not null)
        {
            attempts.Add(retried.Occurrence.Id);
            await Assert.That(await second.SettleAsync(retried, ScheduleSettlement.Delivered,
                now.Add(Lease).AddSeconds(1))).IsTrue();
        }

        await Assert.That(attempts.Count).IsEqualTo(committed ? 1 : 2);
        await Assert.That(attempts.Distinct().Count()).IsEqualTo(1);
        await Assert.That((await second.ReadOccurrenceAsync(spec.Scope, attempts[0]))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Delivered);
    }
}
