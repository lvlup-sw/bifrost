using Strategos.Durable.Workflow.Scheduling;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BothStoresKeepPortableReplayLimitAndCalendarTransitionRules(bool postgres)
    {
        await using var source = DataSource();
        var sql = new PostgresWorkflowScheduleJournal(source);
        if (postgres)
        {
            await sql.InitializeAsync();
        }

        IWorkflowScheduleJournal journal = postgres ? sql : new InMemoryWorkflowScheduleJournal();
        var anchor = DateTimeOffset.UnixEpoch;
        var shell = ScheduleAt(anchor);
        var replay = shell with
        {
            Anchor = anchor,
            MissedAfter = TimeSpan.Zero,
            Definition = shell.Definition with
            {
                Cadence = CadenceDefinition.Every(TimeSpan.FromSeconds(1)),
                Missed = MissedOccurrencePolicy.Replay,
                ReplayLimit = 100,
            },
        };
        var later = anchor.AddSeconds(105);
        await journal.RegisterAsync(replay);
        var wake = (await journal.ReadDueAsync(replay.Scope.Service, later, 1)).Single();
        await Assert.That(wake.DueAt).IsEqualTo(anchor.AddSeconds(1));
        await Assert.That(await journal.ReconcileAsync(wake, later)).IsEqualTo(100);
        var remaining = (await journal.ReadDueAsync(replay.Scope.Service, later, 1)).Single();
        await Assert.That(await journal.ReconcileAsync(remaining, later)).IsEqualTo(1);
        var history = (IWorkflowScheduleHistory)journal;
        var page = await history.ReadHistoryAsync(replay.Scope, limit: 100);
        await Assert.That(page.Occurrences.Select(r => r.Occurrence.NominalAt)
            .SequenceEqual(Enumerable.Range(1, 100).Select(s => anchor.AddSeconds(s)))).IsTrue();
        var last = await history.ReadHistoryAsync(replay.Scope, after: page.NextCursor);
        await Assert.That(last.Occurrences.Single().Occurrence.NominalAt).IsEqualTo(later);
        await Assert.That(await journal.ReconcileAsync(wake, later)).IsEqualTo(0);

        var spring = new DateTimeOffset(2026, 3, 8, 0, 0, 0, TimeSpan.Zero);
        var fall = new DateTimeOffset(2026, 11, 1, 4, 0, 0, TimeSpan.Zero);
        await VerifyFirstAsync(spring, "30 2 * * *", false, spring.AddDays(1).AddHours(6.5));
        await VerifyFirstAsync(spring, "30 2 * * *", true, spring.AddHours(7));
        await VerifyFirstAsync(fall, "30 1 * * *", false, fall.AddHours(1.5));

        async Task VerifyFirstAsync(DateTimeOffset start, string expression, bool portable, DateTimeOffset expected)
        {
            var original = ScheduleAt(start);
            var spec = original with
            {
                Anchor = start,
                PortableCronTransitions = portable,
                Definition = original.Definition with
                {
                    Cadence = CadenceDefinition.CronExpression(expression), TimeZone = "America/New_York",
                },
            };
            await journal.RegisterAsync(spec);
            if (portable && postgres)
            {
                // Earlier portable registrations stored the spring cursor in Eastern Daylight Time.
                await using var old = source.CreateCommand("""
                    UPDATE strategos_schedule.schedule
                    SET body=jsonb_set(body,'{NextAt}',to_jsonb($1::text))
                    WHERE service=$2 AND tenant=$3 AND schedule_key=$4
                    """);
                old.Parameters.AddWithValue("2026-03-08T03:00:00-04:00");
                old.Parameters.AddWithValue(spec.Scope.Service);
                old.Parameters.AddWithValue(spec.Scope.Tenant);
                old.Parameters.AddWithValue(spec.Scope.Key);
                await Assert.That(await old.ExecuteNonQueryAsync()).IsEqualTo(1);
            }

            var retained = postgres ? new PostgresWorkflowScheduleJournal(source) : journal;
            await Assert.That(await retained.ReadDueAsync(spec.Scope.Service, expected.AddMicroseconds(-1), 1)).IsEmpty();
            var first = (await retained.ReadDueAsync(spec.Scope.Service, expected, 1)).Single();
            await Assert.That(first.DueAt).IsEqualTo(expected);
            await Assert.That(await retained.ReconcileAsync(first, expected)).IsEqualTo(1);
            var recorded = (await ((IWorkflowScheduleHistory)retained).ReadHistoryAsync(spec.Scope)).Occurrences.Single();
            await Assert.That(recorded.Occurrence.NominalAt).IsEqualTo(expected);
            await Assert.That(recorded.Occurrence.NominalAt.Offset).IsEqualTo(TimeSpan.Zero);
            await Assert.That(recorded.Occurrence.Id)
                .IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(spec.Scope, spec.Definition.Generation, expected));
        }
    }
}
