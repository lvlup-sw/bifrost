using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    /// <summary>
    /// A service-wide listing pages the live calendars of one service in every tenant, in ordinal (tenant, key) order, and
    /// leaves out removed calendars and other services, in both journals.
    /// </summary>
    /// <param name="postgres">Whether the test runs on the PostgreSQL journal.</param>
    /// <returns>A task that completes after the last page.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ServiceListingPagesEveryTenantInOrderAndLeavesOutRemovedCalendars(bool postgres)
    {
        await using var source = DataSource();
        var store = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var journal = (IWorkflowScheduleJournal)store.Raw;
        var operations = (IWorkflowScheduleOperations)store.Raw;
        var listing = (IWorkflowScheduleServiceDiscovery)store.Raw;
        var now = DateTimeOffset.UtcNow;
        var template = EveryMinute(now, 1);
        var service = template.Scope.Service;
        string[] tenants = ["tenant-b", "tenant-a", "tenant-c"];
        foreach (var tenant in tenants)
        {
            await Assert.That(await journal.RegisterAsync(template with { Scope = new(service, tenant, "every") }))
                .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        }

        await Assert.That(await journal.RegisterAsync(template with
        {
            Scope = new(service, "tenant-a", "second"), Definition = template.Definition with { Key = "second" },
        })).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var removed = new ScheduleScope(service, "tenant-a", "removed");
        await Assert.That(await journal.RegisterAsync(template with { Scope = removed, Definition = template.Definition with { Key = "removed" } }))
            .IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That((await operations.ChangeLifecycleAsync(removed, new(1, 0), ScheduleControl.Remove)).Outcome)
            .IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That(await journal.RegisterAsync(EveryMinute(now, 1))).IsEqualTo(ScheduleRegistrationOutcome.Registered);

        var read = new List<(string Tenant, string Key)>();
        string? afterTenant = null;
        string? afterKey = null;
        while (true)
        {
            var page = await listing.DiscoverServiceAsync(service, afterTenant, afterKey, 2);
            read.AddRange(page.Select(entry => (entry.Tenant, entry.Descriptor.Name)));
            if (page.Count < 2)
            {
                break;
            }

            (afterTenant, afterKey) = (page[^1].Tenant, page[^1].Descriptor.Name);
        }

        await Assert.That(read).IsEquivalentTo(
            [("tenant-a", "every"), ("tenant-a", "second"), ("tenant-b", "every"), ("tenant-c", "every")], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(async () => await listing.DiscoverServiceAsync(service, "tenant-a", null, 2)).Throws<ArgumentException>();
        await Assert.That(async () => await listing.DiscoverServiceAsync(service, null, null, 101)).Throws<ArgumentOutOfRangeException>();
    }
}
