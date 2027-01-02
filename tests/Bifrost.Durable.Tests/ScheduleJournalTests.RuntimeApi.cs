using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Server;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "71")]
    public async Task RuntimeCronIsVersioned()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = DateTimeOffset.UtcNow.AddDays(1);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var host = builder.Build();
        host.Use(async (context, next) =>
        {
            context.User = Operator(fixture);
            await next(context);
        });
        host.MapBifrostRuntimeCalendars(journal, fixture.Bindings);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        using var client = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var path = new Uri("/bifrost/calendars", UriKind.Relative);
        async Task<CalendarReceipt> ApplyAsync(RuntimeCalendarCommand command)
        {
            using var response = await client.PostAsJsonAsync(path, command);
            response.EnsureSuccessStatusCode();
            return (await response.Content.ReadFromJsonAsync<CalendarReceipt>()) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        var create = Reminder("daily", now, "UTC");
        var initial = await ApplyAsync(create);
        await Assert.That(await ApplyAsync(create)).IsEqualTo(initial);
        var edit = create with { RequestId = Guid.NewGuid(), Expected = initial.Version, Cadence = CadenceDefinition.CronExpression("0 14 * * *") };
        var updated = await ApplyAsync(edit);
        await Assert.That(updated.Version.Generation).IsEqualTo(initial.Version.Generation + 1);
        await Assert.That((updated.NextAt ?? throw new InvalidOperationException("Expected non-null value.")).Hour).IsEqualTo(14);
        using var stale = await client.PostAsJsonAsync(path, edit with { RequestId = Guid.NewGuid() });
        await Assert.That(stale.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        using var wrong = await client.PostAsJsonAsync(path, create with { Template = "secret" });
        await Assert.That(wrong.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        using var invalid = await client.PostAsJsonAsync(path, create with
        {
            RequestId = Guid.NewGuid(), Expected = updated.Version, Cadence = CadenceDefinition.CronExpression("bad"),
        });
        await Assert.That(invalid.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        foreach (var (control, lifecycle) in new[]
        {
            (ScheduleControl.Pause, ScheduleLifecycle.Paused),
            (ScheduleControl.Resume, ScheduleLifecycle.Active),
            (ScheduleControl.Remove, ScheduleLifecycle.Removed),
        })
        {
            updated = await ApplyAsync(create with { RequestId = Guid.NewGuid(), Expected = updated.Version, Control = control });
            await Assert.That(updated.Lifecycle).IsEqualTo(lifecycle);
        }

        await Assert.That(await journal.ReadScheduleAsync(new(fixture.ServiceKey, fixture.Tenant, "daily"))).IsNull();
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
    }

    [Test]
    [Property("Consumer", "72")]
    public async Task ConfigurationReloadIsAtomic()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = DateTimeOffset.UtcNow.AddDays(1);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var config = new ConfigurationManager();
        var key = "Imports:Calendar";
        var initial = Reminder("configured", now, "UTC");
        config[key] = JsonSerializer.Serialize(initial);
        var actor = Operator(fixture);
        var one = new RuntimeCalendarReload(journal, fixture.Bindings, actor, config.GetSection(key));
        var two = new RuntimeCalendarReload(new PostgresWorkflowScheduleJournal(source), fixture.Bindings, actor, config.GetSection(key));
        var results = await Task.WhenAll(one.ReloadAsync(), two.ReloadAsync());
        await Assert.That(results[0]).IsEqualTo(results[1]);
        var pause = await journal.ApplyCalendarAsync(fixture.Bindings, actor,
            initial with { RequestId = Guid.NewGuid(), Expected = results[0].Version, Control = ScheduleControl.Pause }, now);
        var replacement = initial with
        {
            RequestId = Guid.NewGuid(), Expected = pause.Version, Cadence = CadenceDefinition.CronExpression("0 11 * * *"),
        };
        config[key] = JsonSerializer.Serialize(replacement);
        var updated = await Task.WhenAll(one.ReloadAsync(), two.ReloadAsync());
        await Assert.That(updated[0]).IsEqualTo(updated[1]);
        await Assert.That(updated[0].Lifecycle).IsEqualTo(ScheduleLifecycle.Paused);
        await Assert.That(updated[0].Version.Generation).IsEqualTo(pause.Version.Generation + 1);
        config[key] = JsonSerializer.Serialize(replacement with
        {
            RequestId = Guid.NewGuid(), Expected = updated[0].Version, Cadence = CadenceDefinition.CronExpression("bad"),
        });
        await Assert.ThrowsAsync<ArgumentException>(() => one.ReloadAsync());
        var current = await journal.ReadScheduleAsync(new(fixture.ServiceKey, fixture.Tenant, "configured"));
        await Assert.That((current ?? throw new InvalidOperationException("Expected non-null value.")).Schedule.Definition.Cadence.Cron).IsEqualTo("0 11 * * *");
        await Assert.That(current.Lifecycle).IsEqualTo(ScheduleLifecycle.Paused);
    }
}
