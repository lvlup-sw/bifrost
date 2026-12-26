using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Inspector;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [WorkflowCoordinatorTests.RequiresInspectorBrowser]
    [Property("Consumer", "317")]
    public async Task CronEditorExplainsInvalidInput()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = DateTimeOffset.UtcNow;
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var create = Reminder("daily", now, "UTC");
        var initial = await journal.ApplyCalendarAsync(fixture.Bindings, Operator(fixture), create, now);
        var bad = create with { Expected = initial.Version, Cadence = Bifrost.Services.CadenceDefinition.CronExpression("0 9 31 2 *") };
        var invalid = await journal.PreviewCronAsync(fixture.Bindings, Operator(fixture), bad, default);
        await Assert.That(invalid.Error).IsEqualTo("no future occurrence");
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddBifrostInspector(WorkflowCoordinatorTests.OperatorService(), options => options.EnableOperations = true);
        await using var host = builder.Build();
        host.Use(async (context, next) =>
        {
            context.User = Operator(fixture);
            await next(context);
        });
        host.MapBifrostInspector();
        host.MapBifrostRuntimeCalendars(journal, fixture.Bindings);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        var output = await WorkflowCoordinatorTests.InBrowserAsync(host.Urls.Single() + "/bifrost", $$"""
            async page => {
              await page.locator("#bf-calendar summary").click();
              const fill = (name,value) => page.locator("#bf-cron input[name="+name+"]").fill(value);
              await fill("key","daily");
              await fill("template","template");
              await fill("input",'"daily"');
              await fill("generation","{{initial.Version.Generation}}");
              await fill("revision","{{initial.Version.Revision}}");
              const state = page.locator("#bf-cron-state");
              const save = page.locator("#bf-save");
              for(const [cron,zone,error] of [["70 9 * * *","UTC","minute"],["0 25 * * *","UTC","hour"],
                ["0 9 * * *","Mars","time zone"],["0 9 31 2 *","UTC","no future occurrence"],["0 14 * * *","UTC","Next occurrence"]]) {
                await fill("cron",cron);
                await fill("timeZone",zone);
                await page.locator("#bf-cron button[type=submit]").click();
                await state.filter({hasText:error}).waitFor({timeout:5000});
                if(error!=="Next occurrence" && await save.isEnabled()) throw Error("invalid save");
              }
              await save.click();
              await state.filter({hasText:"Saved"}).waitFor({timeout:5000});
              return await state.innerText();
            }
            """);
        await Assert.That(output).Contains("Saved");
        var after = await journal.ReadScheduleAsync(new(fixture.ServiceKey, fixture.Tenant, "daily"));
        await Assert.That((after ?? throw new InvalidOperationException("Expected non-null value.")).Schedule.Definition.Generation).IsEqualTo(initial.Version.Generation + 1);
        await Assert.That(after.Schedule.Definition.Cadence.Cron).IsEqualTo("0 14 * * *");
    }
}
