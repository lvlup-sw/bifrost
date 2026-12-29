using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    internal static CompiledService OperatorService() => Compile();

    internal static async Task<string> InBrowserAsync(string url, string script)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var token = timeout.Token;
        var session = "-s=op" + Guid.NewGuid().ToString("N")[..8];
        var directory = Directory.CreateTempSubdirectory("bifrost-operator-");
        try
        {
            await BrowserAsync("open", url, "--browser=chromium");
            return await BrowserAsync("run-code", script);
        }
        finally
        {
            await BrowserAsync("close");
            directory.Delete(recursive: true);
        }

        async Task<string> BrowserAsync(params string[] arguments)
        {
            var start = new ProcessStartInfo(Environment.GetEnvironmentVariable(BrowserVariable) ?? throw new InvalidOperationException("Expected non-null value."))
            {
                WorkingDirectory = directory.FullName, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false,
            };
            start.ArgumentList.Add(session);
            foreach (string item in arguments) start.ArgumentList.Add(item);
            using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
            var text = process.StandardOutput.ReadToEndAsync(token);
            var error = process.StandardError.ReadToEndAsync(token);
            await process.WaitForExitAsync(token);
            var output = await text + await error;
            if (process.ExitCode != 0 || output.Contains("### Error", StringComparison.Ordinal))
            {
                throw new InvalidOperationException(output);
            }

            return output.Split("### Ran Playwright code", StringSplitOptions.None)[0];
        }
    }

    private const string BrowserActions = """
        const button = s => page.locator(s);
        await button("#bf-control summary").click();
        const inspect = async () => {
          await button("#bf-queue input[name=environment]").fill(environment);
          await button("#bf-queue button").click();
          await button("#bf-action").waitFor({timeout:6000});
        };
        await inspect();
        const preview = async action => {
          await button("#bf-action select").selectOption(action);
          await button("#bf-action input[name=reason]").fill("Outage A-42");
          await button("#bf-action button[type=submit]").click();
        };
        const apply = async action => {
          await preview(action);
          await button("#bf-confirm").waitFor({timeout:6000});
          await button("#bf-confirm").evaluate(b => { b.click(); b.click(); });
          await button("#bf-confirm").waitFor({state:'hidden',timeout:6000});
        };
        """;

    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "315")]
    public async Task DashboardRequeuesSafely()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var failed = await FailuresAsync(fixture, queue, 2);
        queue = queue with { ProvenEffectFree = id => id == failed[0] };
        await using var host = await QueueHostAsync(fixture, queue, true);
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost", $$"""
            async page => {
              const environment = '{{queue.Environment}}';
              {{BrowserActions}}
              await apply("Retry");
              const rows = await button("#bf-selection tbody").innerText();
              await page.reload();
              await button("#bf-control summary").click();
              await inspect();
              return rows + " | " + await button("#bf-queue-state").innerText();
            }
            """);
        await Assert.That(output).Contains("Unsafe");
        await Assert.That(output).Contains("2 jobs");
        await using var successor = fixture.Database.CreateCommand("SELECT work_id FROM bifrost_allocation.intent WHERE pool=$1 AND operation_key LIKE 'operator-%'");
        PgParamBuilder.For(successor.Parameters).Text(queue.Pool);
        await Assert.That(output).Contains(((Guid)((await successor.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).ToString());
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Unchanged)).IsEqualTo(1L);
    }

    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "326")]
    public async Task ChineseInspectorCoversIncidentFlow()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var target = await EnqueueAsync(fixture, queue, "上海/Original-42");
        await using var host = await QueueHostAsync(fixture, queue, true);
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost?lang=zh-CN", $$"""
            async page => {
              const environment = '{{queue.Environment}}';
              {{BrowserActions}}
              const before = await button("#bf-control").innerText();
              await button("#bf-calendar summary").click();
              for (const [name,value] of Object.entries({key:"Original-42",template:"示例",cron:"0 9 * * *",input:"{}",generation:"1"}))
                await button("#bf-cron [name="+name+"]").fill(value);
              await button("#bf-cron button[type=submit]").click();
              await button("#bf-cron-state").filter({hasText:"修订号"}).waitFor();
              const editor = await button("#bf-calendar").innerText();
              const search = await button("#bf-search").textContent();
              if (await button("#bf-search [name=sort]").inputValue() !== "Started") throw Error("wire value changed");
              const nav = await button("#bf-flow-heading").innerText();
              await preview("Remove");
              await button("#bf-confirm").waitFor();
              const confirm = await button("#bf-control").innerText();
              await button("#bf-confirm").click();
              await button("#bf-receipt").filter({hasText:"已记录"}).waitFor();
              const done = await button("#bf-control").innerText();
              await button("#bf-queue input[name=environment]").fill("invalid");
              await button("#bf-queue button").click();
              await button("#bf-receipt").filter({hasText:"请检查"}).waitFor();
              await page.goto(page.url().replace("zh-CN","fr"));
              return [before,confirm,done,editor,search,nav,await button("#bf-control summary").innerText(),
                await button("#bf-calendar summary").innerText()];
            }
            """);
        foreach (var word in new[] { "时区", "修订号", "工作流运行记录", "状态流转图", "Edit cron schedule", "队列管理", "共 1 项任务", "确认操作", "上海/Original-42", "Outage A-42", "成功 1", "Queue management", target.ToString() })
            await Assert.That(output).Contains(word);
        await Assert.That(output).Contains(DateTime.Now.Year.ToString(System.Globalization.CultureInfo.InvariantCulture) + "/");
    }

    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "327")]
    public async Task PostgresJobsManagedInBrowser()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated() with { ProvenEffectFree = _ => true };
        await FailuresAsync(fixture, queue, 1);
        await EnqueueAsync(fixture, queue);
        await using var host = await QueueHostAsync(fixture, queue, true);
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost", $$"""
            async page => {
              const environment = '{{queue.Environment}}';
              {{BrowserActions}}
              const results = [];
              for (const action of ["Pause","Resume","Remove","Retry"]) {
                await apply(action);
                results.push(await button("#bf-control").innerText());
              }
              return results;
            }
            """);
        await Assert.That(output).Contains("Paused");
        await Assert.That(output).Contains("Running");
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Cleared)).IsEqualTo(1L);
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Operator)).IsEqualTo(1L);
        await using var receipts = fixture.Database.CreateCommand($"SELECT count(*) FROM {PgIdentifier.Quote(fixture.Documents.Options.DatabaseSchemaName)}.operator_batch WHERE actor='operator' AND complete");
        await Assert.That((long)((await receipts.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(4L);
        await using var denied = await QueueHostAsync(fixture, queue, true, true);
        var message = await InBrowserAsync(denied.Urls.Single() + "/bifrost", $$"""
            async page => {
              const environment = '{{queue.Environment}}';
              {{BrowserActions}}
              await preview("Pause");
              await button("#bf-receipt").filter({hasText:"access required"}).waitFor();
              return await button("#bf-confirm").isHidden();
            }
            """);
        await Assert.That(message).Contains("true");
    }
}
