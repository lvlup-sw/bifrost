using System.Diagnostics;
using System.Security.Claims;
using System.Security.Cryptography;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Inspector;
using Bifrost.Postgres;
using Bifrost.Server;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string BrowserVariable = "BIFROST_INSPECTOR_PLAYWRIGHT";

    internal sealed class RequiresInspectorBrowserAttribute() : SkipAttribute("Set BIFROST_INSPECTOR_PLAYWRIGHT to the Playwright CLI.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) => Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable(BrowserVariable)));
    }

    // StageDispatchAsync records allocator visits only. Search real runs on a
    // separate conversation key so they don't change the tracked job counts.
    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "319")]
    public async Task InspectorShowsActualState()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        var compiled = Compile(keyed: true);
        await using var fixture = await Fixture.StartAsync(service: compiled, fairnessKey: ConversationKey,
            allocationLimits: new() { Pool = 1, PerTenant = 1, FairnessKey = new() { Pending = 2, Concurrency = 1 } });
        var tenant = "operator-test";
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(0), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        var lease = (await fixture.ClaimAsync(tenant, receipt.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        var queued = (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(2), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(queued.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await store.InstallAsync(token);
        await store.InstallJobsAsync(token);
        var older = fixture.NewRun(tenant);
        var newer = fixture.NewRun(tenant);
        await fixture.Coordinator.StartAsync(older, Json(1), window, token);
        await fixture.Coordinator.StartAsync(newer, Json(3), window, token);
        await using (var dbScope = await WorkflowConnectionScope.OpenAsync(fixture.Database, token))
        await using (var tx = await dbScope.Connection.BeginTransactionAsync(token))
        {
            await store.DescribeJobAsync(tx, tenant, first.InvocationId, "consumer-import", ["app:west"], token);
            await FencedCommit.CommitOnceAsync(tx, token);
        }

        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddBifrostInspector(compiled, options => options.EnableOperations = true);
        await using var host = builder.Build();
        host.UsePathBase("/app");
        host.UseRouting();
        host.Use(async (context, next) =>
        {
            context.User = new ClaimsPrincipal(new ClaimsIdentity([
                new Claim("tenant", tenant), new Claim("sub", "operator"), new Claim("bifrost.operations", "read")], "fixture"));
            await next(context);
        });
        host.MapBifrostInspector();
        host.MapBifrostOperations(store);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host, token);
        var session = "-s=bf" + Guid.NewGuid().ToString("N")[..8];
        var directory = Directory.CreateTempSubdirectory("bifrost-inspector-");
        try
        {
            await BrowserAsync("open", host.Urls.Single() + "/app/bifrost", "--browser=chromium");
            await BrowserAsync("run-code", $$"""
                async page => {
                  await page.locator('#bf-track input[name=id]').fill('{{queued.InvocationId:D}}');
                  await page.locator('#bf-track input[name=pool]').fill('{{fixture.PhysicalPool}}');
                  await page.locator('#bf-track input[name=key]').fill('conversation/α');
                  await page.locator('#bf-track button[type=submit]').click();
                  await page.locator('.bf-run-search summary').click();
                  await page.locator('#bf-search button').click();
                  await page.locator('#bf-matches tr').filter({hasText: '{{WorkflowRunDocument.Key(older):D}}'}).waitFor({timeout: 10000});
                  await page.locator('#bf-matches tr').filter({hasText: '{{WorkflowRunDocument.Key(newer):D}}'}).waitFor({timeout: 10000});
                  await page.locator('#bf-search select[name=collection]').selectOption('jobs');
                  await page.locator('#bf-search input[name=tag]').fill('sys:definition=consumer-import');
                  await page.locator('#bf-search button').click();
                  await page.locator('#bf-matches tr').filter({hasText: '{{first.InvocationId:D}}'}).filter({hasText: 'app:west'}).waitFor({timeout: 10000});
                  return 'ready';
                }
                """);
            await CheckAsync("Queued", "1 queued · 1 running · 1 blocked");
            await fixture.Writer.CompleteAsync(first.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(10)));
            var wake = (await fixture.ReadVisitAsync(queued.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
            var released = TestValue.Required((await fixture.Dispatcher.AdmitAsync(new(queued.Address, wake.WakeAt, wake.WakeToken))).Receipt);
            var active = (await fixture.ClaimAsync(tenant, released.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
            await CheckAsync("Running", "0 queued · 1 running · 0 blocked");
            await fixture.Writer.CompleteAsync(queued.Address, released.WorkId, active.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(11)));
            await CheckAsync("Succeeded", "0 queued · 0 running · 0 blocked");
        }
        finally
        {
            await BrowserAsync("close");
            directory.Delete(recursive: true);
        }

        async Task CheckAsync(string expected, string counts)
        {
            var output = await BrowserAsync("run-code", $$"""
                async page => {
                  await page.waitForFunction(() => document.querySelector('#bf-job-badge').textContent === '{{expected}}' &&
                    document.querySelector('#bf-key-counts').textContent.endsWith('{{counts}}'), null, {timeout: 10000});
                  return await page.locator('#bf-job-id').textContent();
                }
                """);
            await Assert.That(output).Contains(queued.InvocationId.ToString("D"));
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

            return output;
        }
    }
}
