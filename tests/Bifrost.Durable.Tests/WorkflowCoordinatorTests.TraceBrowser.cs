using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Server;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "311")]
    public async Task TraceLinksRoundTripOpaqueKeys()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var run = fixture.NewRun(queue.Tenant) with { Scope = "session/a:b%23#?上海" };
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var foreign = fixture.NewRun("foreign") with { Scope = "another:scope" };
        await fixture.Coordinator.StartAsync(foreign, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        await using var host = await QueueHostAsync(fixture, queue, true);
        var result = await InBrowserAsync(host.Urls.Single() + "/bifrost", $$"""
            async page => {
              await page.locator("#bf-trace summary").click();
              await page.locator("#bf-find-trace input").fill("{{run.Scope}}");
              await page.locator("#bf-find-trace button").click();
              const state = page.locator("#bf-trace-state");
              await state.filter({hasText:"上海"}).waitFor();
              await page.reload();
              await state.filter({hasText:"上海"}).waitFor();
              const success = await state.innerText();
              await page.goto(page.url().split("#")[0] + "#runId={{WorkflowRunDocument.Key(foreign)}}");
              await state.filter({hasText:"unavailable"}).waitFor();
              return [success,await page.locator("#bf-visits button").count()];
            }
            """);
        await Assert.That(result).Contains(run.Scope);
        await Assert.That(result).Contains(WorkflowRunDocument.Key(run).ToString());
        await Assert.That(result).DoesNotContain(WorkflowRunDocument.Key(foreign).ToString());
    }

    private static ActivationManifest ManifestFor(bool fork)
    {
        var compiled = Compile(fork: fork);
        var bindings = new FixtureBindings(compiled.Coordinator);
        return ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            bindings.Bindings, bindings.Readers,
            [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"),
                Digest(fork ? "other" : "handler"), Digest("input"), Digest(Schema)))], JsonSerializer.SerializeToElement(new { }));
    }

    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "318")]
    public async Task DefinitionMismatchIsActionable()
    {
        await using var fixture = await Fixture.StartAsync();
        var seed = await SearchSeedAsync(fixture);
        var current = ManifestFor(true);
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32))
        {
            CurrentDeployment = _ => current,
        };
        await using var host = await QueueHostAsync(fixture, Dedicated() with { Tenant = seed.Run.Tenant }, true, index: store);
        var link = host.Urls.Single() + "/bifrost#runId=" + seed.Id;
        const string read = """
            async page => {
              await page.locator("#bf-visits button").first().waitFor();
              return "warning=" + await page.locator("#bf-mismatch").textContent();
            }
            """;
        var warning = await InBrowserAsync(link, read);
        foreach (var part in new[] { seed.Run.GraphDigest, current.GraphDigest, "Missing role", "Restore the pinned deployment" })
            await Assert.That(warning).Contains(part);
        current = ManifestFor(false);
        await Assert.That(await InBrowserAsync(link, read)).DoesNotContain("Restore");
    }

    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "316")]
    public async Task RepeatedBranchesStayReadable()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var id = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        var doc = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!;
        runner.FailWith(id, RunCustomAction(id), true);
        await fixture.Supervisor.AdvanceAsync(claim);
        for (int i = 0; i < 3; i++)
        {
            var fork = Guid.NewGuid();
            for (int j = 0; j < 2; j++)
            {
                var invocation = Guid.NewGuid();
                var intent = doc.Visit.Intent with { InvocationId = invocation, CursorId = Guid.NewGuid() };
                await StoreDocumentAsync(fixture, doc with
                {
                    Id = invocation, Visit = doc.Visit with { Intent = intent, WorkId = Guid.NewGuid() }, ForkArm = new(fork, j),
                });
            }
        }

        await using var host = await QueueHostAsync(fixture, Dedicated() with { Tenant = claim.Address.Tenant }, true);
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost#runId=" + WorkflowRunDocument.Key(doc.Visit.Intent.Run), """
            async page => {
              const nodes = page.locator("#bf-visits button");
              await nodes.nth(6).waitFor();
              const distinct = await nodes.evaluateAll(buttons => {
                const boxes = buttons.map(b=>b.getBoundingClientRect());
                if (boxes.some((a,i)=>!a.width || !a.height || boxes.slice(i+1).some(b =>
                  a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top))) throw Error("overlap");
                return new Set(buttons.map(b=>b.dataset.instance)).size;
              });
              if (distinct!==7) throw Error("duplicate");
              await page.locator("#bf-visits [data-failed=true]").press("Enter");
              await page.locator("#bf-failure").filter({hasText:"UPSTREAM_TIMEOUT"}).waitFor();
              return await page.locator("#bf-failure").innerText();
            }
            """);
        await Assert.That(output).Contains(id.ToString());
    }

    [Test]
    [Property("Consumer", "304")]
    public async Task IsolatedHostIsObservableBeforeTraffic()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var index = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await index.InstallAsync();
        await using var host = await OperationsHostAsync(index, "tenant-test");
        using var http = QueueHttp(host);
        http.DefaultRequestHeaders.Add("test-diagnostics", "1");
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Limit = 10, IncludeTotal = true };
        await Assert.That((await client.SearchRunsAsync(query)).Total).IsEqualTo(0);
        var claim = await StartSupervisedAsync(fixture);
        var launchId = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.FailWith(launchId, RunCustomAction(launchId), true);
        await fixture.Supervisor.AdvanceAsync(claim);
        var canary = (await client.SearchRunsAsync(query)).Runs.Single();
        var trace = await client.ReadTraceAsync(new() { RunId = canary.RunId });
        var failure = await client.ReadFailureAsync(new() { LaunchId = trace.Visits.Single(v => v.Failed).LaunchId! });
        await Assert.That(failure.Code).IsEqualTo("UPSTREAM_TIMEOUT");
    }
}
