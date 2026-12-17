using Marten;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using System.Net;
using System.Net.Http.Json;
using Bifrost.Durable.Hosting;
using Microsoft.Extensions.DependencyInjection;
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
        var service = Service.Create("repeated");
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var child = service.Workflow("child", 1, number);
        child.Fork("split", "left", "right")
            .Dispatch("left", job, step => step.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join").OnFailure("durable.failure", Fail))
            .Dispatch("right", job, step => step.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"))
            .JoinAll("join", "done", "durable.merge", Merge, "left", "right").End("done");
        service.Workflow("flow", 1, number)
            .Subworkflow("first", child, "durable.child.input", ChildInput, "durable.child.completion", ChildCompletion, "second")
            .Subworkflow("second", child, "durable.child.input", ChildInput, "durable.child.completion", ChildCompletion, "finish")
            .End("finish");
        var compiled = ServiceCompiler.Compile(service.Build());
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner,
            supervisedLimits: NewSupervisorLimits() with { SpendLimit = 30 },
            allocationLimits: new() { Pool = 8, PerTenant = 8 },
            service: compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics)));
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var id = Guid.Empty;
        for (int index = 0; index < 2; index++)
        {
            var parent = (await fixture.ReadRunAsync(run))!;
            using var documents = fixture.Documents.QuerySession();
            var call = (await documents.LoadAsync<WorkflowChildCallDocument>(parent.CursorId!.Value))!;
            var active = (await fixture.ReadRunAsync(call.Child))!;
            var fork = (await documents.LoadAsync<WorkflowForkDocument>(active.CursorId!.Value))!;
            foreach (var arm in fork.Arms)
            {
                var visit = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!;
                var address = visit.Visit.Intent.Address;
                var work = (await fixture.Dispatcher.AdmitAsync(new(address))).Receipt!.WorkId;
                var claim = (await fixture.Supervisor.ClaimAsync(address, work))!;
                var launch = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
                if (index == 1 && arm.Label == "left")
                {
                    id = launch;
                    runner.FailWith(id, RunCustomAction(id), true);
                }
                else
                {
                    runner.Succeed(launch, 27);
                }

                await fixture.Supervisor.AdvanceAsync(claim);
                await fixture.Coordinator.ResumeAsync(new(address, work, 1));
            }

            using var fresh = fixture.Documents.QuerySession();
            await Assert.That((await fresh.LoadAsync<WorkflowForkDocument>(fork.Id))!.Joined).IsTrue();
            await fixture.Coordinator.ResumeChildAsync(new(parent.Run, call.Id));
        }

        await using var host = await QueueHostAsync(fixture, Dedicated() with { Tenant = run.Tenant }, true);
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost#runId=" + WorkflowRunDocument.Key(run), """
            async page => {
              const nodes = page.locator("#bf-visits button");
              await nodes.nth(3).waitFor();
              const graph = page.locator("#bf-visits");
              if (await graph.locator(":scope > section").count()!==2 ||
                  await graph.locator("section section button").count()!==4) throw Error("missing parent");
              for (const name of ["first","second","split","left","right","join"])
                if (!(await graph.innerText()).includes(name)) throw Error(name);
              const distinct = await nodes.evaluateAll(buttons => {
                const boxes = buttons.map(b=>b.getBoundingClientRect());
                if (boxes.some((a,i)=>!a.width || !a.height || boxes.slice(i+1).some(b =>
                  a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top))) throw Error("overlap");
                return new Set(buttons.map(b=>b.dataset.instance)).size;
              });
              if (distinct!==4) throw Error("duplicate");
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
        var prerequisite = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = await OperationsHostAsync(index, "tenant-test", configure: services =>
        {
            services.AddSingleton(fixture.Database);
            services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(2));
            services.AddBifrostWorkerDependency("artifacts", (_, ct) => prerequisite.Task.WaitAsync(ct));
            services.AddHealthChecks().AddBifrostDurableHealth(tags: ["bifrost.worker"]);
        });
        using var http = QueueHttp(host);
        http.DefaultRequestHeaders.Add("test-diagnostics", "1");
        var client = new BifrostClient(http);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        async Task<HttpStatusCode> StatusAsync()
        {
            using var response = await http.PostAsJsonAsync("bifrost/v1/operations/ready", new { }, timeout.Token);
            return response.StatusCode;
        }

        await Assert.That(await StatusAsync()).IsEqualTo(HttpStatusCode.ServiceUnavailable);
        prerequisite.SetResult("artifacts");
        while (await StatusAsync() != HttpStatusCode.NoContent) await Task.Delay(25, timeout.Token);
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
        host.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
        await Assert.That(await StatusAsync()).IsEqualTo(HttpStatusCode.ServiceUnavailable);
    }
}
