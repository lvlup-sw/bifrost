using Marten;
using Bifrost.Durable.Allocation;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string LogChild = "BIFROST_LOG_FIXTURE";

    [Test]
    [Property("Consumer", "234")]
    public async Task ExpandedTaskLogsSurviveExit()
    {
        if (Environment.GetEnvironmentVariable(LogChild) is { } child)
        {
            var identity = JsonSerializer.Deserialize<TaskLogIdentity>(child)!;
            await using var db = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_LOG_DATABASE")!);
            var writer = new TaskLogJournal(db, "deployment", "tenant", text => text);
            await writer.AppendAsync(identity, 0, "expanded\n", false);
            await writer.AppendAsync(identity, 1, "failed\n", identity.Attempt == 2);
            if (identity.Attempt == 1) await Task.Delay(TimeSpan.FromMinutes(1));
            return;
        }

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var token = timeout.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = NpgsqlDataSource.Create(database.ConnectionString);
        await new TaskLogJournal(source, "deployment", "tenant", x => x).InstallAsync(token);
        var store = new OperationsStore(source, "deployment", RandomNumberGenerator.GetBytes(32));
        await using var hostFixture = await Fixture.StartAsync(fork: true, allocationLimits: new() { Pool = 8, PerTenant = 8 });
        var workflow = hostFixture.NewRun("tenant");
        await hostFixture.Coordinator.StartAsync(workflow, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        using var docs = hostFixture.Documents.QuerySession();
        var frame = await docs.Query<WorkflowForkDocument>().SingleAsync();
        var run = WorkflowRunDocument.Key(workflow);
        foreach (int attempt in new[] { 1, 2 })
        {
            var arm = frame.Arms[attempt - 1];
            var intent = (await hostFixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            var work = (await hostFixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            var lease = (await hostFixture.ClaimAsync(workflow.Tenant, work))!;
            var task = new TaskLogIdentity(run, work, lease.LeaseId, arm.Label, intent.Node, attempt, "worker-" + attempt);
            var start = new ProcessStartInfo("dotnet")
            {
                UseShellExecute = false,
                ArgumentList =
                {
                    typeof(WorkflowCoordinatorTests).Assembly.Location, "--treenode-filter",
                    "/*/*/WorkflowCoordinatorTests/" + nameof(ExpandedTaskLogsSurviveExit),
                },
                Environment = { [LogChild] = JsonSerializer.Serialize(task), ["BIFROST_LOG_DATABASE"] = database.ConnectionString },
            };
            using var worker = Process.Start(start)!;
            try
            {
                await using var count = source.CreateCommand("SELECT count(*) FROM bifrost_diagnostics.segment WHERE launch_id=$1");
                count.Parameters.AddWithValue(task.LaunchId);
                while ((long)(await count.ExecuteScalarAsync(token))! < 2) await Task.Delay(20, token);
                if (attempt == 1) worker.Kill(entireProcessTree: true);
                await worker.WaitForExitAsync(token);
                await Assert.That(worker.ExitCode == 0).IsEqualTo(attempt == 2);
            }
            finally
            {
                if (!worker.HasExited) worker.Kill(entireProcessTree: true);
                await worker.WaitForExitAsync();
            }

            var failure = await hostFixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
                new(AllocationOutcomeKind.Failed, Reason: "branch failure"));
            await hostFixture.Coordinator.ResumeAsync(new(intent.Address, work, failure.Receipt!.Revision));
            await using var host = await OperationsHostAsync(store, "tenant");
            using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
            http.DefaultRequestHeaders.Add("test-diagnostics", "yes");
            var page = await new BifrostClient(http).ReadTaskLogAsync(new() { LaunchId = task.LaunchId.ToString("D") }, token);
            await Assert.That(page.TaskId).IsEqualTo(work.ToString());
            await Assert.That(page.RunId).IsEqualTo(run.ToString());
            await Assert.That(page.Branch).IsEqualTo(task.Branch);
            await Assert.That(page.Complete).IsEqualTo(attempt == 2);
            await Assert.That(string.Concat(page.Segments.Select(x => Encoding.UTF8.GetString(Convert.FromBase64String(x.Bytes)))))
                .IsEqualTo("expanded\nfailed\n");
        }
    }

    [Test]
    [Property("Consumer", "237")]
    public async Task CombinedLogsIdentifyTask()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var writer = new TaskLogJournal(source, "deployment", "tenant", line => line);
        await writer.InstallAsync();
        var run = Guid.NewGuid();
        var tasks = Enumerable.Range(0, 4).Select(i => new TaskLogIdentity(run, Guid.NewGuid(), Guid.NewGuid(),
            "branch-" + (i / 2), "same", (i % 2) + 1, "worker-" + i)).ToArray();
        for (int i = 0; i < 3; i++)
        {
            await Task.WhenAll(tasks.Select(t => writer.AppendAsync(t, i, t.LaunchId.ToString("D"), i == 2)));
        }

        await using var peer = NpgsqlDataSource.Create(db.ConnectionString);
        await using var host = await OperationsHostAsync(new(peer, "deployment", RandomNumberGenerator.GetBytes(32)), "tenant");
        using var http = new HttpClient { BaseAddress = new(host.Urls.Single()) };
        http.DefaultRequestHeaders.Add("test-diagnostics", "1");
        var client = new BifrostClient(http);
        var combined = await Task.WhenAll(tasks.Select(t => client.ReadTaskLogAsync(new() { LaunchId = t.LaunchId.ToString("D") })));
        foreach (var page in combined)
        {
            var task = tasks.Single(t => t.LaunchId == Guid.Parse(page.LaunchId));
            await Assert.That((Guid.Parse(page.RunId), Guid.Parse(page.TaskId), page.Branch, page.Step, page.Attempt, page.Worker))
                .IsEqualTo((run, task.TaskId, task.Branch, task.Step, task.Attempt, task.Worker));
            await Assert.That(page.Segments.Count).IsEqualTo(3);
            await Assert.That(page.Segments.All(x => Encoding.UTF8.GetString(Convert.FromBase64String(x.Bytes)) == page.LaunchId)).IsTrue();
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.AppendAsync(tasks[0] with { Branch = "other" }, 1, "new", false));
    }

    [Test]
    [Property("Consumer", "239")]
    public async Task CliReadsCompleteTaskLog()
    {
        RequireTool();
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var writer = new TaskLogJournal(source, "deployment", "tenant", line => line);
        await writer.InstallAsync();
        var task = new TaskLogIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), "branch", "fetch", 1, "worker");
        var bytes = new StringBuilder();
        for (int i = 0; i < 65; i++)
        {
            var line = new string('字', 1600) + i + "📥\n";
            bytes.Append(line);
            await Assert.That(await writer.AppendAsync(task, i, line, i == 64)).IsTrue();
        }

        var key = RandomNumberGenerator.GetBytes(32);
        var id = task.LaunchId.ToString("D");
        TaskLogPageV1 first;
        await using (var initial = await OperationsHostAsync(new(source, "deployment", key), "tenant"))
        {
            using var http = new HttpClient { BaseAddress = new(initial.Urls.Single()) };
            http.DefaultRequestHeaders.Add("test-diagnostics", "yes");
            first = await new BifrostClient(http).ReadTaskLogAsync(new() { LaunchId = id });
            await Assert.That(first.Cursor).IsNotNull();
        }

        await using var host = await OperationsHostAsync(new(source, "deployment", key), "tenant");
        var url = host.Urls.Single();
        using var remote = new HttpClient { BaseAddress = new(url) };
        remote.DefaultRequestHeaders.Add("test-diagnostics", "yes");
        var client = new BifrostClient(remote);
        var query = new TaskLogQueryV1 { LaunchId = id, Cursor = first.Cursor };
        var second = await client.ReadTaskLogAsync(query);
        await Assert.That(second.Segments.First().Sequence).IsEqualTo(16);
        remote.DefaultRequestHeaders.Add("test-actor", "other");
        var rejected = await Assert.ThrowsAsync<HttpRequestException>(() => client.ReadTaskLogAsync(query));
        await Assert.That(rejected!.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        var output = await ToolAsync(true, "task-log", url, id);
        await Assert.That(output.Exit).IsZero();
        await Assert.That(output.Text == bytes.ToString()).IsTrue();
        await Assert.That((await ToolAsync(false, "task-log", url, id)).Exit).IsEqualTo(3);
        await using var damage = source.CreateCommand("DELETE FROM bifrost_diagnostics.segment WHERE launch_id=$1 AND sequence=17");
        damage.Parameters.AddWithValue(task.LaunchId);
        await damage.ExecuteNonQueryAsync();
        await Assert.That((await ToolAsync(true, "task-log", url, id)).Exit).IsEqualTo(4);
    }

    [Test]
    [Property("Consumer", "245")]
    public async Task OfflineFailureBundleIsComplete()
    {
        RequireTool();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var token = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            service: Compile(supervisedRetry: true, retryDelay: TimeSpan.FromMilliseconds(100)));
        var schema = fixture.Documents.Options.DatabaseSchemaName;
        var writer = new TaskLogJournal(fixture.Database, schema, "tenant-test",
            text => text.Replace("secret-marker", "[redacted]", StringComparison.Ordinal));
        await writer.InstallAsync(token);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture, token: token);
        var visit = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!;
        var run = WorkflowRunDocument.Key(visit.Visit.Intent.Run);
        var launches = new List<string>();
        for (int attempt = 1; attempt <= 2; attempt++)
        {
            var id = (await fixture.Supervisor.AdvanceAsync(claim, token)).LaunchId!.Value;
            launches.Add(id.ToString("D"));
            var task = new TaskLogIdentity(run, claim.WorkId, id, "branch", "fetch", attempt, "worker");
            for (int segment = 0; segment < 22; segment++)
                await writer.AppendAsync(task, segment, "secret-marker" + segment, attempt == 2 && segment == 21, token);
            if (attempt == 1)
            {
                await using var damage = fixture.Database.CreateCommand("""
                    DELETE FROM bifrost_diagnostics.segment WHERE launch_id=$1 AND sequence IN (2,3,17,18,19)
                    """);
                damage.Parameters.AddWithValue(id);
                await Assert.That(await damage.ExecuteNonQueryAsync(token)).IsEqualTo(5);
            }

            runner.FailWith(id, RunCustomAction(id), attempt == 2);
            await fixture.Supervisor.AdvanceAsync(claim, token);
            await Task.Delay(250, token);
        }

        var directory = Directory.CreateTempSubdirectory("diagnostic-test-");
        var target = Path.Combine(directory.FullName, "bundle");
        try
        {
            await using (var host = await OperationsHostAsync(new(fixture.Database, schema, RandomNumberGenerator.GetBytes(32)), "tenant-test"))
            {
                await Assert.That((await ToolAsync(false, "run-bundle", host.Urls.Single(), target, run.ToString())).Exit).IsEqualTo(3);
                var export = await ToolAsync(true, "run-bundle", host.Urls.Single(), target, run.ToString());
                await Assert.That(export.Exit).IsEqualTo(4);
            }

            await Assert.That((await ToolAsync(false, "verify-bundle", target)).Exit).IsEqualTo(4);
            var manifest = await File.ReadAllTextAsync(Path.Combine(target, "manifest.json"), token);
            await Assert.That(manifest).Contains("\"First\":2,\"Last\":3");
            await Assert.That(manifest).Contains("\"First\":17,\"Last\":19");
            await Assert.That(await File.ReadAllTextAsync(Path.Combine(target, Guid.Parse(launches[0]).ToString("N") + ".log"), token))
                .Contains("[redacted]21");
            await Assert.That(manifest).Contains(launches[0]);
            await Assert.That(manifest).Contains(launches[1]);
            await Assert.That(manifest).Contains("\"Complete\":false");
            await Assert.That(manifest).Contains("\"Complete\":true");
            foreach (var file in Directory.GetFiles(target))
                await Assert.That((await File.ReadAllTextAsync(file, token)).Contains("secret-marker", StringComparison.Ordinal)).IsFalse();
            await File.AppendAllTextAsync(Directory.GetFiles(target, "*.log").First(), "tamper", token);
            await Assert.That((await ToolAsync(false, "verify-bundle", target)).Exit).IsEqualTo(5);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static void RequireTool()
    {
        if (!File.Exists(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_TOOL")))
            Skip.Test("Provide the packaged bifrost-recovery binary.");
    }

    private static async Task<(int Exit, string Text)> ToolAsync(bool authorized, params string[] arguments)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_TOOL")!)
        {
            RedirectStandardOutput = true, UseShellExecute = false, StandardOutputEncoding = Encoding.UTF8,
        };
        foreach (var item in arguments) start.ArgumentList.Add(item);
        start.Environment["BIFROST_OPERATOR_TOKEN"] = authorized ? "diagnostic-test" : "reader";
        using var process = Process.Start(start)!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        try
        {
            var output = await process.StandardOutput.ReadToEndAsync(timeout.Token);
            await process.WaitForExitAsync(timeout.Token);
            return (process.ExitCode, output);
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
        }
    }
}
