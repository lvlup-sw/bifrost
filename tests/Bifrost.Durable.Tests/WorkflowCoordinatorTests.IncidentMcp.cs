using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Server;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    internal sealed class RequiresIncidentMcpAttribute() : SkipAttribute("Set BIFROST_INCIDENT_MCP to the release sample DLL.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_INCIDENT_MCP")));
    }

    [Test]
    [RequiresIncidentMcp]
    [Property("Consumer", "328")]
    public async Task RemoteMcpInspectsScopedRuns()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var token = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var index = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await index.InstallAsync(token);
        var (run, claim) = await ClaimIncidentRunAsync(fixture, token);
        var id = (await fixture.Supervisor.AdvanceAsync(claim, token)).LaunchId ?? throw new InvalidOperationException("The incident must start a launch.");
        runner.FailWith(id, RunCustomAction(id), true);
        await fixture.Supervisor.AdvanceAsync(claim, token);
        var seed = await fixture.ReadRunAsync(run) ?? throw new InvalidOperationException("Missing initial incident.");
        await SeedRunsAsync(fixture, fixture.Database, index, seed, 22);
        var foreign = (await SeedRunsAsync(fixture, fixture.Database, index, seed with { Run = run with { Tenant = "foreign" } }, 1)).Single();
        await using var host = await OperationsHostAsync(index, run.Tenant);
        await VerifyMcpViewAsync(host.Urls.Single(), seed.Id, foreign.Id, 23, token);
    }

    // The incident must be visible through the same durable run as its supervised launch.
    private static async Task<(WorkflowRunIdentity Run, SupervisedClaim Claim)> ClaimIncidentRunAsync(
        Fixture fixture, CancellationToken token)
    {
        var run = fixture.NewRun();
        var issued = await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token);
        await Assert.That(issued).IsNotNull();
        var grant = await fixture.Dispatcher.TryClaimNextAsync(fixture.PhysicalPool, token);
        await Assert.That(grant).IsNotNull();
        await Assert.That(grant!.Value.Claim.Address).IsEqualTo(issued!.Address);
        return (run, grant.Value.Claim);
    }

    private static async Task VerifyMcpViewAsync(string endpoint, Guid runId, Guid foreignId, int expectedCount, CancellationToken token)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardInput = true, RedirectStandardOutput = true };
        start.ArgumentList.Add(Environment.GetEnvironmentVariable("BIFROST_INCIDENT_MCP") ?? throw new InvalidOperationException("Expected non-null value."));
        start.Environment["BIFROST_OPERATIONS_URL"] = endpoint;
        start.Environment["BIFROST_OPERATIONS_TOKEN"] = "diagnostic-test";
        start.Environment.Remove("BIFROST_ALLOCATION_TEST_CONN");
        start.Environment.Remove("BIFROST_RECOVERY_CONTROL_TEST_CONN");
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        int sequence = 0;
        try
        {
            await RpcAsync("server/discover", new { });
            var tools = (await RpcAsync("tools/list", new { })).GetProperty("tools").EnumerateArray().ToList();
            await Assert.That(tools.Select(t => t.GetProperty("name").GetString()!).Order().ToArray())
                .IsEquivalentTo(["launch_failure", "run_trace", "search_runs"]);
            foreach (var tool in tools)
            {
                await Assert.That(tool.GetProperty("annotations").GetProperty("readOnlyHint").GetBoolean()).IsTrue();
                await Assert.That(tool.GetProperty("outputSchema").GetProperty("type").GetString()).IsEqualTo("object");
            }

            var first = await CallAsync("search_runs", new { });
            var second = expectedCount > 20 ? await CallAsync("search_runs", new { cursor = first.GetProperty("cursor").GetString() }) : first;
            var ids = new[] { first, second }.SelectMany(p => p.GetProperty("runs").EnumerateArray()).Select(r => r.GetProperty("runId").GetGuid()).ToHashSet();
            await Assert.That(ids.Count).IsEqualTo(expectedCount);
            await Assert.That(ids.Contains(runId)).IsTrue();
            await Assert.That(ids.Contains(foreignId)).IsFalse();
            var trace = await CallAsync("run_trace", new { runId });
            var launch = trace.GetProperty("visits").EnumerateArray().Single(v => v.GetProperty("failed").GetBoolean()).GetProperty("launchId").GetGuid();
            var failure = await CallAsync("launch_failure", new { launchId = launch });
            await Assert.That(failure.GetProperty("code").GetString()).IsEqualTo("UPSTREAM_TIMEOUT");
            var denied = await RpcAsync("tools/call", new { name = "run_trace", arguments = new { runId = foreignId } });
            await Assert.That(denied.GetProperty("isError").GetBoolean()).IsTrue();
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
        }

        async Task<JsonElement> CallAsync(string name, object arguments)
        {
            var result = await RpcAsync("tools/call", new { name, arguments });
            await Assert.That(result.GetProperty("resultType").GetString()).IsEqualTo("complete");
            var data = result.GetProperty("structuredContent");
            await Assert.That(data.GetProperty("_meta").GetProperty("requestId").GetGuid()).IsNotEqualTo(Guid.Empty);
            return data;
        }

        async Task<JsonElement> RpcAsync(string method, object args)
        {
            var parameters = JsonSerializer.SerializeToNode(args)!.AsObject();
            parameters["_meta"] = new System.Text.Json.Nodes.JsonObject
            {
                ["io.modelcontextprotocol/protocolVersion"] = "2026-07-28",
                ["io.modelcontextprotocol/clientInfo"] = JsonSerializer.SerializeToNode(new { name = "probe", version = "1" }),
                ["io.modelcontextprotocol/clientCapabilities"] = new System.Text.Json.Nodes.JsonObject(),
            };
            var line = JsonSerializer.Serialize(new { jsonrpc = "2.0", method, id = ++sequence, @params = parameters });
            await process.StandardInput.WriteLineAsync(line.AsMemory(), token);
            while (await process.StandardOutput.ReadLineAsync(token) is { } raw)
            {
                var response = JsonSerializer.Deserialize<JsonElement>(raw);
                if (!response.TryGetProperty("id", out var key) || key.GetInt32() != sequence) continue;
                if (response.TryGetProperty("error", out var error)) throw new InvalidOperationException(error.ToString());
                return response.GetProperty("result");
            }

            throw new EndOfStreamException();
        }
    }
}
