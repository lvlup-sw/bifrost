// =============================================================================
// <copyright file="ApprovalResolutionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed class ApprovalResolutionTests
{
    [Test]
    public async Task ApprovalResolutionUsesOnlyDeclaredEdgesAndRejectsUnknownDecisions()
    {
        var approved = new EdgeDefinition(EdgeKind.Approved, "yes", "accept");
        var rejected = new EdgeDefinition(EdgeKind.Rejected, "no", "reject");
        var table = new WorkflowTransitionTable(new(new("flow", 1), "number", "review",
            [new("review", NodeKind.Approval, [rejected, approved], ApprovalGrant: "review")]));
        await Assert.That(ApprovalResolution.Resolve(table, "review", LocalApprovalDecision.Approved)).IsEqualTo(approved);
        await Assert.That(ApprovalResolution.Resolve(table, "review", LocalApprovalDecision.Rejected)).IsEqualTo(rejected);
        await Assert.That(ApprovalResolution.Resolve(table, "review", LocalApprovalDecision.TimedOut)).IsEqualTo(rejected);
        await Assert.That(() => ApprovalResolution.Resolve(table, "review", (LocalApprovalDecision)42)).Throws<InvalidOperationException>();
        await Assert.That(() => ApprovalResolution.Resolve(table, "missing", LocalApprovalDecision.TimedOut)).Throws<InvalidOperationException>();
    }

    [Test]
    [Arguments(0, 0L, JobRecovery.Idempotent, false)]
    [Arguments(1, 0L, JobRecovery.Reconcile, true)]
    [Arguments(2, 0L, JobRecovery.Reconcile, false)]
    [Arguments(2, 0L, JobRecovery.Idempotent, true)]
    [Arguments(32, 42949672940000L, JobRecovery.Idempotent, true)]
    [Arguments(33, 0L, JobRecovery.Idempotent, false)]
    [Arguments(int.MaxValue, 0L, JobRecovery.Idempotent, false)]
    [Arguments(1, -1L, JobRecovery.Idempotent, false)]
    [Arguments(2, 42949672940001L, JobRecovery.Idempotent, false)]
    public async Task RetryValidationPrecedesLoweringForDeclarationsAndImports(int attempts, long ticks, JobRecovery recovery, bool valid)
    {
        var service = Service.Create("legacy");
        var number = new Schema<int>("number");
        var job = service.Job("execute", 1, number, number).In(service.Pool("work")).Recovery(recovery).Handler("execute");
        service.Workflow("flow", 1, number)
            .Dispatch("send", job, d => d.Request("project", Project).Deadline("deadline", Deadline).OnSuccess("apply", Apply),
                policy => policy.CompensateJob("reverse", job, "undo", Undo));
        var graph = service.Build();
        var workflow = graph.Workflows.Single();
        var send = workflow.Nodes.Single();
        var compensation = send.Compensation ?? throw new InvalidOperationException("Expected non-null value.");
        var budget = new RetryPolicy(attempts, TimeSpan.FromTicks(ticks));
        var json = new JsonSerializerOptions(JsonSerializerDefaults.Web) { Converters = { new JsonStringEnumConverter() } };
        foreach (var node in new[]
        {
            send with { Retry = budget },
            send with { Compensation = compensation with { Dispatch = (compensation.Dispatch ?? throw new InvalidOperationException("Expected non-null value.")) with { Retry = budget } } },
        })
        {
            var declaration = graph with { Workflows = [workflow with { Nodes = [node] }] };
            var typed = ServiceCompiler.Compile(declaration);
            var portable = ServiceCompiler.CompileJson(JsonSerializer.Serialize(declaration, json));
            var key = new VersionedKey("legacy", 1);
            var host = Service.Create("host").Build() with { Imports = [new(key, typed.Service?.Digest ?? new string('a', 64))] };
            var imported = ServiceCompiler.Compile(host, new Dictionary<VersionedKey, ServiceDefinition> { [key] = declaration });
            foreach (var result in new[] { typed, portable, imported })
            {
                await ProcessResultAsync(valid, result);
            }

            if (valid)
            {
                await Assert.That(TestValue.Required(portable.Service).Digest).IsEqualTo(TestValue.Required(typed.Service).Digest);
            }
        }

        static async ValueTask ProcessResultAsync(bool valid, ServiceCompilation result)
        {
            await Assert.That(result.IsSuccess).IsEqualTo(valid).Because(string.Join(", ", result.Diagnostics));
            if (valid)
            {
                return;
            }

            await Assert.That(result.Service).IsNull();
            await Assert.That(result.Diagnostics.Any(error => error.Code == "BF103" && error.Path.EndsWith("/retry", StringComparison.Ordinal))).IsTrue();
        }
    }

    [Test]
    public async Task ReconciledStandaloneAttemptsStillRequireBoundedTimersAndAttempts()
    {
        var service = Service.Create("standalone");
        var number = new Schema<int>("number");
        service.Job("execute", 1, number, number).In(service.Pool("work")).Handler("execute")
            .Recovery(JobRecovery.Reconcile).RetryDurableStandaloneAttempts(32, TimeSpan.FromTicks(42949672940000L));
        var graph = service.Build();
        var result = ServiceCompiler.Compile(graph);
        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That((result.Service ?? throw new InvalidOperationException("Expected non-null value.")).Dispatcher.Jobs.Single().Recovery).IsEqualTo(JobRecovery.Reconcile);
        foreach (var policy in new[] { new RetryPolicy(33, TimeSpan.Zero), new RetryPolicy(2, TimeSpan.FromTicks(42949672940001L)) })
        {
            var invalid = graph with { Jobs = [graph.Jobs.Single() with { StandaloneRetry = policy }] };
            var refused = ServiceCompiler.Compile(invalid);
            await Assert.That(refused.Service).IsNull();
            await Assert.That(refused.Diagnostics.Single().Path).IsEqualTo("jobs/execute:1/standaloneRetry");
        }
    }

    private static int Project(int state) => state;

    private static DateTimeOffset Deadline(int _) => DateTimeOffset.UnixEpoch;

    private static int Apply(int _, int result) => result;

    private static int Undo(int state, CompensationContext _) => state;
}
