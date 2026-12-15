using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task PortableAndAuthoredHostsResumeThePinnedBranch(bool startPortable)
    {
        var compiled = CompileRestartGraph(TimeSpan.FromSeconds(3));
        var portable = ServiceCompiler.CompileJson(compiled.PortableJson).Service!;
        var unsupported = JsonNode.Parse(compiled.PortableJson)!;
        unsupported["formatVersion"] = ServiceCompiler.FormatVersion + 1;
        await Assert.That(ServiceCompiler.CompileJson(unsupported.ToJsonString()).IsSuccess).IsFalse();
        var replacements = new[]
        {
            CompileRestartGraph(TimeSpan.FromSeconds(9)),
            CompileRestartGraph(TimeSpan.FromSeconds(3), inputSchema: "new.state"),
            CompileRestartGraph(TimeSpan.FromSeconds(3), deliveryNode: "rerouted"),
        };
        var schema = "restart" + Guid.NewGuid().ToString("N");
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        OutcomeNotification notice;
        WorkflowRunIdentity run;
        await using (var writer = await Fixture.StartAsync(service: startPortable ? portable : compiled, providerSchema: schema))
        {
            run = writer.NewRun();
            var first = (await writer.Coordinator.StartAsync(run, Json(3), Inputs(deadline)))!;
            await Assert.That(first.Node).IsEqualTo("positive");
            var receipt = (await writer.Dispatcher.AdmitAsync(new(first.Address))).Receipt!;
            var lease = (await writer.ClaimAsync(run.Tenant, receipt.WorkId))!;
            var committed = await writer.Writer.CompleteAsync(first.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(31)));
            notice = new(first.Address, receipt.WorkId, committed.Receipt!.Revision);
        }

        foreach (var incompatible in replacements)
        {
            await using var wrong = await Fixture.StartAsync(service: incompatible, providerSchema: schema);
            await Assert.ThrowsAsync<InvalidOperationException>(() => wrong.Coordinator.ResumeAsync(notice));
            await Assert.That(await wrong.CountIntentsAsync(run)).IsEqualTo(1L);
        }

        await using var reader = await Fixture.StartAsync(service: startPortable ? compiled : portable, providerSchema: schema);
        var next = (await reader.Coordinator.ResumeAsync(notice)).Mutation!.NextIntent!;
        await Assert.That(next.Node).IsEqualTo("deliver");
        await Assert.That(next.AuthoredRetry).IsEqualTo(compiled.Transitions.Single().Nodes["deliver"].Retry);
        await Assert.That(next.Run.GraphDigest).IsEqualTo(compiled.Digest);
        await Assert.That(next.AdmissionDeadline).IsEqualTo(deadline);
        using var payload = JsonDocument.Parse(next.InputBytes.AsMemory());
        await Assert.That(payload.RootElement.GetInt32()).IsEqualTo(31);
        await Assert.That((await reader.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await reader.CountIntentsAsync(run)).IsEqualTo(2L);
    }

    private static CompiledService CompileRestartGraph(TimeSpan delay, string inputSchema = Schema, string deliveryNode = "deliver")
    {
        var service = Service.Create("durable-proof");
        var number = new Schema<int>(inputSchema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Recovery(JobRecovery.Idempotent).Handler("durable.execute");
        service.Workflow("flow", 1, number)
            .Branch("choose", branch => branch.When("positive", "durable.positive", IsPositive, "positive").Otherwise("done"))
            .Dispatch("positive", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, deliveryNode))
            .Dispatch(deliveryNode, job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"), policy => policy.Retry(2, delay))
            .End("done");
        var result = ServiceCompiler.Compile(service.Build());
        return result.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
    }

    private static bool IsPositive(int value) => value > 0;
}
