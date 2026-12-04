using System.Text.Json;
using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task PortableAndAuthoredHostsResumeThePinnedBranch(bool startPortable)
    {
        var compiled = CompileRestartGraph(TimeSpan.FromSeconds(3));
        var portable = ServiceCompiler.CompileJson(compiled.PortableJson).Service!;
        var replacement = CompileRestartGraph(TimeSpan.FromSeconds(9));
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

        await using (var wrong = await Fixture.StartAsync(service: replacement, providerSchema: schema))
        {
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

    private static CompiledService CompileRestartGraph(TimeSpan delay)
    {
        var service = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        service.Workflow("flow", 1, number)
            .Branch("choose", branch => branch.When("positive", "durable.positive", IsPositive, "positive").Otherwise("done"))
            .Dispatch("positive", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "deliver"))
            .Dispatch("deliver", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"), policy => policy.Retry(2, delay))
            .End("done");
        var result = ServiceCompiler.Compile(service.Build());
        return result.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
    }

    private static bool IsPositive(int value) => value > 0;
}
