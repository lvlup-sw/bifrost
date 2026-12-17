using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [ProducerTests.RequiresBroker]
    public async Task DeadLetterLinksToRun()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        await using var fixture = await Fixture.StartAsync(terminalFirst: true, allocationLimits: new() { Pool = 3, PerTenant = 3 });
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var unrelated = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(7), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
        var independent = (await fixture.Dispatcher.AdmitAsync(new(unrelated.Address))).Receipt!;
        var factory = new ConnectionFactory { Uri = new Uri(Environment.GetEnvironmentVariable("BIFROST_RABBITMQ_TEST_URI")!) };
        await using var connection = await factory.CreateConnectionAsync(ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);
        var dead = (await channel.QueueDeclareAsync(string.Empty, false, true, true, cancellationToken: ct)).QueueName;
        var queue = (await channel.QueueDeclareAsync(string.Empty, false, true, true, new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = string.Empty,
            ["x-dead-letter-routing-key"] = dead,
        }, cancellationToken: ct)).QueueName;
        var properties = new BasicProperties { MessageId = receipt.WorkId.ToString("N"), CorrelationId = "1" };
        await channel.BasicPublishAsync(string.Empty, queue, true, properties, JsonSerializer.SerializeToUtf8Bytes(intent.Address), ct);
        var incoming = await ReadAsync(queue);
        await channel.BasicRejectAsync(incoming.DeliveryTag, false, ct);
        var notice = await ReadAsync(dead);
        await Assert.That(notice.BasicProperties.Headers!.ContainsKey("x-death")).IsTrue();
        var address = JsonSerializer.Deserialize<DispatchAddress>(notice.Body.Span)!;
        var work = Guid.ParseExact(notice.BasicProperties.MessageId!, "N");
        var revision = long.Parse(notice.BasicProperties.CorrelationId!, System.Globalization.CultureInfo.InvariantCulture);
        var actor = new RemoteJobPrincipal { ActorId = "operator", TenantId = run.Tenant };
        var control = new WorkflowRecoveryControl(fixture.Services.GetRequiredService<WorkflowTransactions>(), new RecoveryAccess());
        await Assert.That(await control.ReportDeadLetterAsync(actor, unrelated.Address, work, revision, ct)).IsNull();
        var decisions = await Task.WhenAll(Enumerable.Range(0, 3).Select(_ =>
            control.ReportDeadLetterAsync(actor, address, work, revision, ct)));
        var held = decisions[0]!;
        await Assert.That(held.Change.Pause).IsTrue();
        await Assert.That(decisions.All(d => d == held)).IsTrue();
        await channel.BasicAckAsync(notice.DeliveryTag, false, ct);
        await Assert.That(await fixture.ClaimAsync(run.Tenant, work)).IsNull();
        await Assert.That(await fixture.ClaimAsync(run.Tenant, independent.WorkId)).IsNotNull();
        await Assert.That((await fixture.ReadVisitAsync(unrelated.InvocationId))!.RecoveryDecisions.IsDefaultOrEmpty).IsTrue();
        var resume = new WorkflowRecoveryChange(address, work, Guid.NewGuid(), held.Revision, false, "Destination repaired.");
        await Assert.That(await control.ChangeAsync(actor with { TenantId = "other" }, resume, ct)).IsNull();
        var released = await control.ChangeAsync(actor, resume, ct);
        await Assert.That(released).IsNotNull();
        await Assert.That(await control.ChangeAsync(actor, resume, ct)).IsEqualTo(released);
        await Assert.That(await control.ReportDeadLetterAsync(actor, address, work, revision, ct)).IsEqualTo(held);
        var owner = (await fixture.ClaimAsync(run.Tenant, work))!;
        var completed = await fixture.Writer.CompleteAsync(address, work, owner.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(8)), ct);
        await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
        await fixture.Coordinator.ResumeAsync(new(address, work, 1), cancellationToken: ct);
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.RecoveryDecisions.Length).IsEqualTo(2);

        async Task<BasicGetResult> ReadAsync(string source)
        {
            while (true)
            {
                if (await channel.BasicGetAsync(source, false, ct) is { } next) return next;
                await Task.Delay(15, ct);
            }
        }
    }
}
