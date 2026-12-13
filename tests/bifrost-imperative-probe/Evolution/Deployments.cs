using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class ReplacementReaders(FixtureBindings original) : IActivatedContinuationBindings
    {
        public string ArtifactDigest => original.ArtifactDigest;
        public ImmutableArray<ActivationComponent> Bindings => original.Bindings;
        public ImmutableArray<ActivationComponent> Readers { get; } = [.. original.Readers.Select(reader =>
            reader.Name == "reminder.receipt.v1" ? reader with { Digest = Digest("other-reader") } : reader)];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            throw new InvalidOperationException("A mismatched reader must never execute.");
    }

    private static CompiledService UpgradedReminder(bool method)
    {
        var portable = JsonNode.Parse(InvoiceGraph(method).PortableJson)!;
        var workflow = portable["workflows"]![0]!;
        workflow["key"]!["version"] = 2;
        var wait = workflow["nodes"]!.AsArray().Single(n => n!["key"]!.GetValue<string>() == "payment")!;
        wait["timeout"] = "5.00:00:00";
        return ServiceCompiler.CompileJson(portable.ToJsonString()).Service!;
    }

    private static Task<Fixture> OpenUpgradeAsync(bool method, string schema, CompiledService graph,
        ObservedBindings next, WorkflowActivation? retained = null) =>
        Fixture.StartAsync(service: graph, providerSchema: schema, effects: true, retained: retained,
            retainedService: retained == null ? null : InvoiceGraph(method),
            coordinatorArtifact: Digest(method ? "method-v2" : "plan-v2"),
            customBindings: (binding, args, _) =>
            {
                var result = next.Invoke(binding, args);
                return binding.Id == "invoice.overdue"
                    ? Probe.Json(result.Deserialize(Probe.Metadata<Invoice>())! with { Status = "escalated" })
                    : result;
            },
            configureProducer: services => services.AddWorkflowHistory(),
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(new ProbeReader()));

    private static WorkflowActivation Deployment(Fixture host)
    {
        using var scope = host.OpenEffectScope();
        return scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
    }

    private static async Task<(DurableSignalTimeout Wake, WorkflowRunDocument Run)> AwaitReminderPaymentAsync(
        Fixture host, int version, int paymentDays)
    {
        var request = host.NewRun(Probe.Tenant) with { Workflow = new("reminder", version) };
        await host.Coordinator.StartAsync(request, Probe.Json(Probe.Issued),
            WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline)));
        var run = (await host.ReadRunAsync(request))!.Run;
        var intent = await WakeReminderAsync(host, run);
        var work = (await host.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        await CompleteReminderAsync(host, intent, work, injectFault: false);
        var waiting = (await host.ReadRunAsync(run))!;
        var ticket = (await ReadSignalCursorAsync(host, waiting.CursorId!.Value))!;
        await Assert.That(waiting.NextNode).IsEqualTo("payment");
        await Assert.That(waiting.State.GetProperty("receipt").Deserialize(Probe.Metadata<Receipt>())).IsEqualTo(Probe.Sent);
        await Assert.That(ticket.Deadline - ticket.OpenedAt).IsEqualTo(TimeSpan.FromDays(paymentDays));
        await StoreDocumentAsync(host, ticket with { Deadline = ticket.OpenedAt.AddSeconds(-1) });
        return (new(run, ticket.Id, ticket.WakeToken!.Value), waiting);
    }
}
