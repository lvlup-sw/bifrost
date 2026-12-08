// =============================================================================
// <copyright file="ServiceDeclarationTests.ContinuationBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string BoundCatalog = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using R = Bifrost.Services.Routes;

        [Service("bound"), IncludesWorkflow(typeof(ShippingRules.Ship))]
        public static partial class Shipping
        {
            public static Pool Pool { get; } = new("pool");
            public static Job<Parcel, Receipt> Send { get; } = new("send", 1, "parcel.request", "parcel.receipt")
                { Pool = Pool, HandlerKey = "send" };
        }

        public sealed record Parcel(string Id, int Weight, string? Tracking);

        public sealed record Receipt(string Tracking);

        internal static class ShippingRules
        {
            [Binding("ship.heavy")] private static bool Heavy(Parcel parcel) => parcel.Weight > 5;
            [Binding("ship.pause")] internal static TimeSpan Pause(Parcel parcel) => TimeSpan.FromSeconds(parcel.Weight);

        [Workflow("ship", 1, "parcel")]
        internal sealed class Ship : R.WorkflowDefinition<Parcel>
        {
            public override void Define(WorkflowRoute<Parcel> flow)
            {
                flow.StartWith(Decision).When("heavy", Heavy, Wait).Otherwise(Dispatch);
                flow.From(Wait).Then(Dispatch);
                flow.From(Dispatch).FinishWith(Done);
            }

            [Node("decide")] public Branch Decision { get; } = new();
            [Node("wait")] public Sleep<Parcel> Wait { get; } = new() { SelectDuration = Pause };
            [Node("send")] public Dispatch<Parcel, Parcel, Receipt> Dispatch { get; } = new()
            {
                Job = Shipping.Send, Request = Request, OperationKey = Operation, AdmissionDeadline = Deadline, OnSuccess = Record,
            };
            [Node("done")] public End<Parcel> Done { get; } = new();

            [Binding("ship.request")] private static Parcel Request(Parcel parcel) => parcel;
            [Binding("ship.operation")] private static OperationKey Operation(Parcel parcel) => new("ship:" + parcel.Id);
            [Binding("ship.deadline")] private static DateTimeOffset Deadline(Parcel parcel) => DateTimeOffset.UnixEpoch;
            [Binding("ship.record")] private static Parcel Record(Parcel parcel, Receipt receipt) => parcel with { Tracking = receipt.Tracking };
        }
        }
        """;

    /// <summary>The generated adapter invokes every declared coordinator binding and satisfies the activation manifest.</summary>
    /// <returns>A task that completes after invoking the generated bindings.</returns>
    [Test]
    public async Task GeneratedContinuationBindingsInvokeDeclaredMethodsAndMatchTheActivation()
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", BoundCatalog)], out var output);
        await Assert.That(run.Diagnostics).IsEmpty();
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var catalog = System.Reflection.Assembly.Load(stream.ToArray()).GetType("Shipping", throwOnError: true)!;
        var graph = (CompiledService)catalog.GetProperty("CompiledService")!.GetValue(null)!;
        var generated = catalog.Assembly.GetType("ShippingContinuationBindings", throwOnError: true)!;
        var bindings = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
        var required = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(binding => binding.Id, StringComparer.Ordinal);
        var parcel = JsonSerializer.SerializeToElement(new { id = "p1", weight = 7, tracking = (string?)null });

        await Assert.That(required.Keys.Order(StringComparer.Ordinal)).IsEquivalentTo(
            ["ship.deadline", "ship.heavy", "ship.operation", "ship.pause", "ship.record", "ship.request"]);
        await Assert.That(bindings.Invoke(required["ship.heavy"], [parcel]).GetBoolean()).IsTrue();
        await Assert.That(bindings.Invoke(required["ship.pause"], [parcel]).GetString()).IsEqualTo("00:00:07");
        await Assert.That(bindings.Invoke(required["ship.operation"], [parcel]).GetString()).IsEqualTo("ship:p1");
        await Assert.That(bindings.Invoke(required["ship.deadline"], [parcel]).GetDateTimeOffset()).IsEqualTo(DateTimeOffset.UnixEpoch);
        await Assert.That(bindings.Invoke(required["ship.request"], [parcel]).GetProperty("id").GetString()).IsEqualTo("p1");
        var recorded = bindings.Invoke(required["ship.record"], [parcel, JsonSerializer.SerializeToElement(new { tracking = "T-9" })]);
        await Assert.That(recorded.GetProperty("tracking").GetString()).IsEqualTo("T-9");
        await Assert.That(() => bindings.Invoke(new BindingReference("ship.unknown", ["parcel"], "parcel"), [parcel]))
            .Throws<InvalidOperationException>();
        await Assert.That(() => bindings.Invoke(required["ship.record"], [parcel])).Throws<ArgumentException>();

        const string digest = "0000000000000000000000000000000000000000000000000000000000000001";
        var activate = generated.GetMethod("Activate")!;
        var activated = (IActivatedContinuationBindings)activate.Invoke(bindings, [graph.Coordinator, digest])!;
        var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, digest, activated.Bindings, activated.Readers,
            graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest)),
            JsonSerializer.SerializeToElement(new { environment = "generated-bindings" }));
        var activation = new WorkflowActivation(manifest, graph.Coordinator, activated);
        await Assert.That(activation.Manifest.CoordinatorBindings.Length).IsEqualTo(required.Count);
    }
}
