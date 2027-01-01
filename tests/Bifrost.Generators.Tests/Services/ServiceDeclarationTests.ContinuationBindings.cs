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
            public static Job<Parcel, Receipt> Send { get; } = new("send", 1)
                { InputSchema = "parcel.request", ResultSchema = "parcel.receipt", Pool = Pool, HandlerKey = "send" };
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

    /// <summary>Binding id order must not put a base pattern before a derived state in the materializer.</summary>
    [Test]
    public async Task TypedMaterializerSelectsTheMostSpecificState()
    {
        var catalog = BoundCatalog
            .Replace("sealed record Parcel", "record Parcel", StringComparison.Ordinal)
            .Replace("[Service(", "[IncludesWorkflow(typeof(ExpressFlow))] [Service(", StringComparison.Ordinal) + """

            public sealed record Express(string Id, int Weight, string? Tracking, string Label) : Parcel(Id, Weight, Tracking);

            [Workflow("express", 1, "express")]
            internal sealed class ExpressFlow : R.WorkflowDefinition<Express>
            {
                public override void Define(WorkflowRoute<Express> flow) => flow.StartWith(Priority).FinishWith(Done);

                [Node("priority")] public Step<Express> Priority { get; } = new() { Run = Keep };
                [Node("done")] public End<Express> Done { get; } = new();

                [Binding("ship.rush")] private static Express Keep(Express shipment) => shipment;
            }
            """;
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", catalog)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var assembly = System.Reflection.Assembly.Load(stream.ToArray());
        var generated = assembly.GetType("ShippingContinuationBindings", throwOnError: true)!;
        var bindings = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
        var reference = new BindingReference("ship.rush", ["express"], "express");
        var state = WorkflowStateValue.FromJson(JsonSerializer.SerializeToElement(new { id = "p1", weight = 1, label = "rush" }));
        var next = bindings.InvokeStateStep(reference, in state);
        await Assert.That(next.HasJson).IsFalse();
        await Assert.That(bindings.MaterializeState(in next).GetProperty("label").GetString()).IsEqualTo("rush");
    }

    /// <summary>The generated adapter invokes every declared coordinator binding and satisfies the activation manifest.</summary>
    /// <returns>A task that completes after invoking the generated bindings.</returns>
    [Test]
    public async Task GeneratedContinuationBindingsInvokeDeclaredMethodsAndMatchTheActivation()
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", BoundCatalog)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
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

    /// <summary>A binding the generator cannot call is reported instead of being skipped silently.</summary>
    /// <returns>A task that completes after checking the diagnostic.</returns>
    [Test]
    public async Task UncallableBindingReportsWhyTheAdapterWasNotGenerated()
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shipping.cs", GenericBindingCatalog)], out _);
        var diagnostic = run.Diagnostics.ExceptReviewReducers().Single();

        await Assert.That(diagnostic.Id).IsEqualTo("BF111");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Warning);
        await Assert.That(diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("'ship.heavy' (it is generic)").And.Contains("partial class ShippingContinuationBindings");
        await Assert.That(run.GeneratedTrees.Any(tree => Path.GetFileName(tree.FilePath).StartsWith("BifrostBindings_", StringComparison.Ordinal)))
            .IsFalse();
    }

    /// <summary>A partial declaration of the adapter supplies only the bindings the generator cannot call.</summary>
    /// <returns>A task that completes after invoking the completed adapter.</returns>
    [Test]
    public async Task PartialAdapterImplementsOnlyTheUncallableBindings()
    {
        const string Completion = """
            using System;
            using System.Text.Json;
            using Bifrost.Services;

            public sealed partial class ShippingContinuationBindings
            {
                private partial JsonElement InvokeShipHeavy(BindingReference binding, ReadOnlySpan<JsonElement> arguments) =>
                    JsonSerializer.SerializeToElement(arguments[0].GetProperty("weight").GetInt32() > 5);
            }
            """;
        var run = GenerateWithOutput(new RoleOptions("Coordinator"),
            [("Shipping.cs", GenericBindingCatalog), ("ShippingContinuationBindings.cs", Completion)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var catalog = System.Reflection.Assembly.Load(stream.ToArray()).GetType("Shipping", throwOnError: true)!;
        var graph = (CompiledService)catalog.GetProperty("CompiledService")!.GetValue(null)!;
        var generated = catalog.Assembly.GetType("ShippingContinuationBindings", throwOnError: true)!;
        var bindings = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
        var required = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(binding => binding.Id, StringComparer.Ordinal);
        var parcel = JsonSerializer.SerializeToElement(new { id = "p1", weight = 7, tracking = (string?)null });

        await Assert.That(bindings.Invoke(required["ship.heavy"], [parcel]).GetBoolean()).IsTrue();
        await Assert.That(bindings.Invoke(required["ship.pause"], [parcel]).GetString()).IsEqualTo("00:00:07");
        await Assert.That(() => bindings.Invoke(required["ship.heavy"], [])).Throws<ArgumentException>();
        const string digest = "0000000000000000000000000000000000000000000000000000000000000001";
        var activated = (IActivatedContinuationBindings)generated.GetMethod("Activate")!.Invoke(bindings, [graph.Coordinator, digest])!;
        await Assert.That(activated.Bindings.Select(component => component.Name)).IsEquivalentTo(required.Keys);
    }

    /// <summary>Cached type-info slots tolerate partial serializer contexts, round-trip scalars, and emit zero-allocation boolean flags.</summary>
    /// <returns>A task that completes after verifying scalar, cached, and partial-context behavior.</returns>
    [Test]
    public async Task GeneratedBindingsCacheTypeInfoSupportPartialContextsAndZeroAllocFlags()
    {
        const string PartialContextCatalog = """
            #nullable enable
            using System;
            using System.Text.Json;
            using System.Text.Json.Serialization.Metadata;
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            using R = Bifrost.Services.Routes;

            [Service("partial-ctx"), IncludesWorkflow(typeof(PartialFlow)), IncludesWorkflow(typeof(ScalarFlow))]
            public static partial class PartialCatalog
            {
                public static Pool Pool { get; } = new("pool");
                public static Job<Parcel, Receipt> Send { get; } = new("send", 1)
                    { InputSchema = "parcel.request", ResultSchema = "parcel.receipt", Pool = Pool, HandlerKey = "send" };

                public static int ResolverLookups => PartialResolver.Lookups;

                public static JsonSerializerOptions CreatePartialOptions()
                {
                    PartialResolver.Lookups = 0;
                    var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
                    {
                        TypeInfoResolver = new PartialResolver(),
                    };
                    options.MakeReadOnly();
                    return options;
                }

                private sealed class PartialResolver : IJsonTypeInfoResolver
                {
                    public static int Lookups;
                    private readonly DefaultJsonTypeInfoResolver inner = new();

                    public JsonTypeInfo? GetTypeInfo(Type type, JsonSerializerOptions options)
                    {
                        System.Threading.Interlocked.Increment(ref Lookups);
                        return type == typeof(DispatchFailure) ? null : this.inner.GetTypeInfo(type, options);
                    }
                }
            }

            public sealed record Parcel(string Id, int Weight, string? Note);
            public sealed record Receipt(string Tracking);

            [Workflow("ship", 1, "parcel")]
            internal sealed class PartialFlow : R.WorkflowDefinition<Parcel>
            {
                public override void Define(WorkflowRoute<Parcel> flow)
                {
                    flow.StartWith(Decision).When("heavy", Heavy, Dispatch).Otherwise(Done);
                    flow.From(Dispatch).IfFailed(Done).FinishWith(Done);
                }

                [Node("decide")] public Branch Decision { get; } = new();
                [Node("send")] public Dispatch<Parcel, Parcel, Receipt> Dispatch { get; } = new()
                {
                    Job = PartialCatalog.Send,
                    Request = Request,
                    OperationKey = Operation,
                    AdmissionDeadline = Deadline,
                    OnSuccess = Record,
                    OnFailure = Failed,
                };
                [Node("done")] public End<Parcel> Done { get; } = new();

                [Binding("ship.heavy")] private static bool Heavy(Parcel parcel) => parcel.Weight > 5;
                [Binding("ship.request")] private static Parcel Request(Parcel parcel) => parcel;
                [Binding("ship.operation")] private static OperationKey Operation(Parcel parcel) => new("ship:" + parcel.Id);
                [Binding("ship.deadline")] private static DateTimeOffset Deadline(Parcel parcel) => DateTimeOffset.UnixEpoch;
                [Binding("ship.record")] private static Parcel Record(Parcel parcel, Receipt receipt) => parcel with { Note = receipt.Tracking };
                [Binding("ship.failed")] private static Parcel Failed(Parcel parcel, DispatchFailure failure) => parcel with { Note = failure.Code };
            }

            [Workflow("scalar", 1, "integer")]
            internal sealed class ScalarFlow : R.WorkflowDefinition<int>
            {
                public override void Define(WorkflowRoute<int> flow)
                {
                    flow.StartWith(Check).When("heavy-int", HeavyScalar, Bump).Otherwise(Done);
                    flow.From(Bump).FinishWith(Done);
                }

                [Node("check")] public Branch Check { get; } = new();
                [Node("bump")] public Step<int> Bump { get; } = new() { Run = BumpWeight };
                [Node("done")] public End<int> Done { get; } = new();

                [Binding("ship.heavy.scalar")] private static bool HeavyScalar(int weight) => weight > 5;
                [Binding("ship.bump")] private static int BumpWeight(int weight) => weight * 10;
            }
            """;

        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("PartialCatalog.cs", PartialContextCatalog)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();

        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));

        var assembly = System.Reflection.Assembly.Load(stream.ToArray());
        var catalogType = assembly.GetType("PartialCatalog", throwOnError: true)!;
        var lookupsProp = catalogType.GetProperty("ResolverLookups")!;
        var partialOptions = (JsonSerializerOptions)catalogType.GetMethod("CreatePartialOptions")!.Invoke(null, null)!;

        var generated = assembly.GetType("PartialCatalogContinuationBindings", throwOnError: true)!;
        var bindings = (IContinuationBindings)Activator.CreateInstance(generated, partialOptions)!;
        await Assert.That(lookupsProp.GetValue(null)).IsEqualTo(0);

        var heavyRef = new BindingReference("ship.heavy", ["parcel"], PlatformSchemas.Boolean);
        var heavyScalarRef = new BindingReference("ship.heavy.scalar", ["integer"], PlatformSchemas.Boolean);
        var operationRef = new BindingReference("ship.operation", ["parcel"], "string");
        var bumpRef = new BindingReference("ship.bump", ["integer"], "integer");
        var deadlineRef = new BindingReference("ship.deadline", ["parcel"], PlatformSchemas.Instant);
        var failedRef = new BindingReference("ship.failed", ["parcel", "failure"], "parcel");

        var parcelHeavy = JsonSerializer.SerializeToElement(new { id = "p1", weight = 8, note = (string?)null });
        var parcelLight = JsonSerializer.SerializeToElement(new { id = "p2", weight = 2, note = "fragile" });
        JsonElement[] heavyArgs = [parcelHeavy];
        JsonElement[] lightArgs = [parcelLight];
        JsonElement[] scalarTrueArgs = [JsonSerializer.SerializeToElement(8)];
        JsonElement[] scalarFalseArgs = [JsonSerializer.SerializeToElement(2)];

        await Assert.That(bindings.Invoke(heavyRef, heavyArgs).GetBoolean()).IsTrue();
        await Assert.That(bindings.Invoke(heavyRef, lightArgs).GetBoolean()).IsFalse();
        await Assert.That(bindings.Invoke(heavyScalarRef, scalarTrueArgs).GetBoolean()).IsTrue();
        await Assert.That(bindings.Invoke(heavyScalarRef, scalarFalseArgs).GetBoolean()).IsFalse();

        var warmLookups = lookupsProp.GetValue(null);
        long before = GC.GetAllocatedBytesForCurrentThread();
        var trueSecond = bindings.Invoke(heavyScalarRef, scalarTrueArgs);
        var falseSecond = bindings.Invoke(heavyScalarRef, scalarFalseArgs);
        long after = GC.GetAllocatedBytesForCurrentThread();
        await Assert.That(trueSecond.GetBoolean()).IsTrue();
        await Assert.That(falseSecond.GetBoolean()).IsFalse();
        await Assert.That(after - before).IsEqualTo(0L);

        await Assert.That(bindings.Invoke(operationRef, heavyArgs).GetString()).IsEqualTo("ship:p1");
        await Assert.That(bindings.Invoke(bumpRef, scalarTrueArgs).GetInt64()).IsEqualTo(80L);
        await Assert.That(bindings.Invoke(deadlineRef, heavyArgs).GetDateTimeOffset()).IsEqualTo(DateTimeOffset.UnixEpoch);
        await Assert.That(lookupsProp.GetValue(null)).IsEqualTo(warmLookups);

        var failureJson = JsonSerializer.SerializeToElement(new { code = "boom" });
        await Assert.That(() => bindings.Invoke(failedRef, [parcelHeavy, failureJson])).Throws<NotSupportedException>();
    }

    private static string GenericBindingCatalog => BoundCatalog
        .Replace("private static bool Heavy(Parcel parcel) => parcel.Weight > 5;",
            "private static bool Heavy<T>(T parcel) where T : notnull => parcel is Parcel { Weight: > 5 };", StringComparison.Ordinal)
        .Replace("When(\"heavy\", Heavy, Wait)", "When(\"heavy\", Heavy<Parcel>, Wait)", StringComparison.Ordinal);
}
