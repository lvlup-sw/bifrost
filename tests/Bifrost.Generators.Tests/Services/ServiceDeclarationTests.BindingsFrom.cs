// =============================================================================
// <copyright file="ServiceDeclarationTests.BindingsFrom.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string SharedRulesLibrary = """
        using System;
        using Bifrost.Services.Routes;

        namespace Shared;

        public sealed record Parcel(string Id, int Weight, string? Tracking);

        public sealed record Receipt(string Tracking);

        public static class SharedRules
        {
            [Binding("ship.heavy")] public static bool Heavy(Parcel parcel) => parcel.Weight > 5;
        }
        """;

    private const string SharedRulesCatalog = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using Shared;
        using R = Bifrost.Services.Routes;

        [Service("shared-bound"), IncludesWorkflow(typeof(Ship))]
        ATTRIBUTE
        public static partial class Shipping
        {
            public static Pool Pool { get; } = new("pool");
            public static Job<Parcel, Receipt> Send { get; } = new("send", 1)
                { InputSchema = "parcel.request", ResultSchema = "parcel.receipt", Pool = Pool, HandlerKey = "send" };
        }

        [Workflow("ship", 1, "parcel")]
        internal sealed class Ship : R.WorkflowDefinition<Parcel>
        {
            public override void Define(WorkflowRoute<Parcel> flow)
            {
                flow.StartWith(Decision).When("heavy", SharedRules.Heavy, Dispatch).Otherwise(Done);
                flow.From(Dispatch).FinishWith(Done);
            }

            [Node("decide")] public Branch Decision { get; } = new();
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
        """;

    /// <summary>A binding in another assembly is refused unless the catalog names its type.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task BindingFromAnotherAssemblyRequiresTheCatalogToNameItsType()
    {
        var library = EmitLibrary(SharedRulesLibrary, out _);
        var run = GenerateWithReference(library, SharedRulesCatalog.Replace("ATTRIBUTE", string.Empty, StringComparison.Ordinal), out _);

        var diagnostic = run.Diagnostics.ExceptReviewReducers().Single();
        await Assert.That(diagnostic.Id).IsEqualTo("BF002");
        await Assert.That(diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("explicitly allowed binding assembly");
    }

    /// <summary>A catalog that names the binding type gets a generated adapter that calls the other assembly's method.</summary>
    /// <returns>A task that completes after invoking the generated binding.</returns>
    [Test]
    public async Task NamedBindingTypeFromAnotherAssemblyIsCalledByTheGeneratedBindings()
    {
        var library = EmitLibrary(SharedRulesLibrary, out var image);
        var run = GenerateWithReference(library,
            SharedRulesCatalog.Replace("ATTRIBUTE", "[BindingsFrom(typeof(SharedRules))]", StringComparison.Ordinal), out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();

        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var context = new System.Runtime.Loader.AssemblyLoadContext("bindings-from", isCollectible: true);
        try
        {
            context.LoadFromStream(new MemoryStream(image));
            var catalog = context.LoadFromStream(new MemoryStream(stream.ToArray())).GetType("Shipping", throwOnError: true)!;
            var graph = (CompiledService)catalog.GetProperty("CompiledService")!.GetValue(null)!;
            var generated = catalog.Assembly.GetType("ShippingContinuationBindings", throwOnError: true)!;
            var bindings = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
            var heavy = RoleArtifacts.Requirements(graph.Coordinator).Bindings.Single(binding => binding.Id == "ship.heavy");

            await Assert.That(bindings.Invoke(heavy, [JsonSerializer.SerializeToElement(new { id = "p1", weight = 9 })]).GetBoolean()).IsTrue();
            await Assert.That(bindings.Invoke(heavy, [JsonSerializer.SerializeToElement(new { id = "p2", weight = 1 })]).GetBoolean()).IsFalse();
        }
        finally
        {
            context.Unload();
        }
    }

    private static MetadataReference EmitLibrary(string source, out byte[] image)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var library = CSharpCompilation.Create("Shared.Bindings", [CSharpSyntaxTree.ParseText(source, parse, "SharedRules.cs")],
            PlatformReferences(), new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var stream = new MemoryStream();
        var emitted = library.Emit(stream);
        if (!emitted.Success)
        {
            throw new InvalidOperationException(string.Join("\n", emitted.Diagnostics));
        }

        image = stream.ToArray();
        return MetadataReference.CreateFromImage(image);
    }

    private static GeneratorDriverRunResult GenerateWithReference(MetadataReference library, string source, out Compilation output)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var compilation = CSharpCompilation.Create("Bifrost.ServiceFixture", [CSharpSyntaxTree.ParseText(source, parse, "Shipping.cs")],
            PlatformReferences().Append(library), new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        return CSharpGeneratorDriver.Create([new WorkflowIncrementalGenerator().AsSourceGenerator()], [], parse, new RoleOptions("Coordinator"))
            .RunGeneratorsAndUpdateCompilation(compilation, out output, out _).GetRunResult();
    }

    private static IEnumerable<MetadataReference> PlatformReferences() =>
        ((string)(AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? throw new InvalidOperationException("Expected non-null value."))).Split(Path.PathSeparator)
            .Append(typeof(ServiceDefinition).Assembly.Location)
            .Append(typeof(Bifrost.Ontology.DomainOntology).Assembly.Location)
            .Distinct(StringComparer.Ordinal)
            .Select(path => MetadataReference.CreateFromFile(path));
}
