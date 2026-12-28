// =============================================================================
// <copyright file="ActivationCatalogTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Nodes;
using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Bifrost.Generators.Services;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Compares generated activation declaration metadata across the C# and JSON inputs.</summary>
public sealed class ActivationCatalogTests
{
    private const string Declaration = """
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using R = Bifrost.Services.Routes;
        [Service("activation-fixture"), IncludesWorkflow(typeof(Choose)), IncludesWorkflow(typeof(Fan))]
        static partial class ActivationDeclaration
        {
            public static Pool Pool { get; } = new("pool");
            public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };
            public static Job<string, string> First { get; } = new("first", 1) { InputSchema = "request", ResultSchema = "result", Pool = Pool, Recovery = JobRecovery.Idempotent, HandlerKey = "handler-first" };
            public static Job<string, string> Second { get; } = new("second", 1) { InputSchema = "request", ResultSchema = "result", Pool = Pool, HandlerKey = "handler-second" };
        }

        [Workflow("choose", 1, "state")]
        sealed class Choose : R.WorkflowDefinition<string>
        {
            public override void Define(WorkflowRoute<string> flow)
            {
                flow.StartWith(Decision).When("first", FirstGuard, First).When("second", SecondGuard, Second).Otherwise(Done);
                flow.From(First).FinishWith(Done);
                flow.From(Second).FinishWith(Done);
            }
            [Node("choose")] public Branch Decision { get; } = new();
            [Node("issue-first")] public Dispatch<string, string, string> First { get; } = new()
            {
                Job = ActivationDeclaration.First, Request = FirstRequest, AdmissionDeadline = FirstDeadline, OnSuccess = FirstResult,
                Timeout = TimeSpan.FromSeconds(8), Retry = new(2, TimeSpan.FromSeconds(1)),
            };
            [Node("issue-second")] public Dispatch<string, string, string> Second { get; } = new()
            {
                Job = ActivationDeclaration.Second, Request = SecondRequest, AdmissionDeadline = SecondDeadline, OnSuccess = SecondResult,
            };
            [Node("done")] public End<string> Done { get; } = new();
            [Binding("guard-first")] static bool FirstGuard(string _) => true;
            [Binding("guard-second")] static bool SecondGuard(string _) => true;
            [Binding("request-first")] static string FirstRequest(string s) => s;
            [Binding("request-second")] static string SecondRequest(string s) => s;
            [Binding("deadline-first")] static DateTimeOffset FirstDeadline(string _) => DateTimeOffset.UnixEpoch;
            [Binding("deadline-second")] static DateTimeOffset SecondDeadline(string _) => DateTimeOffset.UnixEpoch;
            [Binding("result-first")] static string FirstResult(string s, string r) => s + r;
            [Binding("result-second")] static string SecondResult(string s, string r) => s + r;
        }

        [Workflow("fan", 1, "state")]
        sealed class Fan : R.WorkflowDefinition<string>
        {
            public override void Define(WorkflowRoute<string> flow)
            {
                flow.StartWith(Fork).ForkTo(Two, One);
                flow.From(One).Then(Join);
                flow.From(Two).Then(Join);
                flow.From(Join).WaitFor(Two, One).FinishWith(Done);
            }
            [Node("fork")] public Fork Fork { get; } = new();
            [Node("one")] public Step<string> One { get; } = new() { Run = ArmOne };
            [Node("two")] public Step<string> Two { get; } = new() { Run = ArmTwo };
            [Node("join")] public Join Join { get; } = new();
            [Node("done")] public End<string> Done { get; } = new();
            [Binding("arm-one")] internal static string ArmOne(string s) => s;
            [Binding("arm-two")] static string ArmTwo(string s) => s;
        }
        """;

    /// <summary>Normalizes omitted defaults and retains distinct generated jobs sharing a CLR request type and schema.</summary>
    /// <returns>A task that completes after checking the generated artifacts.</returns>
    [Test]
    public async Task WireAndCSharpAgreeOnDefaultsAndJobIdentity()
    {
        var typed = Bind(Declaration).Service!;
        var json = JsonNode.Parse(typed.PortableJson)!;
        var first = json["workflows"]![0]!["nodes"]!.AsArray().Single(node => node!["key"]!.GetValue<string>() == "issue-first")!;
        first["edges"] = new JsonArray(first["edges"]!.AsArray()
            .Where(edge => edge!["kind"]!.GetValue<string>() == "Success").Select(edge => edge!.DeepClone()).ToArray());
        var wire = ServiceCompiler.CompileJson(json.ToJsonString()).Service!;
        await Assert.That(wire.Digest).IsEqualTo(typed.Digest);

        foreach (var role in Enum.GetValues<ServiceRole>())
        {
            await ProcessRoleAsync(typed, wire, role);
        }

        static async ValueTask ProcessRoleAsync(CompiledService typed, CompiledService wire, ServiceRole role)
        {
            var artifact = typed.JobsFor(role);
            var wireJson = RoleArtifacts.Write(wire.JobsFor(role));
            await Assert.That(wireJson).IsEqualTo(RoleArtifacts.Write(artifact));
            var read = RoleArtifacts.ReadJobCatalog(wireJson, role, 1, wire.Digest);
            await Assert.That(read.Jobs.Select(job => job.Identity).Distinct().Count()).IsEqualTo(2);
            await Assert.That(read.Jobs.Select(job => job.InputSchema).Distinct().Single()).IsEqualTo("request");
            await Assert.That(read.NormalizationVersion).IsEqualTo(2);
            await Assert.That(read.AdmissionClock).IsEqualTo(DispatchClock.AdmissionStore);
            await Assert.That(read.AttemptClock).IsEqualTo(DispatchClock.ExecutionLease);
            await Assert.That(read.CoordinatorClock).IsEqualTo(DispatchClock.CoordinatorRecorded);
            await Assert.That(read.Jobs.All(job => job.AdmissionRetryOwner == DispatchRetryOwner.Dispatcher &&
                job.AttemptRetryOwner == DispatchRetryOwner.ExecutionStore &&
                job.DirectAdmissionDeadline == DispatchDeadlineSource.ProducerRequest)).IsTrue();
            if (role == ServiceRole.Coordinator)
            {
                var site = read.Jobs[0].WorkflowDispatches.Single();
                await Assert.That(site.AdmissionDeadlineBinding).IsEqualTo("deadline-first");
                await Assert.That(site.ExecutionTimeout!.Value).IsEqualTo(TimeSpan.FromSeconds(8));
                await Assert.That(site.Retry!.MaxAttempts).IsEqualTo(2);
                await Assert.That(site.Outcomes.Single(item => item.Outcome == EdgeKind.Failure).Behavior)
                    .IsEqualTo(DispatchOutcomeBehavior.Complete);
                await Assert.That(site.Outcomes.Single(item => item.Outcome == EdgeKind.ReviewRequired).Behavior)
                    .IsEqualTo(DispatchOutcomeBehavior.SuspendForReview);
            }
            else
            {
                await Assert.That(wireJson.Contains("deadline-first", StringComparison.Ordinal)).IsFalse();
                await Assert.That(read.Jobs.All(job => job.WorkflowDispatches.IsEmpty)).IsTrue();
            }

            await Assert.That(wireJson.Contains("handler-first", StringComparison.Ordinal)).IsFalse();
        }
    }

    /// <summary>Version-two joins and guard priority retain declared order and change graph identity when reordered.</summary>
    /// <returns>A task that completes after checking both normalization versions.</returns>
    [Test]
    public async Task PreservesPriorityAndKeepsRevisionOneDigests()
    {
        var typed = Bind(Declaration).Service!;
        var reordered = Bind(Declaration.Replace(
            """.When("first", FirstGuard, First).When("second", SecondGuard, Second)""",
            """.When("second", SecondGuard, Second).When("first", FirstGuard, First)""", StringComparison.Ordinal)).Service!;
        await Assert.That(reordered.Digest).IsNotEqualTo(typed.Digest);
        var select = typed.Transitions.Single(table => table.Key.Name == "choose").SelectBranch("choose", _ => true);
        var second = reordered.Transitions.Single(table => table.Key.Name == "choose").SelectBranch("choose", _ => true);
        await Assert.That(select.Target).IsEqualTo("issue-first");
        await Assert.That(second.Target).IsEqualTo("issue-second");
        var noGuard = typed.Transitions.Single(table => table.Key.Name == "choose").SelectBranch("choose", _ => false);
        var jsonSource = ServiceCompiler.CompileJson(typed.PortableJson).Service!;
        await Assert.That(jsonSource.Transitions.Single(table => table.Key.Name == "choose").SelectBranch("choose", _ => false).Target)
            .IsEqualTo(noGuard.Target);
        await Assert.That(typed.Transitions.Single(table => table.Key.Name == "fan").Nodes["join"].JoinSources[0]).IsEqualTo("two");

        var legacy = Bind(Declaration.Replace("NormalizationVersion = 2", string.Empty, StringComparison.Ordinal)).Service!;
        var explicitOne = Bind(Declaration.Replace("NormalizationVersion = 2", "NormalizationVersion = 1", StringComparison.Ordinal)).Service!;
        await Assert.That(legacy.Digest).IsEqualTo(explicitOne.Digest);
        await Assert.That(legacy.PortableJson.Contains("normalizationVersion", StringComparison.Ordinal)).IsFalse();
        await Assert.That(legacy.Transitions.Single(table => table.Key.Name == "fan").Nodes["join"].JoinSources[0]).IsEqualTo("one");
        await Assert.That(legacy.Digest).IsNotEqualTo(typed.Digest);
    }

    /// <summary>Reports the same invalid declaration in C# and JSON with source-specific coordinates.</summary>
    /// <returns>A task that completes after checking compiler and CI diagnostics.</returns>
    [Test]
    public async Task InvalidDeclarationsKeepDiagnosticParityAndRedactSourcePaths()
    {
        const string privateDirectory = "/credentials/personal";
        const string duplicate = """public static Pool Duplicate { get; } = new("pool");""";
        var source = Declaration.Replace("public static ServiceOptions", duplicate + "\n    public static ServiceOptions", StringComparison.Ordinal);
        var compilation = CreateCompilation(source);
        var original = compilation.SyntaxTrees.Single();
        compilation = compilation.ReplaceSyntaxTree(original, CSharpSyntaxTree.ParseText(
            await original.GetTextAsync(), path: privateDirectory + "/Declaration.cs"));
        var csharp = Bind(compilation);
        var typed = Bind(Declaration).Service!;
        var json = JsonNode.Parse(typed.PortableJson)!;
        var pools = json["pools"]!.AsArray();
        pools.Add(pools[0]!.DeepClone());
        var wire = ServiceCompiler.CompileJson(json.ToJsonString());
        var csharpError = csharp.Diagnostics.Single();
        var jsonError = wire.Diagnostics.Single();
        await Assert.That(csharpError with { Source = null }).IsEqualTo(jsonError with { Source = null });
        await Assert.That(csharpError.Source!.FileName).IsEqualTo("Declaration.cs");
        await Assert.That(csharpError.Source.Line!.Value).IsGreaterThan(5);
        await Assert.That(jsonError.Source!.JsonPointer).IsEqualTo("/pools/1");
        await Assert.That(csharpError.ToString().Contains(privateDirectory, StringComparison.Ordinal)).IsFalse();

        GeneratorDriver driver = CSharpGeneratorDriver.Create(new WorkflowIncrementalGenerator().AsSourceGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out _, out var diagnostics);
        var ciError = diagnostics.Single(diagnostic => diagnostic.Id == csharpError.Code);
        var lines = (await compilation.SyntaxTrees.Single().GetTextAsync()).Lines;
        var line = ciError.Location.GetLineSpan().StartLinePosition.Line;
        await Assert.That(lines[line].ToString().Trim()).IsEqualTo(duplicate);

        var malformed = ServiceCompiler.CompileJson("""{"unexpected-secret-property":"private-value"}""").Diagnostics.Single();
        await Assert.That(malformed.Source!.JsonPointer).IsEqualTo(string.Empty);
        await Assert.That(malformed.ToString().Contains("private-value", StringComparison.Ordinal)).IsFalse();
        await Assert.That(malformed.ToString().Contains("unexpected-secret-property", StringComparison.Ordinal)).IsFalse();

        pools.RemoveAt(1);
        pools[0]!["key"] = "https://private-value@example.test";
        var invalidName = ServiceCompiler.CompileJson(json.ToJsonString()).Diagnostics
            .Single(diagnostic => diagnostic.Code == "BF103" && diagnostic.Path.StartsWith("pools/", StringComparison.Ordinal));
        await Assert.That(invalidName.Source!.JsonPointer).IsEqualTo("/pools/0");
        await Assert.That(invalidName.ToString().Contains("private-value", StringComparison.Ordinal)).IsFalse();
    }

    // CreateCompilation prepends a global using to the declaration.
    /// <summary>Locates a conflicting portable schema signature in both declaration formats.</summary>
    /// <returns>A task that completes after checking signature diagnostic parity.</returns>
    [Test]
    public async Task IncompatibleBindingSignaturesLocateTheConflictingDeclaration()
    {
        var source = Declaration.Replace("IncludesWorkflow(typeof(Fan))", "IncludesWorkflow(typeof(Fan)), IncludesWorkflow(typeof(Other))", StringComparison.Ordinal) + """

            [Workflow("other", 1, "other-state")]
            sealed class Other : R.WorkflowDefinition<string>
            {
                public override void Define(WorkflowRoute<string> flow) => flow.StartWith(Entry).FinishWith(Done);
                [Node("other-entry")] public Step<string> Entry { get; } = new() { Run = OtherBinding };
                [Node("done")] public End<string> Done { get; } = new();
                [Binding("other-binding")] internal static string OtherBinding(string s) => s;
            }
            """;
        var valid = Bind(source);
        var json = JsonNode.Parse(valid.Service!.PortableJson)!;
        var conflicting = json["workflows"]![2]!["nodes"]![1]!["function"]!;
        conflicting["id"] = "arm-one";

        var csharpDiagnostic = Bind(source.Replace("Run = OtherBinding", "Run = Fan.ArmOne", StringComparison.Ordinal)).Diagnostics.Single();
        var wireDiagnostic = ServiceCompiler.CompileJson(json.ToJsonString()).Diagnostics.Single();
        await Assert.That(csharpDiagnostic with { Source = null }).IsEqualTo(wireDiagnostic with { Source = null });
        await Assert.That(csharpDiagnostic.Code).IsEqualTo("BF105");
        await Assert.That(csharpDiagnostic.Path).IsEqualTo("bindings/coordinator/arm-one");
        var sourceLine = csharpDiagnostic.Source!.Line!.Value;
        await Assert.That(source.Split('\n')[sourceLine - 2].Trim()).Contains("Run = OtherBinding");
        await Assert.That(wireDiagnostic.Source!.JsonPointer).IsEqualTo("/workflows/2/nodes/1/function");
    }

    /// <summary>Names incompatible role bindings at the second registration without leaking a source directory.</summary>
    /// <returns>A task that completes after checking the conflicting binding location.</returns>
    [Test]
    public async Task ReportsConflictingNamedBindingAtItsUse()
    {
        var source = Declaration.Replace("guard-second", "guard-first", StringComparison.Ordinal);
        var diagnostic = Bind(source).Diagnostics.Single();
        await Assert.That(diagnostic.Code).IsEqualTo("BF002");
        await Assert.That(diagnostic.Source!.Line!.Value).IsGreaterThan(10);
        await Assert.That(diagnostic.Message.Contains("guard-first", StringComparison.Ordinal)).IsFalse();
    }

    private static ServiceCompilation Bind(string source) => Bind(CreateCompilation(source));

    private static ServiceCompilation Bind(CSharpCompilation compilation)
    {
        var catalog = compilation.GetTypeByMetadataName("ActivationDeclaration")!;
        var interpreter = new DeclarationInterpreter(compilation, null, default);
        var includes = catalog.GetAttributes().Where(a => a.AttributeClass!.Name == "IncludesWorkflowAttribute").ToArray();
        try
        {
            var result = interpreter.CompileRoutes(catalog, includes, new Dictionary<VersionedKey, ServiceDefinition>());
            return result with { Diagnostics = [.. result.Diagnostics.Select(d => d with
            {
                Source = DeclarationInterpreter.Source(interpreter.Locate(d.Path) ?? catalog.Locations[0]),
            })] };
        }
        catch (DeclarationException error)
        {
            return new(null, [error.Diagnostic]);
        }
    }

    private static CSharpCompilation CreateCompilation(string source)
    {
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Append(typeof(Bifrost.Services.ServiceDefinition).Assembly.Location)
            .Distinct(StringComparer.Ordinal);
        return CSharpCompilation.Create(
            "Bifrost.ActivationFixture",
            [CSharpSyntaxTree.ParseText("global using System;\n" + source)],
            files.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }
}
