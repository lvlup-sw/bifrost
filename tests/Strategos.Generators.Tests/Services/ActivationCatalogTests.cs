// =============================================================================
// <copyright file="ActivationCatalogTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Nodes;
using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;
using Strategos.Generators.Services;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Strategos.Generators.Tests.Services;

/// <summary>Compares generated activation declaration metadata across the C# and JSON inputs.</summary>
public sealed class ActivationCatalogTests
{
    private const string Declaration = """
        using Strategos.Services;
        [Service("activation-fixture")]
        static class ActivationDeclaration
        {
            internal static void Define(ServiceBuilder service)
            {
                service.NormalizeWith(2);
                var pool = service.Pool("pool");
                var first = service.Job("first", 1, new Schema<string>("request"), new Schema<string>("result"))
                    .In(pool).Handler("handler-first");
                var second = service.Job("second", 1, new Schema<string>("request"), new Schema<string>("result"))
                    .In(pool).Handler("handler-second");
                var workflow = service.Workflow("choose", 1, new Schema<string>("state"));
                workflow.Branch("choose", p => p.When("first", "guard-first", Guard, "issue-first")
                    .When("second", "guard-second", Guard, "issue-second").Otherwise("done"));
                workflow.Dispatch("issue-first", first, p => p.Request("request-first", Identity)
                    .Deadline("deadline-first", Deadline).OnSuccess("result-first", Result, "done"),
                    p => p.Timeout(TimeSpan.FromSeconds(8)).Retry(2, TimeSpan.FromSeconds(1)));
                workflow.Dispatch("issue-second", second, p => p.Request("request-second", Identity)
                    .Deadline("deadline-second", Deadline).OnSuccess("result-second", Result, "done"));
                workflow.End("done");

                var fan = service.Workflow("fan", 1, new Schema<string>("state"));
                fan.Fork("fork", "two", "one");
                fan.Step("one", "arm-one", Identity, "join");
                fan.Step("two", "arm-two", Identity, "join");
                fan.Join("join", "done", "two", "one");
                fan.End("done");
            }

            private static bool Guard(string _) => true;
            private static string Identity(string input) => input;
            private static DateTimeOffset Deadline(string _) => DateTimeOffset.UnixEpoch;
            private static string Result(string state, string result) => state + result;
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
            """p.When("first", "guard-first", Guard, "issue-first")""",
            """p.When("second", "guard-second", Guard, "issue-second")""", StringComparison.Ordinal).Replace(
            """.When("second", "guard-second", Guard, "issue-second").Otherwise""",
            """.When("first", "guard-first", Guard, "issue-first").Otherwise""", StringComparison.Ordinal)).Service!;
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

        var legacy = Bind(Declaration.Replace("service.NormalizeWith(2);", string.Empty, StringComparison.Ordinal)).Service!;
        var explicitOne = Bind(Declaration.Replace("NormalizeWith(2)", "NormalizeWith(1)", StringComparison.Ordinal)).Service!;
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
        var source = Declaration.Replace("var pool = service.Pool(\"pool\");",
            "var pool = service.Pool(\"pool\");\n        service.Pool(\"pool\");", StringComparison.Ordinal);
        var compilation = CreateCompilation(source);
        var original = compilation.SyntaxTrees.Single();
        compilation = compilation.ReplaceSyntaxTree(original, CSharpSyntaxTree.ParseText(
            await original.GetTextAsync(), path: privateDirectory + "/Declaration.cs"));
        var declaration = compilation.GetTypeByMetadataName("ActivationDeclaration")!.GetMembers("Define").OfType<IMethodSymbol>().Single();
        var csharp = SemanticDeclarationBinder.Compile(compilation, declaration);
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
        await Assert.That(lines[line].ToString().Trim()).IsEqualTo("service.Pool(\"pool\");");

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

    /// <summary>Locates a conflicting portable schema signature in both declaration formats.</summary>
    /// <returns>A task that completes after checking signature diagnostic parity.</returns>
    [Test]
    public async Task IncompatibleBindingSignaturesLocateTheConflictingDeclaration()
    {
        var source = Declaration.Replace("""fan.End("done");""", """
                fan.End("done");
                var other = service.Workflow("other", 1, new Schema<string>("other-state"));
                other.Step("other-entry", "other-binding", Identity, "done");
                other.End("done");
                """, StringComparison.Ordinal);
        var valid = Bind(source);
        var json = JsonNode.Parse(valid.Service!.PortableJson)!;
        var conflicting = json["workflows"]![2]!["nodes"]![1]!["function"]!;
        conflicting["id"] = "arm-one";

        var csharpDiagnostic = Bind(source.Replace("other-binding", "arm-one", StringComparison.Ordinal)).Diagnostics.Single();
        var wireDiagnostic = ServiceCompiler.CompileJson(json.ToJsonString()).Diagnostics.Single();
        await Assert.That(csharpDiagnostic with { Source = null }).IsEqualTo(wireDiagnostic with { Source = null });
        await Assert.That(csharpDiagnostic.Code).IsEqualTo("BF105");
        await Assert.That(csharpDiagnostic.Path).IsEqualTo("bindings/coordinator/arm-one");
        var sourceLine = csharpDiagnostic.Source!.Line!.Value;
        // CreateCompilation prepends a global using to the declaration.
        await Assert.That(source.Split('\n')[sourceLine - 2].Trim()).StartsWith("other.Step");
        await Assert.That(wireDiagnostic.Source!.JsonPointer).IsEqualTo("/workflows/2/nodes/1/function");
    }

    /// <summary>Names incompatible role bindings at the second registration without leaking a source directory.</summary>
    /// <returns>A task that completes after checking the conflicting binding location.</returns>
    [Test]
    public async Task ReportsConflictingNamedBindingAtItsUse()
    {
        var source = Declaration.Replace("guard-second", "guard-first", StringComparison.Ordinal)
            .Replace("""Guard, "issue-second" """.TrimEnd(), """Other, "issue-second" """.TrimEnd(), StringComparison.Ordinal)
            .Replace("private static bool Guard", "private static bool Other(string _) => false;\n    private static bool Guard", StringComparison.Ordinal);
        var diagnostic = Bind(source).Diagnostics.Single();
        await Assert.That(diagnostic.Code).IsEqualTo("BF002");
        await Assert.That(diagnostic.Source!.Line!.Value).IsGreaterThan(10);
        await Assert.That(diagnostic.Message.Contains("guard-first", StringComparison.Ordinal)).IsFalse();
    }

    private static ServiceCompilation Bind(string source)
    {
        var compilation = CreateCompilation(source);
        var declaration = compilation.GetTypeByMetadataName("ActivationDeclaration")!.GetMembers("Define").OfType<IMethodSymbol>().Single();
        return SemanticDeclarationBinder.Compile(compilation, declaration);
    }

    private static CSharpCompilation CreateCompilation(string source)
    {
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Append(typeof(Strategos.Builders.Service).Assembly.Location)
            .Distinct(StringComparer.Ordinal);
        return CSharpCompilation.Create(
            "Strategos.ActivationFixture",
            [CSharpSyntaxTree.ParseText("global using System;\n" + source)],
            files.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }
}
