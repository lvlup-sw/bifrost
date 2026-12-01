// -----------------------------------------------------------------------
// <copyright file="DiagnosticForkImportBoundTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;
using System.Threading;

using Strategos.Generators.Tests.Fixtures;

using Microsoft.CodeAnalysis.Text;

namespace Strategos.Generators.Tests.Import;

/// <summary>
/// A diagnostic-fork edge that the import reader accepts and the rejection pass does not
/// mention still reaches <c>DiagnosticForkModel.Create</c> / <c>PermittedForkTriggerModel.Create</c>,
/// which throw. Roslyn then reports CS8785 and drops every source that generator produced,
/// including sagas for workflows that did not import the bad file.
/// </summary>
/// <remarks>
/// These tests fail while that throw is still reachable from a <c>*.workflow.json</c>
/// additional file or from an <c>AllowDiagnosticFork</c> chain. They pass once the bad
/// edge is rejected with an error diagnostic before either factory runs, and every other
/// workflow in the same compilation still lowers.
/// </remarks>
[Property("Category", "WorkflowIr")]
public sealed class DiagnosticForkImportBoundTests
{
    private const string GeneratorCrashed = "CS8785";

    private const string StepTypes = """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Contracts.Generated;
        using Strategos.Definitions;
        using Strategos.Steps;

        namespace ForkBoundNs;

        [WorkflowState]
        public sealed record ForkBoundState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class ForkBoundStepA : IWorkflowStep<ForkBoundState>
        {
            public Task<StepResult<ForkBoundState>> ExecuteAsync(ForkBoundState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkBoundState>.FromState(s));
        }

        public sealed class ForkBoundStepB : IWorkflowStep<ForkBoundState>
        {
            public Task<StepResult<ForkBoundState>> ExecuteAsync(ForkBoundState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkBoundState>.FromState(s));
        }
        """;

    private const string HealthyFork = """
        {
          "anchorStepIds": [ "ForkBoundStepA" ],
          "permittedTriggers": [ { "trigger": "ratification_failure", "requiredEvidenceFields": [ "stampId" ] } ],
          "maxForks": 2,
          "compensationSeed": "ForkBoundStepB"
        }
        """;

    private const string HealthyImportJson = """
        {
          "schemaVersion": "1.0",
          "name": "healthy-import",
          "steps": [
            { "kind": "skill", "stepId": "s1", "stepName": "ForkBoundStepA", "isTerminal": false, "stepType": "ForkBoundStepA" },
            { "kind": "skill", "stepId": "s2", "stepName": "ForkBoundStepB", "isTerminal": true, "stepType": "ForkBoundStepB" }
          ],
          "transitions": [ { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": false } ],
          "branchPoints": [], "loops": [], "forkPoints": [],
          "failureHandlers": [], "approvalPoints": [],
          "diagnosticForks": [
            {
              "anchorStepIds": [ "ForkBoundStepA" ],
              "permittedTriggers": [ { "trigger": "ratification_failure", "requiredEvidenceFields": [ "stampId" ] } ],
              "maxForks": 2,
              "compensationSeed": "ForkBoundStepB"
            }
          ],
          "entryStepId": "s1", "terminalStepId": "s2"
        }
        """;

    private const string AuthoredWorkflow = """

        [Workflow("authored-order")]
        public static partial class AuthoredOrderWorkflow
        {
            public static WorkflowDefinition<ForkBoundState> Definition => Workflow<ForkBoundState>
                .Create("authored-order")
                .StartWith<ForkBoundStepA>()
                .Finally<ForkBoundStepB>();
        }
        """;

    /// <summary>
    /// Fork edges the reader binds and the rejection pass currently lets through.
    /// The path is the slot the error diagnostic must name.
    /// </summary>
    /// <returns>The malformed import cases.</returns>
    public static IEnumerable<(string Label, string Forks, string JsonPath)> MalformedImports()
    {
        yield return ("omitted bound", Edge(bound: null), "$.diagnosticForks[0]");
        yield return ("bound zero", Edge(bound: "0"), "$.diagnosticForks[0]");
        yield return ("negative bound", Edge(bound: "-4"), "$.diagnosticForks[0]");
        yield return ("fractional bound truncated to zero", Edge(bound: "0.9"), "$.diagnosticForks[0]");
        yield return ("bound above int range stored as zero", Edge(bound: "4000000000"), "$.diagnosticForks[0]");
        yield return ("null bound", Edge(bound: "null"), "$.diagnosticForks[0]");
        yield return ("string bound", Edge(bound: "\"2\""), "$.diagnosticForks[0]");
        yield return ("boolean bound", Edge(bound: "false"), "$.diagnosticForks[0]");
        yield return ("omitted anchors", Edge(anchors: null), "$.diagnosticForks[0]");
        yield return ("empty anchors", Edge(anchors: "[]"), "$.diagnosticForks[0]");
        yield return ("blank anchor", Edge(anchors: "[ \"\" ]"), "$.diagnosticForks[0]");
        yield return ("whitespace anchor", Edge(anchors: "[ \" \" ]"), "$.diagnosticForks[0]");
        yield return ("non-string anchor dropped", Edge(anchors: "[ 1 ]"), "$.diagnosticForks[0]");
        yield return ("null anchor dropped", Edge(anchors: "[ null ]"), "$.diagnosticForks[0]");
        yield return ("later blank anchor", Edge(anchors: "[ \"ForkBoundStepA\", \" \" ]"), "$.diagnosticForks[0]");
        yield return ("omitted compensation seed", Edge(seed: null), "$.diagnosticForks[0]");
        yield return ("empty compensation seed", Edge(seed: "\"\""), "$.diagnosticForks[0]");
        yield return ("whitespace compensation seed", Edge(seed: "\" \""), "$.diagnosticForks[0]");
        yield return ("null compensation seed", Edge(seed: "null"), "$.diagnosticForks[0]");
        yield return ("omitted permitted triggers", Edge(triggers: null), "$.diagnosticForks[0]");
        yield return ("empty permitted triggers", Edge(triggers: "[]"), "$.diagnosticForks[0]");
        yield return (
            "omitted trigger name",
            Edge(triggers: "[ { \"requiredEvidenceFields\": [ \"stampId\" ] } ]"),
            "$.diagnosticForks[0].permittedTriggers[0]");
        yield return (
            "blank evidence field",
            Edge(triggers: "[ { \"trigger\": \"ratification_failure\", \"requiredEvidenceFields\": [ \"\" ] } ]"),
            "$.diagnosticForks[0].permittedTriggers[0]");
        yield return (
            "whitespace evidence field",
            Edge(triggers: "[ { \"trigger\": \"ratification_failure\", \"requiredEvidenceFields\": [ \" \" ] } ]"),
            "$.diagnosticForks[0].permittedTriggers[0]");
        yield return (
            "second edge bound zero",
            HealthyFork + ",\n" + Edge(bound: "0", seed: "\"OtherSeed\""),
            "$.diagnosticForks[1]");
    }

    /// <summary>
    /// A malformed diagnostic fork must be an error naming its JSON path. The generator must
    /// keep lowering the other workflows in the same compilation.
    /// </summary>
    /// <param name="label">The case label surfaced when the assertion fails.</param>
    /// <param name="forks">The <c>diagnosticForks</c> array body.</param>
    /// <param name="jsonPath">The path the error diagnostic must name.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodDataSource(nameof(MalformedImports))]
    public async Task MalformedDiagnosticFork_IsRejectedWithoutCrashingTheGenerator(
        string label,
        string forks,
        string jsonPath)
    {
        var badJson = WorkflowJson("bad-fork-import", forks);
        var result = RunGenerator(
            StepTypes + AuthoredWorkflow,
            ("healthy-import.workflow.json", HealthyImportJson),
            ("bad-fork.workflow.json", badJson));

        await Assert.That(result.Diagnostics.Any(d => d.Id == GeneratorCrashed)).IsFalse()
            .Because($"{label}: the fork factory must not throw out of the generator.");

        var rejection = result.Diagnostics.FirstOrDefault(d =>
            d.Severity == DiagnosticSeverity.Error
            && d.GetMessage().Contains(jsonPath, StringComparison.Ordinal));
        await Assert.That(rejection).IsNotNull()
            .Because($"{label}: the rejection must be an error naming {jsonPath}.");

        await Assert.That(HasSaga(result, "BadForkImportSaga.g.cs")).IsFalse()
            .Because($"{label}: the rejected import must not lower a saga.");
        await Assert.That(HasSaga(result, "HealthyImportSaga.g.cs")).IsTrue()
            .Because($"{label}: a sibling import must still lower after the bad file is rejected.");
        await Assert.That(HasSaga(result, "AuthoredOrderSaga.g.cs")).IsTrue()
            .Because($"{label}: an authored workflow in the same compilation must still lower.");
    }

    /// <summary>
    /// A fork that already meets the factory floors still lowers, so the rejection is not
    /// over-broad.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WellFormedDiagnosticFork_LowersAlongsideAuthoredWorkflow()
    {
        var result = RunGenerator(
            StepTypes + AuthoredWorkflow,
            ("healthy-import.workflow.json", HealthyImportJson));

        await Assert.That(result.Diagnostics.Any(d => d.Id == GeneratorCrashed)).IsFalse();
        await Assert.That(result.Diagnostics.Any(d => d.Severity == DiagnosticSeverity.Error)).IsFalse()
            .Because("a fork with an anchor, a trigger, a seed, and a bound of at least 1 is importable.");
        await Assert.That(HasSaga(result, "HealthyImportSaga.g.cs")).IsTrue();
        await Assert.That(HasSaga(result, "AuthoredOrderSaga.g.cs")).IsTrue();
    }

    /// <summary>
    /// <c>AllowDiagnosticFork</c> chains whose values pass the extractor's presence check and
    /// then fail the same factory floors.
    /// </summary>
    /// <returns>The malformed authored chains.</returns>
    public static IEnumerable<(string Label, string Chain)> MalformedAuthoredChains()
    {
        yield return ("literal bound zero", Chain(maxForks: "0"));
        yield return ("negative bound", Chain(maxForks: "-2"));
        yield return ("subtracted bound", Chain(maxForks: "1 - 1"));
        yield return ("const bound zero", Chain(maxForks: "Bound", constFields: "private const int Bound = 0;"));
        yield return ("whitespace anchor", Chain(anchor: "\" \""));
        yield return ("const whitespace seed", Chain(seed: "Seed", constFields: "private const string Seed = \" \";"));
        yield return ("whitespace evidence field", Chain(evidence: "\" \""));
    }

    /// <summary>
    /// An authored chain that the factory rejects must not fault the generator. The other
    /// workflow in the compilation must still lower.
    /// </summary>
    /// <param name="label">The case label surfaced when the assertion fails.</param>
    /// <param name="chain">The <c>AllowDiagnosticFork</c> chain body.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodDataSource(nameof(MalformedAuthoredChains))]
    public async Task MalformedAuthoredDiagnosticFork_DoesNotCrashTheGenerator(string label, string chain)
    {
        var result = RunGenerator(
            StepTypes + AuthoredWorkflow + chain,
            ("healthy-import.workflow.json", HealthyImportJson));

        await Assert.That(result.Diagnostics.Any(d => d.Id == GeneratorCrashed)).IsFalse()
            .Because($"{label}: the authored fork factory must not throw out of the generator.");
        await Assert.That(HasSaga(result, "AuthoredOrderSaga.g.cs")).IsTrue()
            .Because($"{label}: a sibling authored workflow must still lower.");
        await Assert.That(HasSaga(result, "HealthyImportSaga.g.cs")).IsTrue()
            .Because($"{label}: a sibling import must still lower.");
        await Assert.That(result.Diagnostics.Any(d =>
                d.Severity == DiagnosticSeverity.Error
                && d.GetMessage().Contains("bad-fork-flow", StringComparison.Ordinal)))
            .IsTrue()
            .Because($"{label}: the malformed authored edge must be an error naming the workflow, not a silent skip.");
    }

    private static string Edge(
        string? anchors = "[ \"ForkBoundStepA\" ]",
        string? triggers = "[ { \"trigger\": \"ratification_failure\", \"requiredEvidenceFields\": [ \"stampId\" ] } ]",
        string? bound = "2",
        string? seed = "\"ForkBoundStepB\"")
    {
        var members = new List<string>();
        if (anchors is not null)
        {
            members.Add("\"anchorStepIds\": " + anchors);
        }

        if (triggers is not null)
        {
            members.Add("\"permittedTriggers\": " + triggers);
        }

        if (bound is not null)
        {
            members.Add("\"maxForks\": " + bound);
        }

        if (seed is not null)
        {
            members.Add("\"compensationSeed\": " + seed);
        }

        return "{\n" + string.Join(",\n", members) + "\n}";
    }

    private static string WorkflowJson(string name, string forks) =>
        $$"""
        {
          "schemaVersion": "1.0",
          "name": "{{name}}",
          "steps": [
            { "kind": "skill", "stepId": "s1", "stepName": "ForkBoundStepA", "isTerminal": false, "stepType": "ForkBoundStepA" },
            { "kind": "skill", "stepId": "s2", "stepName": "ForkBoundStepB", "isTerminal": true, "stepType": "ForkBoundStepB" }
          ],
          "transitions": [ { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": false } ],
          "branchPoints": [], "loops": [], "forkPoints": [],
          "failureHandlers": [], "approvalPoints": [],
          "diagnosticForks": [
            {{forks}}
          ],
          "entryStepId": "s1", "terminalStepId": "s2"
        }
        """;

    private static string Chain(
        string anchor = "\"ForkBoundStepA\"",
        string evidence = "\"stampId\"",
        string seed = "\"ForkBoundStepB\"",
        string maxForks = "1",
        string constFields = "") =>
        $$"""

        [Workflow("bad-fork-flow")]
        public static partial class BadForkFlowWorkflow
        {
            {{constFields}}

            public static WorkflowDefinition<ForkBoundState> Definition => Workflow<ForkBoundState>
                .Create("bad-fork-flow")
                .StartWith<ForkBoundStepA>()
                .AllowDiagnosticFork(fork => fork
                    .Anchor({{anchor}})
                    .PermitTrigger(ForkTrigger.RatificationFailure, {{evidence}})
                    .WithCompensationSeed({{seed}})
                    .MaxForks({{maxForks}}))
                .Finally<ForkBoundStepB>();
        }
        """;

    private static bool HasSaga(GeneratorDriverRunResult result, string fileName) =>
        result.Results
            .SelectMany(static generator => generator.GeneratedSources)
            .Any(source => source.HintName.EndsWith(fileName, StringComparison.Ordinal));

    private static GeneratorDriverRunResult RunGenerator(
        string source,
        params (string Path, string Content)[] additionalTexts)
    {
        var compilation = CSharpCompilation.Create(
            assemblyName: "DiagnosticForkImportBoundTests",
            syntaxTrees: [CSharpSyntaxTree.ParseText(source)],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var inputErrors = compilation.GetDiagnostics()
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .Select(static diagnostic => diagnostic.ToString())
            .ToArray();
        if (inputErrors.Length > 0)
        {
            throw new InvalidOperationException(
                "The fixture does not compile before generation: " + string.Join(" | ", inputErrors));
        }

        var texts = additionalTexts
            .Select(static text => (AdditionalText)new InMemoryAdditionalText(text.Path, text.Content))
            .ToArray();
        var driver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: texts,
            parseOptions: null,
            optionsProvider: null);

        return driver.RunGenerators(compilation).GetRunResult();
    }

    private sealed class InMemoryAdditionalText : AdditionalText
    {
        private readonly SourceText text;

        public InMemoryAdditionalText(string path, string content)
        {
            this.Path = path;
            this.text = SourceText.From(content, Encoding.UTF8);
        }

        public override string Path { get; }

        public override SourceText GetText(CancellationToken cancellationToken = default) => this.text;
    }
}
