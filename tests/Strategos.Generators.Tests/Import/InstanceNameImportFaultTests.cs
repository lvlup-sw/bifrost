// -----------------------------------------------------------------------
// <copyright file="InstanceNameImportFaultTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Text;
using System.Text.RegularExpressions;
using System.Threading;

using Microsoft.CodeAnalysis.Text;

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Import;

/// <summary>
/// A workflow step instance name that is not a C# identifier must be rejected with one stable
/// error diagnostic. The generator must keep emitting every other workflow in the compilation.
/// </summary>
/// <remarks>
/// <para>
/// Today <see cref="Strategos.Generators.Import.WireToModelBridge"/> copies <c>instanceName</c>
/// into <c>StepModel.Create</c>, and <c>StepModel.Create</c> throws <see cref="ArgumentException"/>
/// when the name is not a C# identifier. <c>BridgeImportFile</c> does not catch that exception, so
/// the generator host faults and drops every saga, command, and handler this generator would have
/// emitted. The same factory throw is reachable from the C# DSL through
/// <c>StepExtractor.TryGetStepModel</c>, which also does not catch it.
/// </para>
/// <para>
/// These tests are the fixed contract. They fail while the factory throw still escapes.
/// </para>
/// </remarks>
[Property("Category", "WorkflowIr")]
public sealed class InstanceNameImportFaultTests
{
    private const string OffendingName = "not-a-name";

    private const string GeneratorHost = """
        using System;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Steps;

        namespace InstanceNameNs;

        [WorkflowState]
        public sealed record HostState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int Priority { get; init; }
        }

        public sealed class StepA : IWorkflowStep<HostState>
        {
            public Task<StepResult<HostState>> ExecuteAsync(HostState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<HostState>.FromState(s));
        }

        public sealed class StepB : IWorkflowStep<HostState>
        {
            public Task<StepResult<HostState>> ExecuteAsync(HostState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<HostState>.FromState(s));
        }

        public sealed class StepC : IWorkflowStep<HostState>
        {
            public Task<StepResult<HostState>> ExecuteAsync(HostState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<HostState>.FromState(s));
        }

        public sealed class StepD : IWorkflowStep<HostState>
        {
            public Task<StepResult<HostState>> ExecuteAsync(HostState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<HostState>.FromState(s));
        }

        public sealed class StepE : IWorkflowStep<HostState>
        {
            public Task<StepResult<HostState>> ExecuteAsync(HostState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<HostState>.FromState(s));
        }

        [Workflow("csharp-survivor")]
        public static partial class CSharpSurvivorWorkflow
        {
            public static WorkflowDefinition<HostState> Definition => Workflow<HostState>
                .Create("csharp-survivor")
                .StartWith<StepA>()
                .Then<StepB>()
                .Finally<StepC>();
        }
        """;

    private static readonly (string Path, string Content) JsonSurvivor = (
        "json-survivor.workflow.json",
        WorkflowJson(
            "json-survivor",
            """
            { "kind": "skill", "stepId": "s1", "stepName": "StepA", "isTerminal": false, "stepType": "StepA", "instanceName": "LegalAlias" },
            { "kind": "skill", "stepId": "s2", "stepName": "StepC", "isTerminal": true, "stepType": "StepC" }
            """));

    /// <summary>
    /// Skill, handler, and gate steps share <c>MapStep</c>. A hyphenated instance name on each
    /// must be an error for that file only.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Import_SkillHandlerAndGate_RejectNonIdentifierInstanceName()
    {
        var result = Run(
            ("bad-skill.workflow.json", SingleStep("bad-skill", "skill", OffendingName)),
            ("bad-handler.workflow.json", SingleStep("bad-handler", "handler", OffendingName)),
            ("bad-gate.workflow.json", GateStep("bad-gate", OffendingName)));

        await AssertRejectedWithoutFault(
            result,
            OffendingName,
            ["BadSkill", "BadHandler", "BadGate"],
            expectedDiagnosticCount: 3);
    }

    /// <summary>
    /// A space and a leading digit are not identifiers either, and take the same reject path as a hyphen.
    /// </summary>
    /// <param name="instanceName">The non-identifier instance name.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments("bad name")]
    [Arguments("9alias")]
    public async Task Import_Skill_RejectsOtherNonIdentifiers(string instanceName)
    {
        var result = Run(("bad-skill.workflow.json", SingleStep("bad-skill", "skill", instanceName)));

        await AssertRejectedWithoutFault(result, instanceName, ["BadSkill"], expectedDiagnosticCount: 1);
    }

    /// <summary>
    /// A fork-path step is mapped by the same <c>MapStep</c> as a top-level step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Import_ForkPathStep_RejectsNonIdentifierInstanceName()
    {
        var steps = """
            { "kind": "skill", "stepId": "s1", "stepName": "StepA", "isTerminal": false, "stepType": "StepA" },
            { "kind": "skill", "stepId": "s2", "stepName": "StepD", "isTerminal": false, "stepType": "StepD" },
            { "kind": "skill", "stepId": "s3", "stepName": "StepE", "isTerminal": true, "stepType": "StepE" }
            """;
        var forks = """
            "forkPoints": [
              {
                "forkPointId": "bad-fork-Fork0",
                "fromStepId": "s1",
                "joinStepId": "s2",
                "paths": [
                  { "pathId": "p0", "pathIndex": 0, "steps": [ { "kind": "skill", "stepId": "fp0", "stepName": "StepB", "isTerminal": false, "stepType": "StepB", "instanceName": "not-a-name" } ] },
                  { "pathId": "p1", "pathIndex": 1, "steps": [ { "kind": "skill", "stepId": "fp1", "stepName": "StepC", "isTerminal": false, "stepType": "StepC" } ] }
                ]
              }
            ]
            """;
        var result = Run((
            "bad-fork.workflow.json",
            WorkflowJson("bad-fork", steps, forks, terminalStepId: "s3", includeEmptyForkPoints: false)));

        await AssertRejectedWithoutFault(result, OffendingName, ["BadFork"], expectedDiagnosticCount: 1);
    }

    /// <summary>
    /// A low-confidence handler step is mapped by the same <c>MapStep</c> as a top-level step.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Import_LowConfidenceHandlerStep_RejectsNonIdentifierInstanceName()
    {
        var steps = """
            { "kind": "skill", "stepId": "s1", "stepName": "StepA", "isTerminal": false, "stepType": "StepA" },
            { "kind": "skill", "stepId": "s2", "stepName": "StepB", "isTerminal": false, "stepType": "StepB",
              "configuration": { "confidenceThreshold": 0.85, "onLowConfidence": { "handlerId": "h1", "isTerminal": true,
                "handlerSteps": [ { "kind": "skill", "stepId": "h1s1", "stepName": "StepD", "isTerminal": false, "stepType": "StepD", "instanceName": "not-a-name" } ] } } },
            { "kind": "skill", "stepId": "s3", "stepName": "StepC", "isTerminal": true, "stepType": "StepC" }
            """;
        var result = Run((
            "bad-confidence.workflow.json",
            WorkflowJson("bad-confidence", steps, terminalStepId: "s3")));

        await AssertRejectedWithoutFault(result, OffendingName, ["BadConfidence"], expectedDiagnosticCount: 1);
    }

    /// <summary>
    /// The C# DSL reads a string-literal instance name and passes it to the same factory.
    /// </summary>
    /// <param name="workflowName">The workflow name of the definition that carries the bad literal.</param>
    /// <param name="chain">The fluent chain, beginning with <c>StartWith</c>.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments("csharp-start", ".StartWith<StepA>(\"not-a-name\").Then<StepB>().Finally<StepC>()")]
    [Arguments("csharp-then", ".StartWith<StepA>().Then<StepB>(\"not-a-name\").Finally<StepC>()")]
    [Arguments(
        "csharp-fork",
        ".StartWith<StepA>().Fork(path => path.Then<StepB>(\"not-a-name\"), path => path.Then<StepC>()).Join<StepD>().Finally<StepE>()")]
    [Arguments(
        "csharp-loop",
        ".StartWith<StepA>().RepeatUntil(state => state.Priority >= 1, \"Refinement\", loop => loop.Then<StepB>(\"not-a-name\"), maxIterations: 2).Finally<StepC>()")]
    [Arguments(
        "csharp-branch",
        ".StartWith<StepA>().Branch(s => s.Priority, BranchCase<HostState, int>.When(1, high => high.Then<StepB>(\"not-a-name\")), BranchCase<HostState, int>.When(0, low => low.Then<StepC>())).Finally<StepE>()")]
    [Arguments(
        "csharp-failure",
        ".StartWith<StepA>().OnFailure(failure => failure.Then<StepD>(\"not-a-name\").Complete()).Then<StepB>().Finally<StepC>()")]
    [Arguments(
        "csharp-confidence",
        ".StartWith<StepA>().Then<StepB>(step => step.RequireConfidence(0.85).OnLowConfidence(alt => alt.Then<StepD>(\"not-a-name\"))).Finally<StepC>()")]
    public async Task CSharpDsl_RejectsNonIdentifierInstanceName(string workflowName, string chain)
    {
        var source = GeneratorHost + WorkflowClass(workflowName, chain);
        var result = Run(source);

        await AssertRejectedWithoutFault(
            result,
            OffendingName,
            [Pascal(workflowName)],
            expectedDiagnosticCount: 1);
    }

    /// <summary>
    /// A legal instance name still lowers. An empty instance name stays "no instance name".
    /// </summary>
    /// <param name="instanceNameJson">The raw JSON for the instanceName property, including the key.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments("\"instanceName\": \"LegalAlias\"", "legal-alias")]
    [Arguments("\"instanceName\": \"\"", "empty-alias")]
    public async Task Import_AcceptedInstanceName_StillEmits(string instanceNameJson, string workflowName)
    {
        var step = $$"""
            { "kind": "skill", "stepId": "s1", "stepName": "StepA", "isTerminal": true, "stepType": "StepA", {{instanceNameJson}} }
            """;
        var result = Run((workflowName + ".workflow.json", WorkflowJson(workflowName, step)));

        await Assert.That(CrashDiagnostics(result)).IsEmpty();
        await Assert.That(GeneratorExceptions(result)).IsEmpty();
        await AssertSurvivorsEmitted(result);
        await AssertEmitted(result, Pascal(workflowName));
    }

    private static async Task AssertRejectedWithoutFault(
        GeneratorDriverRunResult result,
        string offendingName,
        string[] rejectedPascals,
        int expectedDiagnosticCount)
    {
        var detail = Describe(result);
        await Assert.That(CrashDiagnostics(result)).IsEmpty()
            .Because("a non-identifier instance name must not fault the generator. " + detail);
        await Assert.That(GeneratorExceptions(result)).IsEmpty()
            .Because("the instance-name rejection must stay inside the generator. " + detail);

        var rejections = result.Diagnostics
            .Where(diagnostic =>
                diagnostic.Severity == DiagnosticSeverity.Error
                && diagnostic.GetMessage().Contains(offendingName, StringComparison.Ordinal))
            .ToArray();
        await Assert.That(rejections).HasCount().EqualTo(expectedDiagnosticCount)
            .Because("each offending file must report one error that names the instance name. " + detail);
        await Assert.That(rejections.Select(diagnostic => diagnostic.Id).Distinct().Count()).IsEqualTo(1)
            .Because("every instance-name rejection must use the same diagnostic id. " + detail);
        await Assert.That(StableAgwfId.IsMatch(rejections[0].Id)).IsTrue()
            .Because("the rejection must be a stable AGWF diagnostic, not a host crash. " + detail);

        foreach (var pascal in rejectedPascals)
        {
            await AssertNotEmitted(result, pascal);
        }

        await AssertSurvivorsEmitted(result);
    }

    private static async Task AssertSurvivorsEmitted(GeneratorDriverRunResult result)
    {
        await AssertEmitted(result, "CsharpSurvivor");
        await AssertEmitted(result, "JsonSurvivor");
    }

    private static async Task AssertEmitted(GeneratorDriverRunResult result, string pascal)
    {
        await Assert.That(HasArtifact(result, pascal + "Saga.g.cs")).IsTrue()
            .Because(pascal + " must still emit its saga. " + Describe(result));
        await Assert.That(HasArtifact(result, pascal + "Commands.g.cs")).IsTrue()
            .Because(pascal + " must still emit its commands. " + Describe(result));
        await Assert.That(HasArtifact(result, pascal + "Handlers.g.cs")).IsTrue()
            .Because(pascal + " must still emit its handlers. " + Describe(result));
    }

    private static async Task AssertNotEmitted(GeneratorDriverRunResult result, string pascal)
    {
        await Assert.That(HasArtifact(result, pascal + "Saga.g.cs")).IsFalse()
            .Because(pascal + " must not lower a saga. " + Describe(result));
        await Assert.That(HasArtifact(result, pascal + "Commands.g.cs")).IsFalse()
            .Because(pascal + " must not lower commands. " + Describe(result));
        await Assert.That(HasArtifact(result, pascal + "Handlers.g.cs")).IsFalse()
            .Because(pascal + " must not lower handlers. " + Describe(result));
    }

    private static GeneratorDriverRunResult Run(params (string Path, string Content)[] badFiles)
    {
        var texts = new List<(string Path, string Content)> { JsonSurvivor };
        texts.AddRange(badFiles);
        return Run(GeneratorHost, texts.ToArray());
    }

    private static GeneratorDriverRunResult Run(
        string source,
        params (string Path, string Content)[] additionalFiles)
    {
        var compilation = CSharpCompilation.Create(
            assemblyName: "InstanceNameImportFaultAssembly",
            syntaxTrees: [CSharpSyntaxTree.ParseText(source)],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        AdditionalText[] texts = additionalFiles
            .Select(file => (AdditionalText)new InMemoryAdditionalText(file.Path, file.Content))
            .ToArray();

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: texts,
            parseOptions: null,
            optionsProvider: null);

        return driver.RunGenerators(compilation).GetRunResult();
    }

    private static string SingleStep(string workflowName, string kind, string instanceName) =>
        WorkflowJson(
            workflowName,
            $$"""
            { "kind": "{{kind}}", "stepId": "s1", "stepName": "StepA", "isTerminal": true, "stepType": "StepA", "instanceName": "{{instanceName}}" }
            """);

    private static string GateStep(string workflowName, string instanceName) =>
        WorkflowJson(
            workflowName,
            $$"""
            { "kind": "gate", "stepId": "s1", "stepName": "StepA", "isTerminal": true, "stepType": "StepA", "gateId": "g1", "instanceName": "{{instanceName}}" }
            """,
            """ "gates": [ { "class": "rules", "id": "g1" } ] """);

    private static string WorkflowJson(
        string workflowName,
        string steps,
        string extraMembers = "",
        string terminalStepId = "s1",
        bool includeEmptyForkPoints = true)
    {
        var forkPoints = includeEmptyForkPoints ? "\"forkPoints\": [], " : string.Empty;
        var extra = string.IsNullOrEmpty(extraMembers) ? string.Empty : ",\n" + extraMembers;
        return $$"""
            {
              "schemaVersion": "1.0",
              "name": "{{workflowName}}",
              "steps": [
                {{steps}}
              ],
              "transitions": [], "branchPoints": [], "loops": [], {{forkPoints}}
              "failureHandlers": [], "approvalPoints": [],
              "entryStepId": "s1", "terminalStepId": "{{terminalStepId}}"{{extra}}
            }
            """;
    }

    private static string WorkflowClass(string workflowName, string chain) => $$"""

        [Workflow("{{workflowName}}")]
        public static partial class {{Pascal(workflowName)}}Workflow
        {
            public static WorkflowDefinition<HostState> Definition => Workflow<HostState>
                .Create("{{workflowName}}")
                {{chain}};
        }
        """;

    private static string Pascal(string kebab)
    {
        var parts = kebab.Split('-');
        var builder = new StringBuilder();
        foreach (var part in parts)
        {
            if (part.Length == 0)
            {
                continue;
            }

            builder.Append(char.ToUpperInvariant(part[0]));
            if (part.Length > 1)
            {
                builder.Append(part.Substring(1).ToLowerInvariant());
            }
        }

        return builder.ToString();
    }

    private static bool HasArtifact(GeneratorDriverRunResult result, string suffix) =>
        result.GeneratedTrees.Any(tree => tree.FilePath.EndsWith(suffix, StringComparison.Ordinal));

    private static Diagnostic[] CrashDiagnostics(GeneratorDriverRunResult result) =>
        result.Diagnostics.Where(diagnostic => diagnostic.Id is "CS8784" or "CS8785").ToArray();

    private static Exception[] GeneratorExceptions(GeneratorDriverRunResult result) =>
        result.Results.Select(run => run.Exception).Where(exception => exception is not null).Cast<Exception>().ToArray();

    private static string Describe(GeneratorDriverRunResult result)
    {
        var diagnostics = string.Join(
            " | ",
            result.Diagnostics.Select(diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage()));
        var exceptions = string.Join(
            " | ",
            GeneratorExceptions(result).Select(exception => exception.GetType().Name + ": " + exception.Message));
        var files = string.Join(
            ", ",
            result.GeneratedTrees.Select(tree => Path.GetFileName(tree.FilePath)));
        return "diagnostics=[" + diagnostics + "] exceptions=[" + exceptions + "] files=[" + files + "]";
    }

    private static readonly Regex StableAgwfId = new("AGWF[0-9]+", RegexOptions.CultureInvariant);

    /// <summary>An in-memory additional file for the generator driver.</summary>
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
