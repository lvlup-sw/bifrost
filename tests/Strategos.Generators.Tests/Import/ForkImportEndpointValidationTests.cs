// -----------------------------------------------------------------------
// <copyright file="ForkImportEndpointValidationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Globalization;
using System.Text;

using Microsoft.CodeAnalysis.Text;

using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Import;

/// <summary>
/// A <c>*.workflow.json</c> parallel fork whose path index is negative, or whose origin or join
/// step id does not map to a step, must be rejected with a stable AGWF error for that file.
/// The generator must still emit the saga, commands, and handlers of every other workflow in the
/// same compilation. These tests fail while the importer fills those slots with zero or an empty
/// name and calls <c>ForkPathModel.Create</c> / <c>ForkModel.Create</c>, because that throw faults
/// the generator host and drops every workflow that generator would have emitted.
/// </summary>
[Property("Category", "WorkflowIr")]
public sealed class ForkImportEndpointValidationTests
{
    private const string SiblingSaga = "SiblingAuthoredSaga.g.cs";
    private const string SiblingCommands = "SiblingAuthoredCommands.g.cs";
    private const string SiblingHandlers = "SiblingAuthoredHandlers.g.cs";
    private const string KeptSaga = "KeptForkSaga.g.cs";
    private const string KeptCommands = "KeptForkCommands.g.cs";
    private const string KeptHandlers = "KeptForkHandlers.g.cs";

    private const string FixtureSource = """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;

        namespace ForkImportNs;

        [WorkflowState]
        public sealed record ForkState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class ForkIntake : IWorkflowStep<ForkState>
        {
            public Task<StepResult<ForkState>> ExecuteAsync(ForkState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkState>.FromState(s));
        }

        public sealed class ForkAssess : IWorkflowStep<ForkState>
        {
            public Task<StepResult<ForkState>> ExecuteAsync(ForkState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkState>.FromState(s));
        }

        public sealed class ForkReview : IWorkflowStep<ForkState>
        {
            public Task<StepResult<ForkState>> ExecuteAsync(ForkState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkState>.FromState(s));
        }

        public sealed class ForkAggregate : IWorkflowStep<ForkState>
        {
            public Task<StepResult<ForkState>> ExecuteAsync(ForkState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkState>.FromState(s));
        }

        public sealed class ForkSettle : IWorkflowStep<ForkState>
        {
            public Task<StepResult<ForkState>> ExecuteAsync(ForkState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<ForkState>.FromState(s));
        }

        [Workflow("sibling-authored")]
        public static partial class SiblingAuthoredWorkflow
        {
            public static WorkflowDefinition<ForkState> Definition => Workflow<ForkState>
                .Create("sibling-authored")
                .StartWith<ForkIntake>()
                .Fork(
                    path => path.Then<ForkAssess>(),
                    path => path.Then<ForkReview>())
                .Join<ForkAggregate>()
                .Finally<ForkSettle>();
        }
        """;

    private static readonly string KeptForkJson = WorkflowJson("kept-fork", ValidForkPoint("f0"));

    /// <summary>
    /// A negative path index is rejected for that import file, and the other workflows still lower.
    /// </summary>
    /// <param name="pathIndex">The negative index written on one fork path.</param>
    /// <param name="pathSlot">Which of the two paths carries that index.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(-1, 0)]
    [Arguments(-1, 1)]
    [Arguments(int.MinValue, 1)]
    public async Task NegativePathIndex_IsRejected_AndOtherWorkflowsStillLower(int pathIndex, int pathSlot)
    {
        var paths = pathSlot == 0
            ? PathJson(0, pathIndex) + ", " + PathJson(1, 1)
            : PathJson(0, 0) + ", " + PathJson(1, pathIndex);
        var badName = "negative-path-index";
        var badFile = badName + ".workflow.json";
        var run = Run(
            (badFile, WorkflowJson(badName, ForkPoint("f1", includeFrom: true, "s1", includeJoin: true, "s2", paths))),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "NegativePathIndex",
            "$.forkPoints[0].paths[" + pathSlot.ToString(CultureInfo.InvariantCulture) + "].pathIndex",
            pathIndex.ToString(CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// An omitted origin step id is rejected for that import file, and the other workflows still lower.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OmittedOrigin_IsRejected_AndOtherWorkflowsStillLower()
    {
        var badName = "omitted-origin";
        var badFile = badName + ".workflow.json";
        var run = Run(
            (badFile, WorkflowJson(badName, ForkPoint("f1", includeFrom: false, "s1", includeJoin: true, "s2", ValidPaths()))),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "OmittedOrigin",
            "$.forkPoints[0].fromStepId");
    }

    /// <summary>
    /// An omitted join step id is rejected for that import file, and the other workflows still lower.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task OmittedJoin_IsRejected_AndOtherWorkflowsStillLower()
    {
        var badName = "omitted-join";
        var badFile = badName + ".workflow.json";
        var run = Run(
            (badFile, WorkflowJson(badName, ForkPoint("f1", includeFrom: true, "s1", includeJoin: false, "s2", ValidPaths()))),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "OmittedJoin",
            "$.forkPoints[0].joinStepId");
    }

    /// <summary>
    /// An origin step id that names no mapped step is rejected, and the other workflows still lower.
    /// </summary>
    /// <param name="fromStepId">The origin id that is not a mapped step.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments("not-a-step")]
    [Arguments("fp0")]
    [Arguments("")]
    [Arguments("   ")]
    public async Task UnmappedOrigin_IsRejected_AndOtherWorkflowsStillLower(string fromStepId)
    {
        var badName = "unmapped-origin";
        var badFile = badName + ".workflow.json";
        var run = Run(
            (badFile, WorkflowJson(badName, ForkPoint("f1", includeFrom: true, fromStepId, includeJoin: true, "s2", ValidPaths()))),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "UnmappedOrigin",
            "$.forkPoints[0].fromStepId",
            fromStepId);
    }

    /// <summary>
    /// A join step id that names no mapped step is rejected, and the other workflows still lower.
    /// </summary>
    /// <param name="joinStepId">The join id that is not a mapped step.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments("not-a-join")]
    [Arguments("fp1")]
    [Arguments("")]
    [Arguments("   ")]
    public async Task UnmappedJoin_IsRejected_AndOtherWorkflowsStillLower(string joinStepId)
    {
        var badName = "unmapped-join";
        var badFile = badName + ".workflow.json";
        var run = Run(
            (badFile, WorkflowJson(badName, ForkPoint("f1", includeFrom: true, "s1", includeJoin: true, joinStepId, ValidPaths()))),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "UnmappedJoin",
            "$.forkPoints[0].joinStepId",
            joinStepId);
    }

    /// <summary>
    /// A later fork point with a negative path index is rejected even when an earlier fork is valid.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LaterForkNegativeIndex_IsRejected_AndOtherWorkflowsStillLower()
    {
        var badName = "later-fork-index";
        var badFile = badName + ".workflow.json";
        var forks = ValidForkPoint("f0") + ", " + ForkPoint(
            "f1",
            includeFrom: true,
            "s1",
            includeJoin: true,
            "s2",
            PathJson(0, -1) + ", " + PathJson(1, 1));
        var run = Run(
            (badFile, WorkflowJson(badName, forks)),
            ("kept-fork.workflow.json", KeptForkJson));

        await AssertRejectedWithoutDroppingOthers(
            run,
            badFile,
            "LaterForkIndex",
            "$.forkPoints[1].paths[0].pathIndex",
            "-1");
    }

    /// <summary>
    /// A fork whose indexes and endpoints all map still lowers beside the authored workflow.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task MappedFork_StillLowers_BesideAuthoredWorkflow()
    {
        var run = Run(("kept-fork.workflow.json", KeptForkJson));
        var diagnostics = AllDiagnostics(run);

        await Assert.That(diagnostics.Any(static diagnostic => diagnostic.Id is "CS8784" or "CS8785")).IsFalse();
        await Assert.That(diagnostics.Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)).IsEmpty();
        await AssertHasOutput(run.Result, SiblingSaga, SiblingCommands, SiblingHandlers, KeptSaga, KeptCommands, KeptHandlers);
    }

    private static async Task AssertRejectedWithoutDroppingOthers(
        GeneratorRun run,
        string badFileName,
        string badPascalName,
        string jsonPath,
        string? quotedValue = null)
    {
        var diagnostics = AllDiagnostics(run);
        var crashes = diagnostics.Where(static diagnostic => diagnostic.Id is "CS8784" or "CS8785").ToArray();
        await Assert.That(crashes).IsEmpty()
            .Because(
                "a bad fork import must not fault the generator host. Saw: "
                + Describe(crashes)
                + " Generated: "
                + DescribeOutputs(run.Result));

        var errors = diagnostics
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .ToArray();
        await Assert.That(errors.All(static error => error.Id.StartsWith("AGWF", StringComparison.Ordinal))).IsTrue()
            .Because("the only errors must be stable AGWF diagnostics. Saw: " + Describe(errors));

        var match = errors.FirstOrDefault(error =>
            error.GetMessage().Contains(badFileName, StringComparison.Ordinal)
            && error.GetMessage().Contains(jsonPath, StringComparison.Ordinal)
            && (quotedValue is null || error.GetMessage().Contains(quotedValue, StringComparison.Ordinal)));
        await Assert.That(match).IsNotNull()
            .Because(
                "the import must report an AGWF error naming '"
                + badFileName
                + "' and '"
                + jsonPath
                + (quotedValue is null ? string.Empty : "' and '" + quotedValue)
                + "'. Saw: "
                + Describe(errors));

        await AssertHasOutput(run.Result, SiblingSaga, SiblingCommands, SiblingHandlers, KeptSaga, KeptCommands, KeptHandlers);

        var badSaga = badPascalName + "Saga.g.cs";
        var badCommands = badPascalName + "Commands.g.cs";
        var badHandlers = badPascalName + "Handlers.g.cs";
        await Assert.That(HasOutput(run.Result, badSaga)).IsFalse()
            .Because("the rejected import must not emit a saga.");
        await Assert.That(HasOutput(run.Result, badCommands)).IsFalse()
            .Because("the rejected import must not emit commands.");
        await Assert.That(HasOutput(run.Result, badHandlers)).IsFalse()
            .Because("the rejected import must not emit handlers.");
    }

    private static async Task AssertHasOutput(GeneratorDriverRunResult result, params string[] hintNames)
    {
        foreach (var hintName in hintNames)
        {
            await Assert.That(HasOutput(result, hintName)).IsTrue()
                .Because(hintName + " must still be emitted. Generated: " + DescribeOutputs(result));
        }
    }

    private static bool HasOutput(GeneratorDriverRunResult result, string hintName) =>
        result.GeneratedTrees.Any(tree => tree.FilePath.EndsWith(hintName, StringComparison.Ordinal));

    private static string DescribeOutputs(GeneratorDriverRunResult result) =>
        string.Join(", ", result.GeneratedTrees.Select(static tree => tree.FilePath));

    private static Diagnostic[] AllDiagnostics(GeneratorRun run) =>
        run.Result.Diagnostics.Concat(run.DriverDiagnostics).ToArray();

    private static string Describe(IEnumerable<Diagnostic> diagnostics) =>
        string.Join(" | ", diagnostics.Select(static diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage()));

    private static GeneratorRun Run(params (string Path, string Content)[] additionalTexts)
    {
        var compilation = CSharpCompilation.Create(
            assemblyName: "ForkImportAttack",
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(FixtureSource),
                CSharpSyntaxTree.ParseText("global using System.Collections.Generic;"),
            ],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        AdditionalText[] texts = additionalTexts
            .Select(static item => (AdditionalText)new InMemoryAdditionalText(item.Path, item.Content))
            .ToArray();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: texts);
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out _, out var driverDiagnostics);
        return new GeneratorRun(driver.GetRunResult(), driverDiagnostics);
    }

    private static string WorkflowJson(string name, string forkPoints) => $$"""
        {
          "schemaVersion": "1.0",
          "name": "{{name}}",
          "steps": [
            { "kind": "skill", "stepId": "s1", "stepName": "ForkIntake", "isTerminal": false, "stepType": "ForkIntake" },
            { "kind": "skill", "stepId": "s2", "stepName": "ForkAggregate", "isTerminal": false, "stepType": "ForkAggregate" },
            { "kind": "skill", "stepId": "s3", "stepName": "ForkSettle", "isTerminal": true, "stepType": "ForkSettle" }
          ],
          "transitions": [],
          "branchPoints": [],
          "loops": [],
          "forkPoints": [ {{forkPoints}} ],
          "failureHandlers": [],
          "approvalPoints": [],
          "entryStepId": "s1",
          "terminalStepId": "s3"
        }
        """;

    private static string ValidForkPoint(string forkPointId) =>
        ForkPoint(forkPointId, includeFrom: true, "s1", includeJoin: true, "s2", ValidPaths());

    private static string ValidPaths() => PathJson(0, 0) + ", " + PathJson(1, 1);

    private static string PathJson(int slot, int pathIndex)
    {
        var typeName = slot == 0 ? "ForkAssess" : "ForkReview";
        return
            "{ \"pathId\": \"p"
            + slot.ToString(CultureInfo.InvariantCulture)
            + "\", \"pathIndex\": "
            + pathIndex.ToString(CultureInfo.InvariantCulture)
            + ", \"steps\": [ { \"kind\": \"skill\", \"stepId\": \"fp"
            + slot.ToString(CultureInfo.InvariantCulture)
            + "\", \"stepName\": \""
            + typeName
            + "\", \"isTerminal\": false, \"stepType\": \""
            + typeName
            + "\" } ] }";
    }

    private static string ForkPoint(
        string forkPointId,
        bool includeFrom,
        string fromStepId,
        bool includeJoin,
        string joinStepId,
        string paths)
    {
        var members = new List<string>
        {
            "\"forkPointId\": \"" + forkPointId + "\"",
        };
        if (includeFrom)
        {
            members.Add("\"fromStepId\": " + JsonString(fromStepId));
        }

        if (includeJoin)
        {
            members.Add("\"joinStepId\": " + JsonString(joinStepId));
        }

        members.Add("\"paths\": [ " + paths + " ]");
        return "{ " + string.Join(", ", members) + " }";
    }

    private static string JsonString(string value) =>
        "\"" + value.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("\"", "\\\"", StringComparison.Ordinal) + "\"";

    private readonly record struct GeneratorRun(
        GeneratorDriverRunResult Result,
        ImmutableArray<Diagnostic> DriverDiagnostics);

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
