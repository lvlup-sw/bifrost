// -----------------------------------------------------------------------
// <copyright file="UnboundedRetryAttemptGenerationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Text;

using Microsoft.CodeAnalysis.Text;

using Strategos.Generators.Emitters;
using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests;

/// <summary>
/// A workflow retry count is an author-supplied integer that reaches
/// <c>WorkerHandlerEmitter</c> and is expanded into one cooldown argument per attempt.
/// Counts above <see cref="MaximumOperationalRetryAttempts"/> must be rejected with a
/// build error before that expansion allocates.
/// </summary>
/// <remarks>
/// The operational ceiling is the largest retry count these tests still accept.
/// <see cref="UnboundedAttemptCount"/> is the same loop bound as a full
/// <see cref="int.MaxValue"/> count, kept small enough that a missing cap reports a
/// failed assertion instead of killing the test process.
/// </remarks>
[Property("Category", "Integration")]
public sealed class UnboundedRetryAttemptGenerationTests
{
    /// <summary>The largest retry count generation may still lower.</summary>
    private const int MaximumOperationalRetryAttempts = 32;

    /// <summary>A count far above any operational retry budget.</summary>
    private const int UnboundedAttemptCount = 100_000;

    /// <summary>
    /// Allocation budget for lowering one step. One string per
    /// <see cref="UnboundedAttemptCount"/> exceeds it; a refusal does not.
    /// </summary>
    private const long MaximumEmitAllocationBytes = 1_000_000;

    private const string CooldownToken = "System.TimeSpan.FromMilliseconds(";

    /// <summary>
    /// A retry of three attempts with a one-second delay and no backoff multiplier
    /// lowers one cooldown per attempt.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_LegalRetry_LowersOneCooldownPerAttempt()
    {
        var result = RunGenerator(StepTypes(), ("legal.workflow.json", LinearWorkflow(3)));

        await AssertNoErrors(result);
        await Assert.That(CountCooldowns(AllGeneratedSource(result))).IsEqualTo(3);
    }

    /// <summary>
    /// The operational ceiling itself still lowers, so the bound is not a blanket refusal.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_RetryAtOperationalCeiling_StillLowers()
    {
        var result = RunGenerator(
            StepTypes(),
            ("ceiling.workflow.json", LinearWorkflow(MaximumOperationalRetryAttempts)));

        await AssertNoErrors(result);
        await Assert.That(CountCooldowns(AllGeneratedSource(result)))
            .IsEqualTo(MaximumOperationalRetryAttempts);
    }

    /// <summary>
    /// One attempt past the ceiling is a build error and does not lower one cooldown per attempt.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_RetryAboveCeiling_IsRejectedBeforeCooldownExpansion()
    {
        const int attempts = MaximumOperationalRetryAttempts + 1;
        var result = RunGenerator(
            StepTypes(),
            ("over-ceiling.workflow.json", LinearWorkflow(attempts)));

        await AssertAttemptCountRefused(result, attempts);
    }

    /// <summary>
    /// The reported attack: a huge <c>maxAttempts</c>, a valid <c>PT1S</c> delay, and no
    /// backoff multiplier. Import must reject it before the worker emitter allocates one
    /// cooldown argument per attempt.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_HugeRetryWithOmittedMultiplier_DoesNotExpandOneCooldownPerAttempt()
    {
        var result = RunGenerator(
            StepTypes(),
            ("bomb.workflow.json", LinearWorkflow(UnboundedAttemptCount)));

        await AssertAttemptCountRefused(result, UnboundedAttemptCount);
    }

    /// <summary>
    /// A fork-path step is mapped by the same configuration bridge as a top-level step and
    /// then lowered by the same worker emitter. A count above the ceiling on that step alone
    /// must be refused.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_ForkPathRetryAboveCeiling_IsRejectedBeforeCooldownExpansion()
    {
        const int attempts = MaximumOperationalRetryAttempts + 1;
        var result = RunGenerator(ForkStepTypes(), ("fork-retry.workflow.json", ForkWorkflow(attempts)));

        await AssertAttemptCountRefused(result, attempts);
    }

    /// <summary>
    /// A low-confidence handler step carries its own retry configuration through the same
    /// bridge. A count above the ceiling there must be refused before cooldown expansion.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_ConfidenceHandlerRetryAboveCeiling_IsRejectedBeforeCooldownExpansion()
    {
        const int attempts = MaximumOperationalRetryAttempts + 1;
        var result = RunGenerator(
            ConfidenceStepTypes(),
            ("confidence-retry.workflow.json", ConfidenceWorkflow(attempts)));

        await AssertAttemptCountRefused(result, attempts);
    }

    /// <summary>
    /// A C# <c>WithRetry(n, delay)</c> literal of three attempts lowers one cooldown per attempt.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CSharpWorkflow_LegalRetry_LowersOneCooldownPerAttempt()
    {
        var result = RunGenerator(CSharpWorkflow(3));

        await AssertNoErrors(result);
        await Assert.That(CountCooldowns(AllGeneratedSource(result))).IsEqualTo(3);
    }

    /// <summary>
    /// A C# <c>WithRetry</c> literal above the ceiling is a build error and does not expand
    /// one cooldown per attempt. Resilience parsing feeds the same emitter as JSON import.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CSharpWorkflow_RetryAboveCeiling_IsRejectedBeforeCooldownExpansion()
    {
        const int attempts = MaximumOperationalRetryAttempts + 1;
        var result = RunGenerator(CSharpWorkflow(attempts));

        await AssertAttemptCountRefused(result, attempts);
    }

    /// <summary>
    /// A huge C# <c>WithRetry</c> literal must not make generation allocate one cooldown per attempt.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CSharpWorkflow_HugeRetry_DoesNotExpandOneCooldownPerAttempt()
    {
        var result = RunGenerator(CSharpWorkflow(UnboundedAttemptCount));

        await AssertAttemptCountRefused(result, UnboundedAttemptCount);
    }

    /// <summary>
    /// The cooldown builder, given a retry whose multiplier was left unset, must refuse to
    /// allocate one argument per attempt once the count exceeds the ceiling.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Emitter_HugeRetryWithUnsetMultiplier_DoesNotAllocateOneArgumentPerAttempt()
    {
        await AssertEmitterRefuses(new RetryModel(
            MaxAttempts: UnboundedAttemptCount,
            InitialDelay: TimeSpan.FromSeconds(1)));
    }

    /// <summary>
    /// An explicit multiplier of 1 takes the same non-growing branch as an omitted multiplier
    /// and must still refuse a huge attempt count.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Emitter_HugeRetryWithUnitMultiplier_DoesNotAllocateOneArgumentPerAttempt()
    {
        await AssertEmitterRefuses(new RetryModel(
            MaxAttempts: UnboundedAttemptCount,
            InitialDelay: TimeSpan.FromSeconds(1),
            BackoffMultiplier: 1.0));
    }

    /// <summary>
    /// A backoff multiplier and a max-delay cap bound the delay value, not the number of
    /// arguments. A huge attempt count must still be refused before one argument is allocated
    /// per attempt. An overflow thrown from inside that loop is not a refusal.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Emitter_HugeRetryWithBackoffAndMaxDelay_DoesNotAllocateOneArgumentPerAttempt()
    {
        await AssertEmitterRefuses(new RetryModel(
            MaxAttempts: UnboundedAttemptCount,
            InitialDelay: TimeSpan.FromSeconds(1),
            BackoffMultiplier: 2.0,
            MaxDelay: TimeSpan.FromSeconds(1)));
    }

    /// <summary>
    /// The same huge count with an explicit backoff still enters the cooldown builder from
    /// JSON import. A delay cap must not be treated as a bound on the attempt loop, and an
    /// overflow inside that loop must not stand in for a build error.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task JsonImport_HugeRetryWithBackoff_IsRejectedBeforeCooldownExpansion()
    {
        var result = RunGenerator(
            StepTypes(),
            ("bomb-backoff.workflow.json", LinearWorkflow(UnboundedAttemptCount, backoffMultiplier: 2)));

        await AssertAttemptCountRefused(result, UnboundedAttemptCount);
    }

    private static async Task AssertEmitterRefuses(RetryModel retry)
    {
        // Warm the emitter so the measurement is the attempt loop, not its first JIT.
        _ = WorkerHandlerEmitter.Emit(ModelWithRetry(new RetryModel(
            MaxAttempts: 1,
            InitialDelay: TimeSpan.FromSeconds(1))));

        string? source = null;
        Exception? thrown = null;
        var before = GC.GetAllocatedBytesForCurrentThread();
        try
        {
            source = WorkerHandlerEmitter.Emit(ModelWithRetry(retry));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            thrown = ex;
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsLessThan(MaximumEmitAllocationBytes)
            .Because("a refusal must happen before one cooldown string is allocated per attempt.");
        if (thrown is not null)
        {
            await Assert.That(thrown).IsNotAssignableTo<OverflowException>()
                .Because("an overflow thrown from the attempt loop is the unbounded expansion, not a refusal.");
            return;
        }

        await Assert.That(CountCooldowns(source!)).IsLessThanOrEqualTo(MaximumOperationalRetryAttempts)
            .Because("the emitted schedule must not contain one cooldown per requested attempt.");
        await Assert.That(source!.Length).IsLessThan(200_000)
            .Because("the generated handler must stay bounded when the attempt count is not.");
    }

    private static async Task AssertAttemptCountRefused(GeneratorDriverRunResult result, int attempts)
    {
        var generated = AllGeneratedSource(result);
        await Assert.That(CountCooldowns(generated)).IsLessThanOrEqualTo(MaximumOperationalRetryAttempts)
            .Because("generation must not write one cooldown argument per requested attempt.");
        await Assert.That(generated.Length).IsLessThan(200_000)
            .Because("a refused retry count must not leave a giant generated tree behind.");

        var attemptText = attempts.ToString(CultureInfo.InvariantCulture);
        var refused = result.Diagnostics.Any(diagnostic =>
            diagnostic.Severity == DiagnosticSeverity.Error
            && diagnostic.GetMessage().Contains("maxAttempts", StringComparison.OrdinalIgnoreCase)
            && diagnostic.GetMessage().Contains(attemptText, StringComparison.Ordinal));
        await Assert.That(refused).IsTrue()
            .Because(
                "the attempt count must be rejected with a build error that names maxAttempts and the supplied count. Diagnostics: "
                + Describe(result));
    }

    private static async Task AssertNoErrors(GeneratorDriverRunResult result)
    {
        var errors = result.Diagnostics
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .Select(static diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage())
            .ToArray();
        await Assert.That(errors).IsEmpty();
    }

    private static WorkflowModel ModelWithRetry(RetryModel retry)
    {
        var step = StepModel.Create(
            "FlakyStep",
            "TestNamespace.FlakyStep",
            retry: retry);
        return new WorkflowModel(
            WorkflowName: "retry-bound",
            PascalName: "RetryBound",
            Namespace: "TestNamespace",
            StepNames: [step.StepName],
            StateTypeName: "FlowState",
            Steps: [step]);
    }

    private static int CountCooldowns(string source)
    {
        var count = 0;
        var index = 0;
        while ((index = source.IndexOf(CooldownToken, index, StringComparison.Ordinal)) >= 0)
        {
            count++;
            index += CooldownToken.Length;
        }

        return count;
    }

    private static string AllGeneratedSource(GeneratorDriverRunResult result)
    {
        var builder = new StringBuilder();
        foreach (var tree in result.GeneratedTrees)
        {
            builder.Append(tree.GetText());
        }

        return builder.ToString();
    }

    private static string Describe(GeneratorDriverRunResult result)
    {
        if (result.Diagnostics.IsEmpty)
        {
            return "(none)";
        }

        return string.Join(
            " | ",
            result.Diagnostics.Select(static diagnostic => diagnostic.Id + ": " + diagnostic.GetMessage()));
    }

    private static GeneratorDriverRunResult RunGenerator(
        string source,
        params (string Path, string Content)[] additionalFiles)
    {
        var compilation = CSharpCompilation.Create(
            assemblyName: "RetryBoundTestAssembly",
            syntaxTrees: [CSharpSyntaxTree.ParseText(source)],
            references: GeneratorTestHelper.GetCompileGraphReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var texts = additionalFiles
            .Select(static file => (AdditionalText)new InMemoryAdditionalText(file.Path, file.Content))
            .ToArray();

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: texts);
        return driver.RunGenerators(compilation).GetRunResult();
    }

    private static string LinearWorkflow(int maxAttempts, double? backoffMultiplier = null)
    {
        var multiplier = backoffMultiplier is null
            ? string.Empty
            : $", \"backoffMultiplier\": {backoffMultiplier.Value.ToString(CultureInfo.InvariantCulture)}, \"maxDelay\": \"PT1S\"";
        return $$"""
        {
          "schemaVersion": "1.0",
          "name": "retry-bound-linear",
          "steps": [
            {
              "kind": "skill",
              "stepId": "s1",
              "stepName": "Work",
              "isTerminal": false,
              "stepType": "WorkStep",
              "configuration": {
                "retry": { "maxAttempts": {{maxAttempts}}, "initialDelay": "PT1S"{{multiplier}} }
              }
            },
            { "kind": "skill", "stepId": "s2", "stepName": "Done", "isTerminal": true, "stepType": "DoneStep" }
          ],
          "transitions": [
            { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": true }
          ],
          "branchPoints": [],
          "loops": [],
          "forkPoints": [],
          "failureHandlers": [],
          "approvalPoints": [],
          "entryStepId": "s1",
          "terminalStepId": "s2"
        }
        """;
    }

    private static string ForkWorkflow(int maxAttempts) => $$"""
        {
          "schemaVersion": "1.0",
          "name": "retry-bound-fork",
          "steps": [
            { "kind": "skill", "stepId": "s1", "stepName": "ForkStart", "isTerminal": false, "stepType": "ForkStart" },
            { "kind": "skill", "stepId": "s4", "stepName": "ForkJoin", "isTerminal": false, "stepType": "ForkJoin" },
            { "kind": "skill", "stepId": "s5", "stepName": "ForkEnd", "isTerminal": true, "stepType": "ForkEnd" }
          ],
          "transitions": [
            { "transitionId": "t1", "fromStepId": "s4", "toStepId": "s5", "isDefault": true }
          ],
          "branchPoints": [],
          "loops": [],
          "forkPoints": [
            {
              "forkPointId": "f1",
              "fromStepId": "s1",
              "paths": [
                {
                  "pathId": "p0",
                  "pathIndex": 0,
                  "steps": [
                    {
                      "kind": "skill",
                      "stepId": "s2",
                      "stepName": "ForkLeft",
                      "isTerminal": false,
                      "stepType": "ForkLeft",
                      "configuration": {
                        "retry": { "maxAttempts": {{maxAttempts}}, "initialDelay": "PT1S" }
                      }
                    }
                  ]
                },
                {
                  "pathId": "p1",
                  "pathIndex": 1,
                  "steps": [
                    { "kind": "skill", "stepId": "s3", "stepName": "ForkRight", "isTerminal": false, "stepType": "ForkRight" }
                  ]
                }
              ],
              "joinStepId": "s4"
            }
          ],
          "failureHandlers": [],
          "approvalPoints": [],
          "entryStepId": "s1",
          "terminalStepId": "s5"
        }
        """;

    private static string ConfidenceWorkflow(int maxAttempts) => $$"""
        {
          "schemaVersion": "1.0",
          "name": "retry-bound-confidence",
          "steps": [
            {
              "kind": "skill",
              "stepId": "s1",
              "stepName": "ConfStart",
              "isTerminal": false,
              "stepType": "ConfStart",
              "configuration": {
                "confidenceThreshold": 0.5,
                "onLowConfidence": {
                  "handlerId": "risk-handler",
                  "handlerSteps": [
                    {
                      "kind": "skill",
                      "stepId": "risk",
                      "stepName": "ConfRisk",
                      "isTerminal": true,
                      "stepType": "ConfRisk",
                      "configuration": {
                        "retry": { "maxAttempts": {{maxAttempts}}, "initialDelay": "PT1S" }
                      }
                    }
                  ],
                  "isTerminal": true
                }
              }
            },
            { "kind": "skill", "stepId": "s2", "stepName": "ConfEnd", "isTerminal": true, "stepType": "ConfEnd" }
          ],
          "transitions": [
            { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": true }
          ],
          "branchPoints": [],
          "loops": [],
          "forkPoints": [],
          "failureHandlers": [],
          "approvalPoints": [],
          "entryStepId": "s1",
          "terminalStepId": "s2"
        }
        """;

    private static string StepTypes() => """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;

        namespace RetryBoundNs;

        [WorkflowState]
        public sealed record RetryState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class WorkStep : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class DoneStep : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }
        """;

    private static string ForkStepTypes() => """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;

        namespace RetryBoundNs;

        [WorkflowState]
        public sealed record RetryState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class ForkStart : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ForkLeft : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ForkRight : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ForkJoin : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ForkEnd : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }
        """;

    private static string ConfidenceStepTypes() => """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;

        namespace RetryBoundNs;

        [WorkflowState]
        public sealed record RetryState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class ConfStart : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ConfRisk : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class ConfEnd : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }
        """;

    private static string CSharpWorkflow(int maxAttempts) => $$"""
        using System;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Steps;

        namespace RetryBoundNs;

        [WorkflowState]
        public sealed record RetryState : IWorkflowState
        {
            public System.Guid WorkflowId { get; init; }
        }

        public sealed class WorkStep : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        public sealed class DoneStep : IWorkflowStep<RetryState>
        {
            public Task<StepResult<RetryState>> ExecuteAsync(RetryState s, StepContext c, CancellationToken ct)
                => Task.FromResult(StepResult<RetryState>.FromState(s));
        }

        [Workflow("retry-bound-csharp")]
        public static partial class RetryBoundWorkflowDefinition
        {
            public static WorkflowDefinition<RetryState> Definition => Workflow<RetryState>
                .Create("retry-bound-csharp")
                .StartWith<WorkStep>(step => step.WithRetry({{maxAttempts}}, TimeSpan.FromSeconds(1)))
                .Finally<DoneStep>();
        }
        """;

    /// <summary>An in-memory additional file the import front-end reads by path suffix.</summary>
    private sealed class InMemoryAdditionalText : AdditionalText
    {
        private readonly SourceText text;

        public InMemoryAdditionalText(string path, string content)
        {
            this.Path = path;
            this.text = SourceText.From(content, Encoding.UTF8);
        }

        public override string Path { get; }

        public override SourceText? GetText(CancellationToken cancellationToken = default) => this.text;
    }
}
