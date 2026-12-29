// =============================================================================
// <copyright file="ForkEdgeFixtureTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using NJsonSchema;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Contracts.SchemaDiff;

namespace Bifrost.Tests.FixtureExport;

/// <summary>
/// Wire-contract export and schema-diff conformance tests for <c>DiagnosticForkDefinition</c>
/// on <c>WorkflowDefinitionV1</c>.
/// </summary>
[Property("Category", "FixtureExport")]
[NotInParallel("fixture-export-fork")]
public sealed class ForkEdgeFixtureTests
{
    private const string ForkTag = "diagnosticFork";

    private static string ForkFixturesDir =>
        Path.Combine(FixturePaths.RepoRoot, "artifacts", "builder-fixtures-fork");

    private static IReadOnlyList<WorkflowCorpus.Case> ForkEdgeCases()
    {
        var cases = new List<WorkflowCorpus.Case>();
        var triggers = new[]
        {
            ForkTrigger.RatificationFailure,
            ForkTrigger.GateContradiction,
            ForkTrigger.OperatorExplicit,
        };

        for (var i = 0; i < triggers.Length; i++)
        {
            var trigger = triggers[i];
            var anchorId = $"Anchor{i}";
            var endId = $"complete-{i}";
            cases.Add(new WorkflowCorpus.Case(
                ForkTag,
                $"fork-single-{trigger}",
                WorkflowCorpus.Root(
                    $"fork-single-{i}",
                    [WorkflowCorpus.Step(anchorId, "ValidateStep"), WorkflowCorpus.Step(endId, "CompleteStep", isTerminal: true)],
                    [WorkflowCorpus.Edge($"tx-{i}", anchorId, endId)],
                    diagnosticForks:
                    [
                        new DiagnosticForkDefinition
                        {
                            AnchorStepIds = [anchorId],
                            PermittedTriggers =
                            [
                                new PermittedForkTrigger
                                {
                                    Trigger = trigger,
                                    RequiredEvidenceFields = [$"evidenceField{i}"],
                                },
                            ],
                            CompensationSeed = $"CompensationSeed{i}",
                            MaxForks = i + 1,
                        },
                    ])));
        }

        cases.Add(new WorkflowCorpus.Case(
            ForkTag,
            "fork-multi-anchor",
            WorkflowCorpus.Root(
                "fork-multi-anchor",
                [
                    WorkflowCorpus.Step("RatifyDeployment", "ValidateStep"),
                    WorkflowCorpus.Step("ApproveRollout", "ProcessStep"),
                    WorkflowCorpus.Step("SealVerdict", "CompleteStep", isTerminal: true),
                ],
                [
                    WorkflowCorpus.Edge("tx-1", "RatifyDeployment", "ApproveRollout"),
                    WorkflowCorpus.Edge("tx-2", "ApproveRollout", "SealVerdict"),
                ],
                diagnosticForks:
                [
                    new DiagnosticForkDefinition
                    {
                        AnchorStepIds = ["RatifyDeployment", "ApproveRollout", "SealVerdict"],
                        PermittedTriggers =
                        [
                            new PermittedForkTrigger
                            {
                                Trigger = ForkTrigger.RatificationFailure,
                                RequiredEvidenceFields = ["provisionalStampEventId"],
                            },
                        ],
                        CompensationSeed = "RollbackProvisionalStamp",
                        MaxForks = 3,
                    },
                ])));

        cases.Add(new WorkflowCorpus.Case(
            ForkTag,
            "fork-multi-trigger",
            WorkflowCorpus.Root(
                "fork-multi-trigger",
                [
                    WorkflowCorpus.Step("Ratify", "ValidateStep"),
                    WorkflowCorpus.Step("Complete", "CompleteStep", isTerminal: true),
                ],
                [WorkflowCorpus.Edge("tx-1", "Ratify", "Complete")],
                diagnosticForks:
                [
                    new DiagnosticForkDefinition
                    {
                        AnchorStepIds = ["Ratify"],
                        PermittedTriggers =
                        [
                            new PermittedForkTrigger
                            {
                                Trigger = ForkTrigger.RatificationFailure,
                                RequiredEvidenceFields = ["provisionalStampEventId"],
                            },
                            new PermittedForkTrigger
                            {
                                Trigger = ForkTrigger.GateContradiction,
                                RequiredEvidenceFields = ["leftGateId", "rightGateId"],
                            },
                        ],
                        CompensationSeed = "RollbackRatification",
                        MaxForks = 5,
                    },
                ])));

        cases.Add(new WorkflowCorpus.Case(
            ForkTag,
            "fork-two-edges",
            WorkflowCorpus.Root(
                "fork-two-edges",
                [
                    WorkflowCorpus.Step("StepA", "ValidateStep"),
                    WorkflowCorpus.Step("StepB", "ProcessStep"),
                    WorkflowCorpus.Step("Complete", "CompleteStep", isTerminal: true),
                ],
                [
                    WorkflowCorpus.Edge("tx-1", "StepA", "StepB"),
                    WorkflowCorpus.Edge("tx-2", "StepB", "Complete"),
                ],
                diagnosticForks:
                [
                    new DiagnosticForkDefinition
                    {
                        AnchorStepIds = ["StepA"],
                        PermittedTriggers =
                        [
                            new PermittedForkTrigger
                            {
                                Trigger = ForkTrigger.RatificationFailure,
                                RequiredEvidenceFields = ["eventId"],
                            },
                        ],
                        CompensationSeed = "SeedA",
                        MaxForks = 2,
                    },
                    new DiagnosticForkDefinition
                    {
                        AnchorStepIds = ["StepB"],
                        PermittedTriggers =
                        [
                            new PermittedForkTrigger
                            {
                                Trigger = ForkTrigger.OperatorExplicit,
                                RequiredEvidenceFields = ["operatorId"],
                            },
                        ],
                        CompensationSeed = "SeedB",
                        MaxForks = 4,
                    },
                ])));

        return cases;
    }

    [Test]
    public async Task ForkEdgeFixtures_Export_AndValidateAgainst_WorkflowDefinitionV1Schema()
    {
        var cases = ForkEdgeCases();
        await Assert.That(cases.Count).IsGreaterThan(0);

        var manifest = FixtureExporter.Export(cases, ForkFixturesDir);
        await Assert.That(manifest.Count).IsEqualTo(cases.Count);

        foreach (var entry in manifest.Fixtures)
        {
            await Assert.That(entry.Tag).IsEqualTo(ForkTag);
            var path = Path.Combine(ForkFixturesDir, entry.Path);
            await Assert.That(File.Exists(path)).IsTrue();
        }

        var schemaJson = await File.ReadAllTextAsync(FixturePaths.WorkflowSchemaPath);
        var schema = await JsonSchema.FromJsonAsync(schemaJson);

        var failures = new List<string>();
        foreach (var entry in manifest.Fixtures)
        {
            var json = await File.ReadAllTextAsync(Path.Combine(ForkFixturesDir, entry.Path));
            var errors = schema.Validate(json);
            if (errors.Count > 0)
            {
                ProcessEntry(failures, entry, errors);
            }
        }

        await Assert.That(failures.Count).IsEqualTo(0);

        static void ProcessEntry(
            List<string> failures,
            FixtureExporter.ManifestEntry entry,
            ICollection<NJsonSchema.Validation.ValidationError> errors)
        {
            failures.Add($"{entry.Name}: {string.Join("; ", errors.Select(e => e.ToString()))}");
        }
    }

    [Test]
    public async Task ForkEdge_FullySpecified_RoundTripsEveryFieldOnWire()
    {
        var v1 = WorkflowCorpus.Root(
            "fork-roundtrip",
            [
                WorkflowCorpus.Step("RatifyDeployment", "ValidateStep"),
                WorkflowCorpus.Step("SealVerdict", "CompleteStep", isTerminal: true),
            ],
            [WorkflowCorpus.Edge("tx-1", "RatifyDeployment", "SealVerdict")],
            diagnosticForks:
            [
                new DiagnosticForkDefinition
                {
                    AnchorStepIds = ["RatifyDeployment", "SealVerdict"],
                    PermittedTriggers =
                    [
                        new PermittedForkTrigger
                        {
                            Trigger = ForkTrigger.RatificationFailure,
                            RequiredEvidenceFields = ["provisionalStampEventId"],
                        },
                        new PermittedForkTrigger
                        {
                            Trigger = ForkTrigger.GateContradiction,
                            RequiredEvidenceFields = ["leftGateId", "rightGateId"],
                        },
                    ],
                    CompensationSeed = "RollbackProvisionalStamp",
                    MaxForks = 4,
                },
            ]);

        var json = ContractsJson.Serialize(v1);
        await Assert.That(json.Contains("\"diagnosticForks\"", StringComparison.Ordinal)).IsTrue();
        await Assert.That(json.Contains("RollbackProvisionalStamp", StringComparison.Ordinal)).IsTrue();
        await Assert.That(json.Contains("\"ratification_failure\"", StringComparison.Ordinal)).IsTrue();
        await Assert.That(json.Contains("\"gate_contradiction\"", StringComparison.Ordinal)).IsTrue();
        await Assert.That(json.Contains("leftGateId", StringComparison.Ordinal)).IsTrue();
    }

    [Test]
    public async Task AddingDiagnosticForksSlot_ToBundledFixtureGateSchema_IsNonBreaking()
    {
        var emitted = await File.ReadAllTextAsync(FixturePaths.WorkflowSchemaPath);

        using var doc = JsonDocument.Parse(emitted);
        await Assert.That(doc.RootElement.GetProperty("properties").TryGetProperty("diagnosticForks", out _))
            .IsTrue();

        var before = RemoveRootProperty(emitted, "diagnosticForks");
        var result = JsonSchemaDiff.Compare(before, emitted);

        await Assert.That(result.HasBreakingChanges).IsFalse();
        await Assert.That(result.Severity).IsEqualTo(ChangeSeverity.NonBreaking);
        await Assert.That(result.Changes)
            .Contains(c => c.Severity == ChangeSeverity.NonBreaking
                && c.Description.Contains("diagnosticForks", StringComparison.Ordinal));
    }

    private static string RemoveRootProperty(string schemaJson, string name)
    {
        var node = System.Text.Json.Nodes.JsonNode.Parse(schemaJson)!;
        node["properties"]!.AsObject().Remove(name);
        return node.ToJsonString();
    }
}
