// =============================================================================
// <copyright file="WorkflowCorpus.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Xml;

using Bifrost.Contracts.Generated;

namespace Bifrost.Tests.FixtureExport;

/// <summary>
/// Wire-contract fixture corpus spanning all eight combinator families for
/// <c>WorkflowDefinitionV1</c> schema and cross-product Zod conformance testing.
/// </summary>
internal static class WorkflowCorpus
{
    /// <summary>The eight combinator-coverage tags the corpus must span.</summary>
    public static readonly string[] Tags =
    [
        "startWith", "then", "branch", "repeatUntil",
        "fork-join", "awaitApproval", "onFailure", "config",
    ];

    /// <summary>A single corpus case: a named, tagged wire workflow contract.</summary>
    public sealed record Case(string Tag, string Name, WorkflowDefinitionV1 Contract);

    /// <summary>Builds every corpus case (≥100 across all eight tags).</summary>
    public static IReadOnlyList<Case> All()
    {
        var cases = new List<Case>();
        cases.AddRange(StartWithCases());
        cases.AddRange(ThenCases());
        cases.AddRange(BranchCases());
        cases.AddRange(RepeatUntilCases());
        cases.AddRange(ForkJoinCases());
        cases.AddRange(AwaitApprovalCases());
        cases.AddRange(OnFailureCases());
        cases.AddRange(ConfigCases());
        return cases;
    }

    internal static HandlerStep Step(
        string stepId,
        string stepType,
        string? instanceName = null,
        bool isTerminal = false,
        StepConfigurationDefinition? configuration = null) =>
        new()
        {
            StepId = stepId,
            StepName = instanceName ?? stepType.Replace("Step", string.Empty, StringComparison.Ordinal),
            StepType = stepType,
            InstanceName = instanceName,
            IsTerminal = isTerminal,
            Configuration = configuration,
        };

    internal static TransitionDefinition Edge(string id, string from, string to, bool isDefault = true) =>
        new()
        {
            TransitionId = id,
            FromStepId = from,
            ToStepId = to,
            IsDefault = isDefault,
        };

    internal static WorkflowDefinitionV1 Root(
        string name,
        IReadOnlyList<StepDefinition> steps,
        IReadOnlyList<TransitionDefinition> transitions,
        IReadOnlyList<BranchPointDefinition>? branches = null,
        IReadOnlyList<LoopDefinition>? loops = null,
        IReadOnlyList<ForkPointDefinition>? forks = null,
        IReadOnlyList<FailureHandlerDefinition>? failures = null,
        IReadOnlyList<ApprovalDefinition>? approvals = null,
        IReadOnlyList<DiagnosticForkDefinition>? diagnosticForks = null) =>
        new()
        {
            SchemaVersion = "1.0",
            Name = name,
            EntryStepId = steps.Count > 0 ? ((HandlerStep)steps[0]).StepId : null,
            TerminalStepId = steps.Count > 0 ? ((HandlerStep)steps[^1]).StepId : null,
            Steps = steps,
            Transitions = transitions,
            BranchPoints = branches ?? [],
            Loops = loops ?? [],
            ForkPoints = forks ?? [],
            FailureHandlers = failures ?? [],
            ApprovalPoints = approvals ?? [],
            DiagnosticForks = diagnosticForks,
        };

    private static IEnumerable<Case> StartWithCases()
    {
        for (var i = 0; i < 14; i++)
        {
            var entryId = $"validate-{i}";
            var endId = $"complete-{i}";
            yield return new Case(
                "startWith",
                $"startWith-plain-{i:D2}",
                Root(
                    $"sw-plain-{i}",
                    [Step(entryId, "ValidateStep"), Step(endId, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-{i}", entryId, endId)]));

            yield return new Case(
                "startWith",
                $"startWith-named-{i:D2}",
                Root(
                    $"sw-named-{i}",
                    [Step(entryId, "ValidateStep", $"Entry{i}"), Step(endId, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-named-{i}", entryId, endId)]));
        }
    }

    private static IEnumerable<Case> ThenCases()
    {
        for (var len = 1; len <= 13; len++)
        {
            yield return new Case("then", $"then-chain-{len:D2}", BuildChain($"then-{len}", len));

            var s0 = $"validate-{len}";
            var s1 = $"process-{len}";
            var s2 = $"notify-{len}";
            var s3 = $"complete-{len}";
            yield return new Case(
                "then",
                $"then-named-{len:D2}",
                Root(
                    $"then-named-{len}",
                    [
                        Step(s0, "ValidateStep"),
                        Step(s1, "ProcessStep", $"Process{len}"),
                        Step(s2, "NotifyStep", $"Notify{len}"),
                        Step(s3, "CompleteStep", isTerminal: true),
                    ],
                    [
                        Edge($"tx-a-{len}", s0, s1),
                        Edge($"tx-b-{len}", s1, s2),
                        Edge($"tx-c-{len}", s2, s3),
                    ]));
        }
    }

    private static IEnumerable<Case> BranchCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var entry = $"validate-{i}";
            var autoStep = Step($"auto-{i}", "AutoProcessStep");
            var manualStep = Step($"manual-{i}", "ManualProcessStep");
            var notifyStep = Step($"notify-{i}", "NotifyStep");
            var end = $"complete-{i}";

            yield return new Case(
                "branch",
                $"branch-two-{i:D2}",
                Root(
                    $"branch-two-{i}",
                    [Step(entry, "ValidateStep"), autoStep, manualStep, Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-{i}", entry, end)],
                    branches:
                    [
                        new BranchPointDefinition
                        {
                            BranchPointId = $"bp-two-{i}",
                            FromStepId = entry,
                            RejoinStepId = end,
                            Paths =
                            [
                                new BranchPathDefinition
                                {
                                    PathId = $"bp-two-auto-{i}",
                                    ConditionDescription = "ProcessingMode == Auto",
                                    Steps = [autoStep],
                                    IsTerminal = false,
                                },
                                new BranchPathDefinition
                                {
                                    PathId = $"bp-two-other-{i}",
                                    ConditionDescription = "Otherwise",
                                    Steps = [manualStep],
                                    IsTerminal = false,
                                },
                            ],
                        },
                    ]));

            yield return new Case(
                "branch",
                $"branch-single-{i:D2}",
                Root(
                    $"branch-single-{i}",
                    [Step(entry, "ValidateStep"), autoStep, notifyStep, Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-single-{i}", entry, end)],
                    branches:
                    [
                        new BranchPointDefinition
                        {
                            BranchPointId = $"bp-single-{i}",
                            FromStepId = entry,
                            RejoinStepId = end,
                            Paths =
                            [
                                new BranchPathDefinition
                                {
                                    PathId = $"bp-single-auto-{i}",
                                    ConditionDescription = "ProcessingMode == Auto",
                                    Steps = [autoStep, notifyStep],
                                    IsTerminal = false,
                                },
                            ],
                        },
                    ]));
        }
    }

    private static IEnumerable<Case> RepeatUntilCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var maxIter = (i % 9) + 2;
            var entry = $"validate-{i}";
            var critique = Step($"critique-{i}", "CritiqueStep");
            var refine = Step($"refine-{i}", "RefineStep");
            var end = $"complete-{i}";

            yield return new Case(
                "repeatUntil",
                $"loop-single-{i:D2}",
                Root(
                    $"loop-single-{i}",
                    [Step(entry, "ValidateStep"), critique, Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-loop-{i}", entry, end)],
                    loops:
                    [
                        new LoopDefinition
                        {
                            LoopId = $"loop-s-{i}",
                            LoopName = $"Refine{i}",
                            FromStepId = entry,
                            MaxIterations = maxIter,
                            BodySteps = [critique],
                            ContinuationStepId = end,
                        },
                    ]));

            yield return new Case(
                "repeatUntil",
                $"loop-multi-{i:D2}",
                Root(
                    $"loop-multi-{i}",
                    [Step(entry, "ValidateStep"), critique, refine, Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-loopm-{i}", entry, end)],
                    loops:
                    [
                        new LoopDefinition
                        {
                            LoopId = $"loop-m-{i}",
                            LoopName = $"RefineMulti{i}",
                            FromStepId = entry,
                            MaxIterations = maxIter,
                            BodySteps = [critique, refine],
                            ContinuationStepId = end,
                        },
                    ]));
        }
    }

    private static IEnumerable<Case> ForkJoinCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var entry = $"validate-{i}";
            var autoStep = Step($"auto-{i}", "AutoProcessStep");
            var manualStep = Step($"manual-{i}", "ManualProcessStep");
            var notifyStep = Step($"notify-{i}", "NotifyStep");
            var join2 = $"join2-{i}";
            var join3 = $"join3-{i}";
            var end = $"complete-{i}";

            yield return new Case(
                "fork-join",
                $"fork-two-{i:D2}",
                Root(
                    $"fork-two-{i}",
                    [Step(entry, "ValidateStep"), autoStep, manualStep, Step(join2, "NotifyStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-f2-{i}", join2, end)],
                    forks:
                    [
                        new ForkPointDefinition
                        {
                            ForkPointId = $"fp-two-{i}",
                            FromStepId = entry,
                            JoinStepId = join2,
                            Paths =
                            [
                                new ForkPathDefinition { PathId = $"fp2-0-{i}", PathIndex = 0, Steps = [autoStep] },
                                new ForkPathDefinition { PathId = $"fp2-1-{i}", PathIndex = 1, Steps = [manualStep] },
                            ],
                        },
                    ]));

            yield return new Case(
                "fork-join",
                $"fork-three-{i:D2}",
                Root(
                    $"fork-three-{i}",
                    [Step(entry, "ValidateStep"), autoStep, manualStep, notifyStep, Step(join3, "RefineStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-f3-{i}", join3, end)],
                    forks:
                    [
                        new ForkPointDefinition
                        {
                            ForkPointId = $"fp-three-{i}",
                            FromStepId = entry,
                            JoinStepId = join3,
                            Paths =
                            [
                                new ForkPathDefinition { PathId = $"fp3-0-{i}", PathIndex = 0, Steps = [autoStep] },
                                new ForkPathDefinition { PathId = $"fp3-1-{i}", PathIndex = 1, Steps = [manualStep] },
                                new ForkPathDefinition { PathId = $"fp3-2-{i}", PathIndex = 2, Steps = [notifyStep] },
                            ],
                        },
                    ]));
        }
    }

    private static IEnumerable<Case> AwaitApprovalCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var entry = $"validate-{i}";
            var proc = $"process-{i}";
            var end = $"complete-{i}";

            yield return new Case(
                "awaitApproval",
                $"approval-context-{i:D2}",
                Root(
                    $"approval-context-{i}",
                    [Step(entry, "ValidateStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-ap1-{i}", entry, end)],
                    approvals:
                    [
                        new ApprovalDefinition
                        {
                            ApprovalPointId = $"ap-ctx-{i}",
                            ApproverType = "ManagerApprover",
                            PrecedingStepId = entry,
                            HasContext = true,
                        },
                    ]));

            yield return new Case(
                "awaitApproval",
                $"approval-signoff-{i:D2}",
                Root(
                    $"approval-signoff-{i}",
                    [Step(entry, "ValidateStep"), Step(proc, "ProcessStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-ap2a-{i}", entry, proc), Edge($"tx-ap2b-{i}", proc, end)],
                    approvals:
                    [
                        new ApprovalDefinition
                        {
                            ApprovalPointId = $"ap-sign-{i}",
                            ApproverType = "ManagerApprover",
                            PrecedingStepId = proc,
                            HasContext = true,
                        },
                    ]));

            yield return new Case(
                "awaitApproval",
                $"approval-free-{i:D2}",
                Root(
                    $"approval-free-{i}",
                    [Step(entry, "ValidateStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-ap3-{i}", entry, end)],
                    approvals:
                    [
                        new ApprovalDefinition
                        {
                            ApprovalPointId = $"ap-free-{i}",
                            ApproverType = "ReviewerApprover",
                            PrecedingStepId = entry,
                        },
                    ]));
        }
    }

    private static IEnumerable<Case> OnFailureCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var entry = $"validate-{i}";
            var proc = $"process-{i}";
            var end = $"complete-{i}";
            var logStep = Step($"log-{i}", "LogFailureStep");
            var notifyAdmin = Step($"admin-{i}", "NotifyAdminStep");

            yield return new Case(
                "onFailure",
                $"failure-single-{i:D2}",
                Root(
                    $"failure-single-{i}",
                    [Step(entry, "ValidateStep"), Step(proc, "ProcessStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-fs1-{i}", entry, proc), Edge($"tx-fs2-{i}", proc, end)],
                    failures:
                    [
                        new FailureHandlerDefinition
                        {
                            HandlerId = $"fh-single-{i}",
                            Scope = FailureHandlerScope.Workflow,
                            Steps = [logStep],
                            IsTerminal = true,
                        },
                    ]));

            yield return new Case(
                "onFailure",
                $"failure-multi-{i:D2}",
                Root(
                    $"failure-multi-{i}",
                    [Step(entry, "ValidateStep"), Step(proc, "ProcessStep"), Step(end, "CompleteStep", isTerminal: true)],
                    [Edge($"tx-fm1-{i}", entry, proc), Edge($"tx-fm2-{i}", proc, end)],
                    failures:
                    [
                        new FailureHandlerDefinition
                        {
                            HandlerId = $"fh-multi-{i}",
                            Scope = FailureHandlerScope.Workflow,
                            Steps = [logStep, notifyAdmin],
                            IsTerminal = true,
                        },
                    ]));
        }
    }

    private static IEnumerable<Case> ConfigCases()
    {
        for (var i = 0; i < 13; i++)
        {
            var entry = $"validate-{i}";
            var proc = $"process-{i}";
            var end = $"complete-{i}";

            yield return new Case(
                "config",
                $"config-retry-{i:D2}",
                Root(
                    $"config-retry-{i}",
                    [
                        Step(entry, "ValidateStep"),
                        Step(
                            proc,
                            "ProcessStep",
                            configuration: new StepConfigurationDefinition
                            {
                                Retry = new RetryConfiguration { MaxAttempts = (i % 5) + 1 },
                            }),
                        Step(end, "CompleteStep", isTerminal: true),
                    ],
                    [Edge($"tx-cr1-{i}", entry, proc), Edge($"tx-cr2-{i}", proc, end)]));

            yield return new Case(
                "config",
                $"config-confidence-{i:D2}",
                Root(
                    $"config-confidence-{i}",
                    [
                        Step(entry, "ValidateStep"),
                        Step(
                            proc,
                            "ProcessStep",
                            configuration: new StepConfigurationDefinition
                            {
                                ConfidenceThreshold = 0.5 + (i * 0.03),
                                Timeout = XmlConvert.ToString(TimeSpan.FromSeconds(30 + i)),
                            }),
                        Step(end, "CompleteStep", isTerminal: true),
                    ],
                    [Edge($"tx-cc1-{i}", entry, proc), Edge($"tx-cc2-{i}", proc, end)]));
        }
    }

    private static WorkflowDefinitionV1 BuildChain(string name, int length)
    {
        var steps = new List<StepDefinition> { Step("entry", "ValidateStep") };
        var edges = new List<TransitionDefinition>();
        string prev = "entry";
        for (var i = 0; i < length; i++)
        {
            string id = $"step-{i}";
            steps.Add(Step(id, "ProcessStep", $"Step{i}"));
            edges.Add(Edge($"tx-{i}", prev, id));
            prev = id;
        }

        steps.Add(Step("complete", "CompleteStep", isTerminal: true));
        edges.Add(Edge("tx-final", prev, "complete"));
        return Root(name, steps, edges);
    }
}
