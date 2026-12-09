// =============================================================================
// <copyright file="BuilderApiBaselineTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Definitions;
using Bifrost.Services;
using Bifrost.Steps;
using Bifrost.Tests.FixtureExport;

namespace Bifrost.Tests.PublicApi;

/// <summary>
/// Retired-builder and promoted workflow checks on the <c>src/Bifrost</c> PublicAPI baseline. The baseline
/// tracks the whole public surface (U-9); these tests keep the retired 4.0 builder and legacy definition
/// signatures out of it (they shipped as removed in v4.1.0-rc.6) and review the members of the cross-product
/// definition and step types line by line.
/// </summary>
[NotInParallel("PublicAPI.Shipped.txt-mutation")]
public sealed class BuilderApiBaselineTests
{
    private static readonly string[] HistoricalEntrypointFqnPrefixes =
    [
        "Bifrost.Builders.IWorkflowBuilder",
        "Bifrost.Builders.IBranchBuilder",
        "Bifrost.Builders.ILoopBuilder",
        "Bifrost.Builders.IForkJoinBuilder",
        "Bifrost.Builders.IApprovalBuilder",
        "Bifrost.Builders.IFailureBuilder",
        "Bifrost.Builders.IStepConfiguration",
    ];

    private static readonly string[] RetiredShippedTypeDeclarations =
    [
        "Bifrost.Builders.IWorkflowBuilder<TState>",
        "Bifrost.Builders.IBranchBuilder<TState>",
        "Bifrost.Builders.ILoopBuilder<TState>",
        "Bifrost.Builders.IForkJoinBuilder<TState>",
        "Bifrost.Builders.IApprovalBuilder<TState, TApprover>",
        "Bifrost.Builders.IFailureBuilder<TState>",
        "Bifrost.Builders.IStepConfiguration<TState>",
        "Bifrost.Builders.ILoopForkJoinBuilder<TState>",
        "Bifrost.Builders.IApprovalRejectionBuilder<TState>",
        "Bifrost.Builders.IApprovalEscalationBuilder<TState>",
        "Bifrost.Definitions.StepDefinition",
        "Bifrost.Definitions.CompensationConfiguration",
    ];

    private static readonly Type[] TrackedWorkflowTypes =
    [
        typeof(IWorkflow),
        typeof(IWorkflow<>),
        typeof(IncludesWorkflowAttribute<>),
        typeof(WorkflowApprovalItem<>),
        typeof(WorkflowCallItem<,,>),
        typeof(WorkflowCallItem<>),
        typeof(WorkflowDelayItem<>),
        typeof(WorkflowDispatchItem<,,>),
        typeof(WorkflowDispatchItem<>),
        typeof(WorkflowFlowArm<>),
        typeof(WorkflowFlowBranch<>),
        typeof(WorkflowFlowItem<>),
        typeof(WorkflowOutcomeTarget<>),
        typeof(WorkflowParallelItem<>),
        typeof(WorkflowPlan<>),
        typeof(WorkflowPlanCollection),
        typeof(WorkflowRepeatItem<>),
        typeof(WorkflowSignalItem<,>),
        typeof(WorkflowSignalItem<>),
        typeof(WorkflowStepItem<>),
        typeof(WorkflowSwitchCase<>),
        typeof(WorkflowSwitchItem<>),
        typeof(WorkflowTerminalTarget<>),
        typeof(Workflow<>),
        typeof(WorkflowAttribute),
        typeof(VisitPolicy<>),
    ];

    private static readonly string[] ActiveDefinitionFileStems =
    [
        "WorkflowActionReference",
    ];

    private static readonly string[] TrackedStepFileStems =
    [
        "StepContext",
    ];

    private static string CurrentTfm =>
#if NET11_0_OR_GREATER
        "net11.0";
#else
        "net10.0";
#endif

    private static string ShippedBaselinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost", "PublicAPI", CurrentTfm, "PublicAPI.Shipped.txt");

    private static string UnshippedBaselinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost", "PublicAPI", CurrentTfm, "PublicAPI.Unshipped.txt");

    [Test]
    public async Task ShippedBaseline_Exists()
    {
        await Assert.That(File.Exists(ShippedBaselinePath)).IsTrue();
    }

    [Test]
    public async Task RetiredBuilderEntrypoints_AreDeclaredInNeitherBaseline()
    {
        var baselines = (await File.ReadAllLinesAsync(ShippedBaselinePath)).Concat(await File.ReadAllLinesAsync(UnshippedBaselinePath));
        var declared = baselines
            .Select(static line => line.StartsWith("*REMOVED*", StringComparison.Ordinal) ? line["*REMOVED*".Length..] : line)
            .Where(line => HistoricalEntrypointFqnPrefixes.Any(prefix => line.StartsWith(prefix, StringComparison.Ordinal)))
            .ToList();
        await Assert.That(declared).IsEmpty();
    }

    [Test]
    public async Task FourPointZeroRetiresEveryPreviouslyTrackedBuilderAndLegacyDefinitionSignature()
    {
        var baselines = (await File.ReadAllLinesAsync(ShippedBaselinePath)).Concat(await File.ReadAllLinesAsync(UnshippedBaselinePath));
        var retired = baselines
            .Select(static line => line.StartsWith("*REMOVED*", StringComparison.Ordinal) ? line["*REMOVED*".Length..] : line)
            .Where(static line =>
                line.StartsWith("Bifrost.Builders.", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal))
            .ToList();
        await Assert.That(retired).IsEmpty();
    }

    [Test]
    public async Task ActiveDefinitionFiles_Exist()
    {
        foreach (var fileStem in ActiveDefinitionFileStems)
        {
            var path = Path.Combine(
                FixturePaths.RepoRoot,
                "src",
                "Bifrost",
                "Definitions",
                fileStem + ".cs");

            await Assert.That(File.Exists(path)).IsTrue();
        }
    }

    [Test]
    public async Task TrackedStepFiles_Exist()
    {
        foreach (var fileStem in TrackedStepFileStems)
        {
            var path = Path.Combine(
                FixturePaths.RepoRoot,
                "src",
                "Bifrost",
                "Steps",
                fileStem + ".cs");

            await Assert.That(File.Exists(path)).IsTrue();
        }
    }

    [Test]
    public async Task ApiBaselines_DeclareEveryPromotedWorkflowType()
    {
        var shipped = await File.ReadAllTextAsync(ShippedBaselinePath);
        var unshipped = await File.ReadAllTextAsync(UnshippedBaselinePath);
        var removedSet = unshipped
            .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(static line => line.StartsWith("*REMOVED*", StringComparison.Ordinal))
            .Select(static line => line["*REMOVED*".Length..])
            .ToHashSet(StringComparer.Ordinal);

        var declarations = (shipped + "\n" + unshipped)
            .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(line => !line.StartsWith('#') && !line.StartsWith("*REMOVED*", StringComparison.Ordinal) && !line.Contains("->", StringComparison.Ordinal) && !removedSet.Contains(line))
            .ToArray();

        var expected = TrackedWorkflowTypes
            .Select(static type => $"{type.Namespace}.{FormatUnboundGenericName(type)}")
            .Concat(
            [
                typeof(WorkflowActionReference).FullName!,
                typeof(StepContext).FullName!,
            ])
            .ToArray();

        var missing = expected.Where(type => !declarations.Contains(type, StringComparer.Ordinal)).ToArray();
        await Assert.That(missing).IsEmpty();
        await Assert.That(RetiredShippedTypeDeclarations.Where(declarations.Contains).ToArray()).IsEmpty();
    }

    [Test]
    public async Task VisitPolicy_Action_IsInitOnlyActionReference()
    {
        var property = typeof(VisitPolicy<int>).GetProperty(
            nameof(VisitPolicy<int>.Action),
            BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);

        await Assert.That(property).IsNotNull();
        await Assert.That(property!.PropertyType).IsEqualTo(typeof(WorkflowActionReference));
        await Assert.That(property.GetMethod?.IsPublic).IsTrue();
        await Assert.That(property.SetMethod?.IsPublic).IsTrue();
        await Assert.That(property.SetMethod!.ReturnParameter.GetRequiredCustomModifiers())
            .Contains(typeof(IsExternalInit));
    }

    private static readonly string[] ReviewedMemberOwners =
    [
        "Bifrost.Definitions.WorkflowActionReference.",
        "Bifrost.Steps.StepContext.",
    ];

    private static readonly HashSet<string> ReviewedMemberLines = new(StringComparer.Ordinal)
    {
        "Bifrost.Steps.StepContext.CorrelationId.get -> string!",
        "Bifrost.Steps.StepContext.CorrelationId.init -> void",
        "Bifrost.Steps.StepContext.CurrentPhase.get -> string!",
        "Bifrost.Steps.StepContext.CurrentPhase.init -> void",
        "Bifrost.Steps.StepContext.ExecutionId.get -> System.Guid",
        "Bifrost.Steps.StepContext.ExecutionId.init -> void",
        "Bifrost.Steps.StepContext.IsCompensation.get -> bool",
        "Bifrost.Steps.StepContext.RetryCount.get -> int",
        "Bifrost.Steps.StepContext.RetryCount.init -> void",
        "Bifrost.Steps.StepContext.RollbackId.get -> System.Guid?",
        "Bifrost.Steps.StepContext.RollbackId.init -> void",
        "Bifrost.Steps.StepContext.StepName.get -> string!",
        "Bifrost.Steps.StepContext.StepName.init -> void",
        "Bifrost.Steps.StepContext.Timestamp.get -> System.DateTimeOffset",
        "Bifrost.Steps.StepContext.Timestamp.init -> void",
        "Bifrost.Steps.StepContext.WorkflowId.get -> System.Guid",
        "Bifrost.Steps.StepContext.WorkflowId.init -> void",
        "static Bifrost.Steps.StepContext.Create(System.Guid workflowId, string! stepName, string! currentPhase) -> Bifrost.Steps.StepContext!",
        "Bifrost.Definitions.WorkflowActionReference.ActionName.get -> string!",
        "Bifrost.Definitions.WorkflowActionReference.Deconstruct(out string! domainName, out string! objectTypeName, out string! actionName) -> void",
        "Bifrost.Definitions.WorkflowActionReference.DomainName.get -> string!",
        "Bifrost.Definitions.WorkflowActionReference.ObjectTypeName.get -> string!",
        "Bifrost.Definitions.WorkflowActionReference.WorkflowActionReference(string! domainName, string! objectTypeName, string! actionName) -> void",
    };

    [Test]
    public async Task ApiBaselines_DeclareOnlyReviewedMembersOfDefinitionAndStepTypes()
    {
        var shipped = await File.ReadAllTextAsync(ShippedBaselinePath);
        var unshipped = await File.ReadAllTextAsync(UnshippedBaselinePath);
        var baselineLines = (shipped + "\n" + unshipped)
            .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(static line => !line.StartsWith("*REMOVED*", StringComparison.Ordinal));

        var (unreviewed, missing) = ReviewMemberLines(baselineLines);

        await Assert.That(unreviewed).IsEmpty();
        await Assert.That(missing).IsEmpty();
    }

    [Test]
    public async Task ReviewMemberLines_ReportsAnUnreviewedMemberAndAMissingReviewedMember()
    {
        const string injected = "Bifrost.Steps.StepContext.Unreviewed.get -> int";
        var reviewed = ReviewedMemberLines.ToList();
        var dropped = reviewed[0];
        var mutated = reviewed.Skip(1).Append(injected).ToArray();

        var (unreviewed, missing) = ReviewMemberLines(mutated);

        await Assert.That(unreviewed).IsEquivalentTo([injected]);
        await Assert.That(missing).IsEquivalentTo([dropped]);

        var (cleanUnreviewed, cleanMissing) = ReviewMemberLines(reviewed);
        await Assert.That(cleanUnreviewed).IsEmpty();
        await Assert.That(cleanMissing).IsEmpty();
    }

    private static (IReadOnlyList<string> Unreviewed, IReadOnlyList<string> Missing) ReviewMemberLines(
        IEnumerable<string> baselineLines)
    {
        var memberLines = baselineLines
            .Select(static line => line.Trim())
            .Where(static line => line.Length > 0 && !line.StartsWith('#') && line.Contains("->", StringComparison.Ordinal))
            .Where(static line =>
            {
                var bare = line.StartsWith("static ", StringComparison.Ordinal) ? line["static ".Length..] : line;
                return ReviewedMemberOwners.Any(owner => bare.StartsWith(owner, StringComparison.Ordinal));
            })
            .ToHashSet(StringComparer.Ordinal);

        var unreviewed = memberLines.Where(line => !ReviewedMemberLines.Contains(line)).Order(StringComparer.Ordinal).ToArray();
        var missing = ReviewedMemberLines.Where(line => !memberLines.Contains(line)).Order(StringComparer.Ordinal).ToArray();
        return (unreviewed, missing);
    }

    private static string FormatUnboundGenericName(Type type)
    {
        if (!type.IsGenericType)
        {
            return type.Name;
        }

        var simpleName = type.Name.Split('`')[0];
        var arguments = type.GetGenericArguments()
            .Select(static argument => argument.Name);
        return $"{simpleName}<{string.Join(", ", arguments)}>";
    }
}
