// =============================================================================
// <copyright file="BuilderApiBaselineTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;

using Bifrost.Definitions;
using Bifrost.Services;
using Bifrost.Steps;
using Bifrost.Tests.FixtureExport;

namespace Bifrost.Tests.PublicApi;

/// <summary>
/// Builder and promoted workflow API-stability gate for <c>src/Bifrost</c>.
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

    private static readonly string[] HistoricalEntrypointFileStems =
    [
        "IWorkflowBuilder",
        "IBranchBuilder",
        "ILoopBuilder",
        "IForkJoinBuilder",
        "IApprovalBuilder",
        "IFailureBuilder",
        "IStepConfiguration",
    ];

    private static readonly string[] TrackedBuilderFileStems =
    [
        .. HistoricalEntrypointFileStems,
        "ILoopForkJoinBuilder",
        "IApprovalRejectionBuilder",
        "IApprovalEscalationBuilder",
    ];

    private static readonly string[] EditorConfigDefinitionFileStems =
    [
        "WorkflowActionReference",
        "StepDefinition",
        "CompensationConfiguration",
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

    private static string EditorConfigPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost", ".editorconfig");

    [Test]
    public async Task ShippedBaseline_Exists()
    {
        await Assert.That(File.Exists(ShippedBaselinePath)).IsTrue();
    }

    [Test]
    public async Task ShippedBaseline_DeclaresAllSevenHistoricalEntrypoints()
    {
        var baseline = await File.ReadAllTextAsync(ShippedBaselinePath);

        foreach (var fqnPrefix in HistoricalEntrypointFqnPrefixes)
        {
            await Assert.That(baseline).Contains(fqnPrefix);
        }
    }

    [Test]
    public async Task ShippedBaseline_DeclaresOnlyTrackedBuilderAndStepDefinitionTypes_Inv1()
    {
        var baseline = await File.ReadAllTextAsync(ShippedBaselinePath);
        var nonDirectiveLines = baseline
            .Split('\n')
            .Select(static l => l.Trim())
            .Where(static l => l.Length > 0 && !l.StartsWith('#'))
            .ToArray();

        foreach (var line in nonDirectiveLines)
        {
            var hasReviewedOwner = line.StartsWith("Bifrost.Builders.", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Steps.StepContext", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Steps.StepContext", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.WorkflowActionReference", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.WorkflowActionReference", StringComparison.Ordinal);

            await Assert.That(hasReviewedOwner).IsTrue();
        }

        var typeDeclarationLines = nonDirectiveLines
            .Where(static l => !l.Contains("->", StringComparison.Ordinal))
            .ToArray();

        await Assert.That(typeDeclarationLines.Length).IsEqualTo(14);
        await Assert.That(typeDeclarationLines).Contains("Bifrost.Definitions.StepDefinition");
        await Assert.That(typeDeclarationLines).Contains("Bifrost.Definitions.WorkflowActionReference");
        await Assert.That(typeDeclarationLines).Contains("Bifrost.Definitions.CompensationConfiguration");
        await Assert.That(typeDeclarationLines).Contains("Bifrost.Steps.StepContext");
    }

    [Test]
    public async Task FourPointZeroRetiresEveryPreviouslyTrackedBuilderAndLegacyDefinitionSignature()
    {
        var shipped = await File.ReadAllLinesAsync(ShippedBaselinePath);
        var unshipped = await File.ReadAllLinesAsync(UnshippedBaselinePath);
        var expected = shipped
            .Where(static line =>
                line.StartsWith("Bifrost.Builders.", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.StepDefinition", StringComparison.Ordinal) ||
                line.StartsWith("Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal) ||
                line.StartsWith("static Bifrost.Definitions.CompensationConfiguration", StringComparison.Ordinal))
            .Select(static line => "*REMOVED*" + line);
        var removed = unshipped.Where(static line => line.StartsWith("*REMOVED*", StringComparison.Ordinal));
        await Assert.That(removed).IsEquivalentTo(expected);
    }

    [Test]
    public async Task HistoricalEntrypoints_RemainExactlySeven()
    {
        await Assert.That(HistoricalEntrypointFileStems.Length).IsEqualTo(7);
        await Assert.That(HistoricalEntrypointFqnPrefixes.Length).IsEqualTo(7);
    }

    [Test]
    public async Task EditorConfig_ReEnableGlob_ExactlyMatchesTrackedBuilders()
    {
        var glob = await ReadEditorConfigBuilderGlobStemsAsync();

        var expected = TrackedBuilderFileStems
            .OrderBy(static s => s, StringComparer.Ordinal)
            .ToArray();
        var actual = glob
            .OrderBy(static s => s, StringComparer.Ordinal)
            .ToArray();

        await Assert.That(actual).IsEquivalentTo(expected);
    }

    [Test]
    public async Task EditorConfig_DefinitionReEnableSections_ExactlyMatchAllowlist()
    {
        var text = await File.ReadAllTextAsync(EditorConfigPath);
        var matches = Regex.Matches(
            text,
            @"\[Definitions/(?<stem>[^\]/{},]+)\.cs\]",
            RegexOptions.None,
            TimeSpan.FromSeconds(2));

        var actual = matches
            .Select(static match => match.Groups["stem"].Value)
            .ToArray();

        await Assert.That(actual).IsEquivalentTo(EditorConfigDefinitionFileStems);
    }

    [Test]
    public async Task EditorConfig_StepReEnableSections_ExactlyMatchAllowlist()
    {
        var text = await File.ReadAllTextAsync(EditorConfigPath);
        var matches = Regex.Matches(
            text,
            @"\[Steps/(?<stem>[^\]/{},]+)\.cs\]",
            RegexOptions.None,
            TimeSpan.FromSeconds(2));

        var actual = matches
            .Select(static match => match.Groups["stem"].Value)
            .ToArray();

        await Assert.That(actual).IsEquivalentTo(TrackedStepFileStems);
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
    public async Task ApiBaselines_DeclareOnlyReviewedTopLevelTypes()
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

        await Assert.That(declarations).IsEquivalentTo(expected);
        await Assert.That(RetiredShippedTypeDeclarations.All(removedSet.Contains)).IsTrue();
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

    private static async Task<string[]> ReadEditorConfigBuilderGlobStemsAsync()
    {
        var text = await File.ReadAllTextAsync(EditorConfigPath);

        var match = Regex.Match(
            text,
            @"\[Abstractions/\{(?<stems>[^}]+)\}\.cs\]",
            RegexOptions.None,
            TimeSpan.FromSeconds(2));

        await Assert.That(match.Success).IsTrue();

        return match.Groups["stems"].Value
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .ToArray();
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
