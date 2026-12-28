// -----------------------------------------------------------------------
// <copyright file="CoverageAttributeStampingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

using Bifrost.Generators.Tests.Fixtures;

namespace Bifrost.Generators.Tests;

/// <summary>
/// Structural enforcement for #148: every type the generators emit into a consumer assembly
/// must carry <c>[GeneratedCode("LevelUp.Bifrost", ...)]</c> and <c>[ExcludeFromCodeCoverage]</c>,
/// and the only way a generator may emit a source is through the central
/// <c>GeneratedCodeStamper.AddStampedSource</c> chokepoint.
/// </summary>
/// <remarks>
/// These two tests are the forcing functions that lock the invariant in place:
/// <list type="bullet">
///   <item><description>
///     <see cref="Stamping_EveryEmittedTopLevelType_HasBothAttributes"/> drives the real
///     generators over representative workflows + a state type and enumerates EVERY emitted
///     top-level type — it fails if the stamper ever misses one (a new type kind, a new emitter).
///   </description></item>
///   <item><description>
///     <see cref="AddSource_IsOnlyReachedThroughTheStamper"/> fails the build if any generator
///     source calls <c>AddSource</c> directly instead of routing through the stamper — so a
///     future emit path cannot bypass the stamp.
///   </description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public sealed class CoverageAttributeStampingTests
{
    private const string GeneratedCodeAttribute = "GeneratedCode";
    private const string ExcludeFromCoverageAttribute = "ExcludeFromCodeCoverage";
    private const string ExpectedToolName = "LevelUp.Bifrost";

    private const string RepresentativeServiceAndOntologySource = """
        using System;
        using Bifrost.Definitions;
        using Bifrost.Ontology;
        using Bifrost.Ontology.Builder;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace StampingProbe;

        public sealed class Order { public int Stage { get; set; } }

        public sealed class OrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<Order>("Order", obj =>
                {
                    obj.Action("fulfill")
                        .Requires(o => o.Stage == 0)
                        .Ensures(o => o.Stage == 1)
                        .Modifies(o => o.Stage)
                        .BoundToWorkflow("order-flow");

                    obj.Action("charge")
                        .Requires(o => o.Stage == 0)
                        .Ensures(o => o.Stage == 1)
                        .Modifies(o => o.Stage);
                });
            }
        }

        [Service("order-service")]
        [IncludesWorkflow<OrderWorkflow>]
        internal static partial class OrderService
        {
            public static Pool Main { get; } = new("main");

            public static Job<int, int> Charge { get; } =
                new("charge-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = Main, HandlerKey = "worker.charge" };
        }

        [Workflow("order-flow", 1, "order.state.v1")]
        internal sealed class OrderWorkflow : Workflow<int>
        {
            public override WorkflowPlan<int> Flow =>
            [
                Dispatch(
                    "charge-step",
                    OrderService.Charge,
                    ProjectReq,
                    SelectDeadline,
                    ApplyResult,
                    policy: new VisitPolicy<int>(Action: new WorkflowActionReference("orders", "Order", "charge"))),
                Finish("done"),
            ];

            [Binding("coord.req")]
            private static int ProjectReq(int state) => state;

            [Binding("coord.dl")]
            private static DateTimeOffset SelectDeadline(int _) => DateTimeOffset.UnixEpoch;

            [Binding("coord.apply")]
            private static int ApplyResult(int state, int result) => state + result;
        }
        """;

    [Test]
    public async Task Stamping_EveryEmittedTopLevelType_HasBothAttributes()
    {
        var result = GeneratorTestHelper.RunGeneratorWithProperties(
            RepresentativeServiceAndOntologySource,
            new Dictionary<string, string> { ["BifrostServiceRole"] = "Coordinator" });
        bool sawAnyType = await AssertEveryTopLevelTypeStamped(result);

        await Assert.That(sawAnyType)
            .IsTrue()
            .Because("the generators must have emitted at least one top-level type to validate");
    }

    // Every direct AddSource call must live in the stamper; every other generator source must
    // route through AddStampedSource. Detect AddSource via a Roslyn invocation scan rather than
    // a substring match, so whitespace variants (`AddSource (`) are still caught and AddSource
    // mentioned in a comment or string literal is not falsely flagged.
    //
    // The chokepoint itself must still exist (guards against the call being removed).
    [Test]
    public async Task AddSource_IsOnlyReachedThroughTheStamper()
    {
        var generatorDir = Path.Combine(FindRepoRoot(), "src", "Bifrost.Generators");
        var stamperFileName = "GeneratedCodeStamper.cs";

        var sourceFiles = Directory
            .EnumerateFiles(generatorDir, "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Replace('\\', '/').Contains("/obj/"))
            .ToList();

        await Assert.That(sourceFiles).IsNotEmpty();

        var bypassingFiles = sourceFiles
            .Where(path => Path.GetFileName(path) != stamperFileName)
            .Where(CallsAddSource)
            .Select(Path.GetFileName)
            .ToList();

        await Assert.That(bypassingFiles)
            .IsEmpty()
            .Because(
                "no generator may call AddSource directly — it must route through " +
                "GeneratedCodeStamper.AddStampedSource so the coverage attributes are stamped; " +
                "bypassing file(s): " + string.Join(", ", bypassingFiles));

        var stamperPath = Path.Combine(generatorDir, "Helpers", stamperFileName);
        await Assert.That(File.Exists(stamperPath)).IsTrue();
        await Assert.That(CallsAddSource(stamperPath))
            .IsTrue()
            .Because("the central stamper must own the single AddSource call");
    }

    // Parses a C# file and reports whether it contains an actual `AddSource` method invocation
    // (member-access `x.AddSource(...)` or bare `AddSource(...)`), ignoring comments/strings.
    private static bool CallsAddSource(string filePath)
    {
        var root = CSharpSyntaxTree.ParseText(File.ReadAllText(filePath)).GetRoot();

        return root.DescendantNodes()
            .OfType<InvocationExpressionSyntax>()
            .Any(invocation => invocation.Expression switch
            {
                MemberAccessExpressionSyntax memberAccess => memberAccess.Name.Identifier.Text == "AddSource",
                IdentifierNameSyntax identifier => identifier.Identifier.Text == "AddSource",
                _ => false,
            });
    }

    // [ExcludeFromCodeCoverage] is valid on class/struct/record but rejected on
    // enum/interface/delegate (CS0592) — assert both directions to lock the boundary.
    private static async Task<bool> AssertEveryTopLevelTypeStamped(GeneratorDriverRunResult result)
    {
        var sawType = false;

        foreach (var tree in result.GeneratedTrees)
        {
            var root = tree.GetRoot();
            foreach (var member in EnumerateTopLevelStampTargets(root))
            {
                sawType = true;
                var attributes = AttributeSimpleNames(member);
                var typeId = $"{MemberName(member)} ({Path.GetFileName(tree.FilePath)})";

                await Assert.That(attributes)
                    .Contains(GeneratedCodeAttribute)
                    .Because($"top-level type {typeId} must carry [GeneratedCode]");

                var supportsExclude = member is ClassDeclarationSyntax
                    or StructDeclarationSyntax
                    or RecordDeclarationSyntax;
                await ProcessMemberAsync(attributes, typeId, supportsExclude);

                await Assert.That(tree.ToString())
                    .Contains($"\"{ExpectedToolName}\"")
                    .Because($"generated file for {typeId} must advertise the {ExpectedToolName} tool name");
            }
        }

        return sawType;

        static async ValueTask ProcessMemberAsync(IReadOnlyList<string> attributes, string typeId, bool supportsExclude)
        {
            if (supportsExclude)
            {
                await Assert.That(attributes)
                    .Contains(ExcludeFromCoverageAttribute)
                    .Because($"class/struct/record {typeId} must carry [ExcludeFromCodeCoverage]");
            }
            else
            {
                await Assert.That(attributes)
                    .DoesNotContain(ExcludeFromCoverageAttribute)
                    .Because($"enum/interface {typeId} must NOT carry [ExcludeFromCodeCoverage] (CS0592)");
            }
        }
    }

    private static IEnumerable<MemberDeclarationSyntax> EnumerateTopLevelStampTargets(SyntaxNode root)
    {
        if (root is not CompilationUnitSyntax compilationUnit)
        {
            yield break;
        }

        foreach (var member in EnumerateNamespaceScopedMembers(compilationUnit.Members))
        {
            yield return member;
        }
    }

    private static IEnumerable<MemberDeclarationSyntax> EnumerateNamespaceScopedMembers(
        SyntaxList<MemberDeclarationSyntax> members)
    {
        foreach (var member in members)
        {
            switch (member)
            {
                case BaseTypeDeclarationSyntax or DelegateDeclarationSyntax:
                    yield return member;
                    break;

                case BaseNamespaceDeclarationSyntax nestedNamespace:
                    foreach (var nested in EnumerateNamespaceScopedMembers(nestedNamespace.Members))
                    {
                        yield return nested;
                    }

                    break;
            }
        }
    }

    private static string MemberName(MemberDeclarationSyntax member) => member switch
    {
        BaseTypeDeclarationSyntax type => type.Identifier.Text,
        DelegateDeclarationSyntax @delegate => @delegate.Identifier.Text,
        _ => member.Kind().ToString(),
    };

    private static IReadOnlyList<string> AttributeSimpleNames(MemberDeclarationSyntax member)
        => member.AttributeLists
            .SelectMany(list => list.Attributes)
            .Select(SimpleName)
            .ToList();

    private static string SimpleName(AttributeSyntax attribute)
    {
        var name = attribute.Name;
        while (true)
        {
            switch (name)
            {
                case QualifiedNameSyntax qualified:
                    name = qualified.Right;
                    continue;
                case AliasQualifiedNameSyntax aliasQualified:
                    name = aliasQualified.Name;
                    continue;
                case SimpleNameSyntax simple:
                    return simple.Identifier.Text;
                default:
                    return name.ToString();
            }
        }
    }

    // The solution file sits at the repository root. Every path below names its
    // tree ("src" or "tests") explicitly, so moving a project fails on a missing
    // directory instead of resolving somewhere plausible and scanning nothing.

    // Walks up to the repository root (the directory containing bifrost.slnx). Call sites name
    // the tree they want, because src/ holds product projects and tests/ holds test projects.
    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "bifrost.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException(
            "Could not locate the repository root (no ancestor of "
            + $"'{AppContext.BaseDirectory}' contains bifrost.slnx).");
    }
}
