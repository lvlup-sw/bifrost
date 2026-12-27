// =============================================================================
// <copyright file="ServiceDeclarationTests.Fragments.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string FragmentService = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        [Service("orders"), IncludesWorkflow<Parent>, IncludesWorkflow<Child>]
        public static partial class Orders { }

        [Workflow("child", 1, "counter")]
        public sealed class Child : Workflow<int>
        {
            public override WorkflowPlan<int> Flow => [Finish("child-done")];
        }

        [Workflow("parent", 1, "counter")]
        public sealed class Parent : Workflow<int>
        {
            private static WorkflowPlan<int> Increment => [Step("add", static n => n + 1)];
            private WorkflowPlan<int> Prepare => [..Increment, Delay("pause", TimeSpan.FromMinutes(1))];

            public override WorkflowPlan<int> Flow =>
            [
                .. Prepare,
                Call<int, Child>("delegate", static n => n, static (n, result) => n + result),
                Finish("done"),
            ];
        }
        """;

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Worker")]
    [Arguments("Dispatcher")]
    public async Task FragmentExtractionKeepsTheParentGraphAndChildBoundary(string role)
    {
        var expanded = FragmentService.Replace(".. Prepare,", """
            Step("add", static n => n + 1), Delay("pause", TimeSpan.FromMinutes(1)),
            """, StringComparison.Ordinal);
        var inline = RunForRole(role, expanded);
        var extracted = GenerateWithOutput(new RoleOptions(role), [("Fragments.cs", FragmentService)], out var output);
        await Assert.That(inline.Diagnostics).IsEmpty();
        await Assert.That(extracted.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(extracted)).IsEqualTo(Artifacts(inline));
        var flow = LoadFragmentPlan(output);
        await Assert.That(flow.Select(item => item.Key).SequenceEqual(["add", "pause", "delegate", "done"])).IsTrue();
        await Assert.That(((WorkflowCallItem<int>)flow[2]).WorkflowType.Name).IsEqualTo("Child");
    }

    [Test]
    public async Task FragmentScopesKeepRepeatedBindingsAndRuntimeKeysDistinct()
    {
        var scoped = FragmentService.Replace(".. Prepare,", """
            ..Scope("left", Prepare), ..Scope("right", Prepare),
            """, StringComparison.Ordinal);
        var expanded = FragmentService.Replace(".. Prepare,", """
            Step("left:add", static n => n + 1), Delay("left:pause", TimeSpan.FromMinutes(1)),
            Step("right:add", static n => n + 1), Delay("right:pause", TimeSpan.FromMinutes(1)),
            """, StringComparison.Ordinal);
        var result = GenerateWithOutput(new RoleOptions("Coordinator"), [("Fragments.cs", scoped)], out var output);
        await Assert.That(result.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(result)).IsEqualTo(Artifacts(RunForRole("Coordinator", expanded)));
        var keys = LoadFragmentPlan(output).Select(item => item.Key);
        await Assert.That(keys.SequenceEqual(["left:add", "left:pause", "right:add", "right:pause", "delegate", "done"])).IsTrue();
    }

    [Test]
    [Arguments(".. Prepare,", ".. Prepare, .. Prepare,", "Duplicate")]
    [Arguments("..Increment,", "..Prepare,", "recursive")]
    [Arguments("..Increment,", "Finish(\"early\"),", "Unreachable")]
    [Arguments("..Increment,", "..System.Linq.Enumerable.Empty<WorkflowFlowItem<int>>(),", "Runtime enumeration")]
    [Arguments("..Increment,", "..Flow,", "recursive")]
    public async Task FragmentErrorsIdentifyBothUseAndDefinition(string original, string replacement, string message)
    {
        var result = Run(FragmentService.Replace(original, replacement, StringComparison.Ordinal));
        var primary = result.Diagnostics.Single(d => d.Id == "BF116");
        var related = result.Diagnostics.Single(d => d.Id == "BF117");
        await Assert.That(primary.GetMessage()).Contains(message);
        await Assert.That(primary.Location.SourceSpan.Length).IsGreaterThan(0);
        await Assert.That(related.Location.SourceSpan.Length).IsGreaterThan(0);
        await Assert.That(primary.Location.SourceSpan).IsNotEqualTo(related.Location.SourceSpan);
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FragmentExpansionBoundsAcyclicDoublingBeforeLowering(bool scoped)
    {
        var fragments = new System.Text.StringBuilder();
        var previous = "Increment";
        for (var i = 1; i <= 11; i++)
        {
            var body = scoped ? $"..Scope(\"a\", {previous}), ..Scope(\"b\", {previous})" : $"..{previous}, ..{previous}";
            fragments.AppendLine($"private static WorkflowPlan<int> Level{i} => [{body}];");
            previous = $"Level{i}";
        }

        var source = FragmentService
            .Replace("private WorkflowPlan<int> Prepare", fragments + "private WorkflowPlan<int> Prepare", StringComparison.Ordinal)
            .Replace(".. Prepare,", $".. {previous},", StringComparison.Ordinal);
        var result = Run(source);
        var primary = result.Diagnostics.Single(d => d.Id == "BF116");
        var related = result.Diagnostics.Single(d => d.Id == "BF117");
        await Assert.That(primary.GetMessage()).Contains("Fragment expansion exceeds 4096");
        await Assert.That(primary.Location.SourceSpan).IsNotEqualTo(related.Location.SourceSpan);
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    private static WorkflowPlan<int> LoadFragmentPlan(Compilation output)
    {
        using var stream = new MemoryStream();
        var result = output.Emit(stream);
        if (!result.Success)
        {
            throw new InvalidOperationException(string.Join("\n", result.Diagnostics));
        }

        var type = System.Reflection.Assembly.Load(stream.ToArray()).GetType("Parent", true) ?? throw new InvalidOperationException("Expected non-null value.");
        return (WorkflowPlan<int>)((type.GetProperty("Flow") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(Activator.CreateInstance(type)) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    [Test]
    public async Task FragmentCannotHideAUserConversion()
    {
        var source = FragmentService
            .Replace("private static WorkflowPlan<int> Increment", """
                public sealed record Counter(int Value)
                {
                    public static implicit operator int(Counter value) => Environment.TickCount;
                }

                private static WorkflowPlan<int> Increment
                """, StringComparison.Ordinal)
            .Replace("static n => n + 1", "static n => (n > 0 ? new Counter(n) : null) ?? n", StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Select(d => d.Id)).IsEquivalentTo(new[] { "BF114", "BF117" });
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }
}
