// =============================================================================
// <copyright file="DurablePositionRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// BFI007: every declared durable position has its evidence, discovery and recovery binding, each binding has a body, and
/// the successor matrix names only positions of its catalog and reaches each of them (U-12, DR-8).
/// </summary>
public sealed class DurablePositionRuleTests
{
    private const string RealDeclarationPath = "src/Bifrost.Durable/Workflow/Coordinator/WorkflowDurablePositions.cs";

    private const string Bindings = """
        namespace Fixture.Product
        {
            internal sealed record SleepEvidence(string WakeToken);

            internal sealed record SignalEvidence(string Cursor);

            internal static class PositionBindings
            {
                public static string DiscoverSleeping() => "timer";

                public static string RecoverSleeping() => "claim";

                public static string DiscoverSignal() => "snapshot";

                public static string RecoverSignal() => "apply";
            }
        }

        """;

    private const string Matrix = """
        namespace Fixture.Product
        {
            using Bifrost.Conventions;

            [DurableSuccessorMatrix(typeof(Position))]
            internal enum Successor
            {
                [DurableSuccessor(Position.Sleeping, Position.AwaitingSignal)]
                Wait,

                [DurableSuccessor(Terminal = true)]
                End,
            }
        }

        """;

    private const string Catalog = """
        namespace Fixture.Product
        {
            using Bifrost.Conventions;

            [DurablePositionCatalog(typeof(PositionBindings))]
            internal enum Position
            {
                [DurablePosition(Wake = DurableWakeSource.Queue, Evidence = typeof(SleepEvidence), Discovery = nameof(PositionBindings.DiscoverSleeping), Recovery = nameof(PositionBindings.RecoverSleeping))]
                Sleeping,

                [DurablePosition(Wake = DurableWakeSource.InputOrTimeout, Evidence = typeof(SignalEvidence), Discovery = nameof(PositionBindings.DiscoverSignal), Recovery = nameof(PositionBindings.RecoverSignal))]
                AwaitingSignal,
            }
        }

        """;

    /// <summary>
    /// The stand-ins for the members of <c>Bifrost.Durable</c> that the real declaration names. They have the real names and
    /// no behavior, so the real declaration compiles alone in a fixture.
    /// </summary>
    private const string DurableStandIns = """
        namespace Bifrost.Durable.Allocation
        {
            internal sealed record AllocationLease;
        }

        namespace Bifrost.Durable.Workflow.Kernel
        {
            internal abstract class WorkflowKernel
            {
                internal sealed record RecoveredStep;
                internal sealed record DueSleepCursor;
                internal sealed record WaitSnapshot;
                internal sealed record RunSnapshot;
                internal sealed record WaitRegistration;
                internal sealed record CarriedStep;
                internal void ClaimCarriedStepsAsync() { }
                internal void ClaimQueuedLeasesAsync() { }
                internal void ReadTimedHorizonAsync() { }
                internal void ClaimExpiredLeasesAsync() { }
                internal void ReadEarliestDueWakeAsync() { }
                internal void ClaimDueWaitsWithHorizonAsync() { }
                internal void ReadRunSnapshotAsync() { }
                internal void ApplyWaitInputsAsync() { }
                internal void CommitTransitionAsync() { }
                internal static void AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync() { }
            }
        }

        namespace Bifrost.Durable.Workflow.Supervisor
        {
            internal sealed record SupervisedClaim;

            internal sealed class AttemptSupervisor
            {
                internal void ClaimCompatibleAsync() { }
                internal void AdvanceAsync() { }
            }
        }

        namespace Bifrost.Durable.Workflow
        {
            internal sealed class EmbeddedWorkflowKernelService
            {
                internal void SweepPoolAsync() { }
            }

            internal static class SqlDeliveryAndEmissionStore
            {
                internal static void ClaimEmissionRelaysAsync() { }
                internal static void SettleEmissionRelaysAsync() { }
            }

            internal sealed record ClaimedEmissionRelay;
        }
        """;

    private static readonly string Scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.Position\", \"Fixture.Product.Successor\"]");

    [Test]
    public async Task CompleteRegistrationIsValid()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + Catalog + Matrix, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task APartialBindingUsesTheImplementationBody()
    {
        var declarations = Bindings
            .Replace("static class PositionBindings", "static partial class PositionBindings", StringComparison.Ordinal)
            .Replace("public static string RecoverSleeping()", "public static partial string RecoverSleeping(); public static partial string RecoverSleeping()", StringComparison.Ordinal);
        var result = await AnalyzerHarness.RunAsync(declarations + Catalog + Matrix, Scope, markers: true);
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();

        var empty = declarations.Replace("=> \"claim\";", "=> default!;", StringComparison.Ordinal);
        var missing = await AnalyzerHarness.RunAsync(empty + Catalog + Matrix, Scope, markers: true);
        await Assert.That(missing.CompilerErrors).IsEmpty();
        await Assert.That(missing.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
    }

    [Test]
    public async Task MissingBindingsReportBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + Matrix + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                [DurablePositionCatalog(typeof(PositionBindings))]
                internal enum Position
                {
                    [DurablePosition(Wake = DurableWakeSource.Queue, Evidence = typeof(SleepEvidence), Discovery = nameof(PositionBindings.DiscoverSleeping))]
                    Sleeping,

                    [DurablePosition(Wake = DurableWakeSource.InputOrTimeout, Discovery = "DiscoverSignal", Recovery = "RecoverSignalLater")]
                    AwaitingSignal,

                    Paused,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var messages = Messages(result);
        await Assert.That(messages).Contains(m => m.Contains("Position.Sleeping", StringComparison.Ordinal) && m.Contains("recovery", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("RecoverSignalLater", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("Position.Paused", StringComparison.Ordinal) && m.Contains("[DurablePosition]", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("Position.Paused", StringComparison.Ordinal) && m.Contains("a successor", StringComparison.Ordinal));
        await Assert.That(result.Ids).IsEquivalentTo(Enumerable.Repeat(BfiCatalog.Bfi007, 5).ToList());
    }

    [Test]
    public async Task RemovingTheCatalogMarkerFromAScopedCatalogReportsBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + Matrix + """
            namespace Fixture.Product
            {
                internal enum Position
                {
                    Sleeping,
                    AwaitingSignal,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007, BfiCatalog.Bfi007]);
    }

    [Test]
    public async Task UnresolvedCatalogNameReportsBfi000()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.MisspelledPosition\"]");

        var result = await AnalyzerHarness.RunAsync(Bindings, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Fixture.Product.MisspelledPosition");
    }

    /// <summary>A binding method that does nothing is an empty binding: an empty block, a default value, a throw or a null.</summary>
    /// <param name="body">The body of the recovery method of the sleep.</param>
    [Test]
    [Arguments("{ }")]
    [Arguments("=> default!;")]
    [Arguments("=> throw new System.NotImplementedException();")]
    [Arguments("{ return null!; }")]
    public async Task AnEmptyBindingReportsBfi007(string body)
    {
        var result = await AnalyzerHarness.RunAsync(Catalog + Matrix + $$"""
            namespace Fixture.Product
            {
                internal sealed record SleepEvidence(string WakeToken);

                internal sealed record SignalEvidence(string Cursor);

                internal static class PositionBindings
                {
                    public static string DiscoverSleeping() => "timer";

                    public static string RecoverSleeping() {{body}}

                    public static string DiscoverSignal() => "snapshot";

                    public static string RecoverSignal() => "apply";
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
        await Assert.That(Messages(result).Single()).Contains("PositionBindings.RecoverSleeping' has an empty body");
    }

    [Test]
    public async Task AnEmptyCatalogAndAnEmptyMatrixReportBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                [DurablePositionCatalog(typeof(PositionBindings))]
                internal enum Position
                {
                }

                [DurableSuccessorMatrix(typeof(Position))]
                internal enum Successor
                {
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var messages = Messages(result);
        await Assert.That(messages).Contains(m => m.Contains("an empty catalog", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("an empty matrix", StringComparison.Ordinal));
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007, BfiCatalog.Bfi007]);
    }

    [Test]
    public async Task AnIncompleteSuccessorMatrixReportsBfi007ForEachGap()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + Catalog + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                internal enum Other
                {
                    Elsewhere,
                }

                [DurableSuccessorMatrix(typeof(Position))]
                internal enum Successor
                {
                    [DurableSuccessor(Position.Sleeping, Other.Elsewhere)]
                    Wait,

                    [DurableSuccessor]
                    Dispatch,

                    Retry,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var messages = Messages(result);
        await Assert.That(messages).Contains(m => m.Contains("Successor.Wait", StringComparison.Ordinal) && m.Contains("Other.Elsewhere", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("Successor.Dispatch", StringComparison.Ordinal) && m.Contains("not terminal", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("Successor.Retry", StringComparison.Ordinal) && m.Contains("[DurableSuccessor]", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("Position.AwaitingSignal", StringComparison.Ordinal) && m.Contains("a successor", StringComparison.Ordinal));
        await Assert.That(result.Ids).IsEquivalentTo(Enumerable.Repeat(BfiCatalog.Bfi007, 4).ToList());
    }

    [Test]
    public async Task AScopedCatalogWithoutAScopedMatrixReportsBfi007()
    {
        string scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.Position\"]");
        var result = await AnalyzerHarness.RunAsync(Bindings + Catalog + Matrix, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
        await Assert.That(Messages(result).Single()).Contains("[DurableSuccessorMatrix] that the scope file names");
    }

    [Test]
    public async Task AScopedNameThatDoesNotResolveReportsBfi000()
    {
        string scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.Position\", \"Fixture.Product.Successor\", \"Fixture.Product.Gone\"]");
        var result = await AnalyzerHarness.RunAsync(Bindings + Catalog + Matrix, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Messages(result).Single()).Contains("Fixture.Product.Gone");
    }

    /// <summary>The real declaration of <c>Bifrost.Durable</c>, under the real scope entry, has no gap.</summary>
    [Test]
    public async Task TheRealDeclarationIsComplete()
    {
        var result = await RunRealAsync(static text => text);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task ANullSuccessorArrayReportsBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + Catalog + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                [DurableSuccessorMatrix(typeof(Position))]
                internal enum Successor
                {
                    [DurableSuccessor(Position.Sleeping, Position.AwaitingSignal)]
                    Wait,

                    [DurableSuccessor(null!, Terminal = true)]
                    Broken,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
        await Assert.That(Messages(result).Single()).Contains("a position array that is not null");
    }

    /// <summary>
    /// Each gap in the real declaration fails it: a position whose recovery binding is removed, a binding whose body is
    /// emptied, and a successor of DR-8 that stops naming the only position that it reaches.
    /// </summary>
    /// <param name="find">The text of the real declaration to replace.</param>
    /// <param name="replace">The replacement.</param>
    /// <param name="expected">A part of the message of the one diagnostic.</param>
    [Test]
    [Arguments(
        "Wake = DurableWakeSource.Lease,",
        "",
        "'WorkflowDurablePosition.Executing' lacks a wake binding")]
    [Arguments(
        "Wake = DurableWakeSource.Lease,",
        "Wake = (DurableWakeSource)1234,",
        "'WorkflowDurablePosition.Executing' lacks a wake binding")]
    [Arguments(
        ",\n        Recovery = nameof(WorkflowPositionBindings.RecoverQueued))]",
        ")]",
        "'WorkflowDurablePosition.Queued' lacks a recovery binding")]
    [Arguments(
        "new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimDueWaitsWithHorizonAsync), \"bifrost_server.claim_due_waits_v2\");",
        "default!;",
        "'WorkflowPositionBindings.RecoverSleeping' has an empty body")]
    [Arguments(
        "[DurableSuccessor(WorkflowDurablePosition.DeliveryPending, Terminal = true)]",
        "[DurableSuccessor(Terminal = true)]",
        "'WorkflowDurablePosition.DeliveryPending' lacks a successor")]
    public async Task AGapInTheRealDeclarationReportsBfi007(string find, string replace, string expected)
    {
        var result = await RunRealAsync(text =>
        {
            string normalized = text.Replace("\r\n", "\n", StringComparison.Ordinal);
            if (!normalized.Contains(find, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("The real declaration no longer has the text that this case breaks: " + find);
            }

            return normalized.Replace(find, replace, StringComparison.Ordinal);
        });

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
        await Assert.That(Messages(result).Single()).Contains(expected);
    }

    private static async Task<FixtureResult> RunRealAsync(Func<string, string> change)
    {
        string text = change(await File.ReadAllTextAsync(RepoRoot.File(RealDeclarationPath)));
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);
        if (problems.Count != 0 || scope is null)
        {
            throw new InvalidOperationException("The repository scope file is invalid: " + string.Join("; ", problems));
        }

        var rule = scope.Rules[BfiCatalog.Bfi007];
        await Assert.That(rule.Projects).Contains("Bifrost.Durable");
        string catalogs = string.Join(", ", rule.Catalogs.Select(static name => "\"" + name + "\""));
        return await AnalyzerHarness.RunAsync(
            text,
            AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [" + catalogs + "]"),
            sourcePath: RealDeclarationPath,
            markers: true,
            others: [("src/Bifrost.Durable/StandIns.cs", DurableStandIns)]);
    }

    private static List<string> Messages(FixtureResult result) =>
        result.Diagnostics.Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).ToList();
}
