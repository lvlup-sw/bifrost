// =============================================================================
// <copyright file="SeverityGuardTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// A build setting may not turn a BFI rule off. <c>NoWarn</c>, <c>WarningsNotAsErrors</c>, a
/// <c>.globalconfig</c> or <c>.editorconfig</c> severity, and a category or all-analyzer severity
/// key each reach the compilation as an effective option, and each is reported as BFI000. The
/// broken controls are fixtures that carry such a setting; the valid control sets the rule to
/// <c>error</c>, which changes nothing.
/// </summary>
public sealed class SeverityGuardTests
{
    private const string Valid = """
        namespace Fixture.Product
        {
            public sealed class Planner
            {
                public int Next(int value) => value + 1;
            }
        }
        """;

    private static string Scope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi005,
        "\"deterministic\": [\"Fixture.Product.Planner\"], \"symbols\": [" + string.Join(", ", RepositoryScope.Symbols(BfiCatalog.Bfi005).Select(s => "\"" + s + "\"")) + "]");

    [Test]
    public async Task NoWarnOfAnActiveRuleIsReported()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            SpecificDiagnosticOptions = ImmutableDictionary<string, ReportDiagnostic>.Empty.Add(BfiCatalog.Bfi005, ReportDiagnostic.Suppress),
        });

        await Assert.That(result.CompilerErrors).IsEmpty();
        await AssertReportedAsync(result, BfiCatalog.Bfi005, "NoWarn");
    }

    [Test]
    public async Task NoWarnOfARuleThatIsNotYetActiveIsReported()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, """{ "rules": {} }""", settings: new BuildSettings
        {
            SpecificDiagnosticOptions = ImmutableDictionary<string, ReportDiagnostic>.Empty.Add(BfiCatalog.Bfi001, ReportDiagnostic.Suppress),
        });

        await AssertReportedAsync(result, BfiCatalog.Bfi001, "NoWarn");
    }

    [Test]
    public async Task WarningsNotAsErrorsIsReported()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            SpecificDiagnosticOptions = ImmutableDictionary<string, ReportDiagnostic>.Empty.Add(BfiCatalog.Bfi005, ReportDiagnostic.Warn),
        });

        await AssertReportedAsync(result, BfiCatalog.Bfi005, "Warn");
    }

    [Test]
    public async Task AGlobalConfigSeverityIsReported()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            GlobalSeverities = new Dictionary<string, ReportDiagnostic> { [BfiCatalog.Bfi005] = ReportDiagnostic.Suppress },
        });

        await AssertReportedAsync(result, BfiCatalog.Bfi005, "global analyzer configuration");
    }

    [Test]
    public async Task AnEditorConfigSeverityIsReported()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            TreeSeverities = new Dictionary<string, ReportDiagnostic> { [BfiCatalog.Bfi005] = ReportDiagnostic.Hidden },
        });

        await AssertReportedAsync(result, BfiCatalog.Bfi005, ".editorconfig");
    }

    [Test]
    [Arguments("dotnet_analyzer_diagnostic.category-Bifrost.Conventions.severity")]
    [Arguments("dotnet_analyzer_diagnostic.severity")]
    public async Task ACategoryOrAllAnalyzerSeverityIsReported(string key)
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            GlobalOptions = new Dictionary<string, string> { [key] = "none" },
        });

        await Assert.That(result.Ids).IsEquivalentTo(new[] { BfiCatalog.Bfi000 });
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains(key);
    }

    [Test]
    public async Task ErrorSeverityAndOtherCategoriesAreTheValidControl()
    {
        var result = await AnalyzerHarness.RunAsync(Valid, Scope, settings: new BuildSettings
        {
            SpecificDiagnosticOptions = ImmutableDictionary<string, ReportDiagnostic>.Empty
                .Add(BfiCatalog.Bfi005, ReportDiagnostic.Error)
                .Add("CA1062", ReportDiagnostic.Suppress),
            GlobalSeverities = new Dictionary<string, ReportDiagnostic> { [BfiCatalog.Bfi001] = ReportDiagnostic.Error },
            GlobalOptions = new Dictionary<string, string>
            {
                ["dotnet_analyzer_diagnostic.category-Design.severity"] = "warning",
                ["dotnet_analyzer_diagnostic.category-Bifrost.Conventions.severity"] = "error",
            },
        });

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    private static async Task AssertReportedAsync(FixtureResult result, string ruleId, string how)
    {
        await Assert.That(result.Ids).IsEquivalentTo(new[] { BfiCatalog.Bfi000 });
        var message = result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That(message).Contains(ruleId);
        await Assert.That(message).Contains(how);
        await Assert.That(result.Diagnostics[0].Severity).IsEqualTo(DiagnosticSeverity.Error);
    }
}
