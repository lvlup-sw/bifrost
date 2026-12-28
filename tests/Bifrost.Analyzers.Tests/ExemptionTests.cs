// =============================================================================
// <copyright file="ExemptionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Only the scope file and the exception list decide where a rule applies. An attribute on
/// the offending class, an owner-like class name in another namespace or a directory name
/// grants nothing; a recorded exception is the one control that does.
/// </summary>
public sealed class ExemptionTests
{
    private const string Executor = """
        namespace Fixture.Persistence
        {
            public sealed class RawExecutor
            {
                public int Execute(string sql) => sql.Length;
            }
        }

        namespace Fixture.Product
        {
            public sealed class LeaseStore
            {
            }
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(
        BfiCatalog.Bfi001,
        """
        "restrictions": [ { "symbols": ["Fixture.Persistence.RawExecutor"], "owners": ["Fixture.Product.LeaseStore"] } ]
        """);

    [Test]
    public async Task ExemptionAttributesOnTheOffendingClassDoNotSilenceBfi001()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Other
            {
                using System;
                using Fixture.Persistence;

                [AttributeUsage(AttributeTargets.Class)]
                public sealed class PersistenceOwnerAttribute(string owner) : Attribute
                {
                    public string Owner { get; } = owner;
                }

                [PersistenceOwner("Fixture.Product.LeaseStore")]
                [System.CodeDom.Compiler.GeneratedCode("tool", "1.0")]
                public sealed class Planner
                {
                    public int Plan(RawExecutor executor) => executor.Execute("update");
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
    }

    [Test]
    public async Task SourceSuppressionsOfARuleAreReportedAsBfi000()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + $$"""
            namespace Fixture.Other
            {
                [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{BfiCatalog.Bfi001}}:Raw persistence")]
                public sealed class Planner
                {
            #pragma warning disable {{BfiCatalog.Bfi001}}
                    public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
            #pragma warning restore {{BfiCatalog.Bfi001}}
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var unsuppressed = result.Diagnostics.Where(d => !d.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(d => d.Id)).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
        await Assert.That(unsuppressed.Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)))
            .Contains(m => m.Contains("#pragma", StringComparison.Ordinal))
            .And.Contains(m => m.Contains("[System.Diagnostics.CodeAnalysis.SuppressMessage]", StringComparison.Ordinal));
    }

    [Test]
    public async Task BlanketPragmaDisableWithoutCodesIsReportedAsBfi000()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Other
            {
                public sealed class Planner
                {
            #pragma warning disable
                    public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
            #pragma warning restore
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var unsuppressed = result.Diagnostics.Where(d => !d.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(d => d.Id)).IsEquivalentTo([BfiCatalog.Bfi001, BfiCatalog.Bfi000]);
        await Assert.That(unsuppressed.Single(d => d.Id == BfiCatalog.Bfi000).GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("disables all warnings, including BFI rules, with #pragma");
    }

    [Test]
    public async Task NamedAndComputedSuppressMessageArgumentsAreReportedAsBfi000()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Other
            {
                public sealed class Planner
                {
                    private const string RulePrefix = "BFI";

                    [System.Diagnostics.CodeAnalysis.SuppressMessage(checkId: RulePrefix + "001:Raw persistence", category: "Bifrost.Conventions")]
                    public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var unsuppressed = result.Diagnostics.Where(d => !d.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(d => d.Id)).Contains(BfiCatalog.Bfi000);
        await Assert.That(unsuppressed.Where(d => d.Id == BfiCatalog.Bfi000).Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)))
            .Contains(m => m.Contains("suppresses " + BfiCatalog.Bfi001, StringComparison.Ordinal));
    }

    /// <summary>
    /// The compiler binds an aliased attribute, so the alias of any scope silences the rule and must be reported.
    /// </summary>
    [Test]
    [Arguments("using Quiet = System.Diagnostics.CodeAnalysis.SuppressMessageAttribute;", "")]
    [Arguments("global using Quiet = System.Diagnostics.CodeAnalysis.SuppressMessageAttribute;", "")]
    [Arguments("using Quiet = global::System.Diagnostics.CodeAnalysis.SuppressMessageAttribute;", "")]
    [Arguments("using Analysis = System.Diagnostics.CodeAnalysis;", "using Quiet = Analysis::SuppressMessageAttribute;")]
    [Arguments("", "using Quiet = System.Diagnostics.CodeAnalysis.UnconditionalSuppressMessageAttribute;")]
    public async Task AUsingAliasOfTheSuppressionAttributeIsReportedAsBfi000(string fileAlias, string namespaceAlias)
    {
        var result = await AnalyzerHarness.RunAsync(AliasedSuppression(fileAlias, namespaceAlias), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var unsuppressed = result.Diagnostics.Where(d => !d.IsSuppressed).ToList();
        await Assert.That(unsuppressed.Select(d => d.Id)).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(unsuppressed.Single().GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("using alias Quiet");
    }

    /// <summary>An alias of another type grants nothing and is not a suppression.</summary>
    [Test]
    public async Task AUsingAliasOfAnotherTypeIsAllowed()
    {
        var result = await AnalyzerHarness.RunAsync(
            AliasedSuppression("using Quiet = Fixture.Other.SuppressMessageAttribute;", string.Empty),
            Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
    }

    private static string AliasedSuppression(string fileAlias, string namespaceAlias) => fileAlias + "\n" + Executor + $$"""
        namespace Fixture.Other
        {
            {{namespaceAlias}}

            [System.AttributeUsage(System.AttributeTargets.All)]
            public sealed class SuppressMessageAttribute(string category, string checkId) : System.Attribute
            {
                public string Text { get; } = category + checkId;
            }

            [Quiet("Bifrost.Conventions", "{{BfiCatalog.Bfi001}}:Raw persistence")]
            public sealed class Planner
            {
                public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
            }
        }
        """;

    [Test]
    public async Task AnOwnerNameInAnotherNamespaceOrAnOwnersDirectoryGrantsNothing()
    {
        var result = await AnalyzerHarness.RunAsync(
            Executor + """
            namespace Fixture.Copy
            {
                public sealed class LeaseStore
                {
                    public int Rotate(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
                }
            }
            """,
            Scope,
            sourcePath: "src/Fixture.Product/Owners/LeaseStore/LeaseStore.cs");

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
    }

    [Test]
    public async Task ARecordedExceptionForTheFileIsTheControlThatSilencesBfi001()
    {
        var exceptions = $$"""
            { "exceptions": [ { "id": "EX-900", "boundary": "src/Fixture.Product", "rules": ["{{BfiCatalog.Bfi001}}"] } ] }
            """;
        var source = Executor + """
            namespace Fixture.Other
            {
                public sealed class Planner
                {
                    public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
                }
            }
            """;

        var exempt = await AnalyzerHarness.RunAsync(source, Scope, exceptions);
        var outside = await AnalyzerHarness.RunAsync(source, Scope, exceptions, sourcePath: "src/Fixture.Elsewhere/Planner.cs");

        await Assert.That(exempt.Ids).IsEmpty();
        await Assert.That(outside.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
    }
}
