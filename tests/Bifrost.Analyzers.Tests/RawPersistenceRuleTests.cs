// =============================================================================
// <copyright file="RawPersistenceRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI001: a restricted persistence symbol is used only inside its declared owner (U-10).</summary>
public sealed class RawPersistenceRuleTests
{
    private const string Executor = """
        namespace Fixture.Persistence
        {
            public sealed class RawExecutor
            {
                public int Execute(string sql) => sql.Length;

                public static RawExecutor Open() => new RawExecutor();
            }
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(
        BfiCatalog.Bfi001,
        """
        "restrictions": [ {
            "symbols": ["Fixture.Persistence.RawExecutor.Execute", "Fixture.Persistence.RawExecutor.Open"],
            "owners": ["Fixture.Product.LeaseStore"],
            "entryPoint": "LeaseStore.TryRotate" } ]
        """);

    [Test]
    public async Task OwnerUseIncludingLambdasAndNestedTypesIsValid()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Product
            {
                using System;
                using Fixture.Persistence;

                public sealed class LeaseStore
                {
                    private readonly RawExecutor executor = RawExecutor.Open();

                    public int TryRotate() => this.executor.Execute("update lease");

                    public Func<string, int> Deferred() => sql => this.executor.Execute(sql);

                    private sealed class Batch
                    {
                        public int Run(RawExecutor executor) => executor.Execute("batch");
                    }
                }

                public sealed class Planner
                {
                    public int Plan(LeaseStore store) => store.TryRotate();
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task UseOutsideTheOwnerReportsBfi001WithSymbolEntryPointAndInvariant()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Product
            {
                using Fixture.Persistence;

                public sealed class LeaseStore
                {
                }

                public sealed class Planner
                {
                    public int Plan(RawExecutor executor) => executor.Execute("update lease");
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
        var message = result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That(message).Contains("Fixture.Persistence.RawExecutor.Execute");
        await Assert.That(message).Contains("LeaseStore.TryRotate");
        await Assert.That(message).Contains("(" + BfiCatalog.RawPersistence.Invariant + ")");
    }

    [Test]
    public async Task MethodGroupOutsideTheOwnerReportsBfi001()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Product
            {
                using System;
                using Fixture.Persistence;

                public sealed class LeaseStore
                {
                }

                public sealed class Planner
                {
                    public Func<string, int> Plan(RawExecutor executor) => executor.Execute;
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
    }

    [Test]
    public async Task UnscopedProjectReportsNothing()
    {
        var result = await AnalyzerHarness.RunAsync(Executor + """
            namespace Fixture.Product
            {
                public sealed class Planner
                {
                    public int Plan(Fixture.Persistence.RawExecutor executor) => executor.Execute("update");
                }
            }
            """, """{ "rules": {} }""");

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }
}
