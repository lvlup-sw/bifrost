// =============================================================================
// <copyright file="LiveProductionWiringRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Unit tests for BFI033 (U-23): live production wiring and read-only [TestSeam] governance.</summary>
public sealed class LiveProductionWiringRuleTests
{
    private const string MarkerStubs = """
        namespace Bifrost.Conventions
        {
            [System.AttributeUsage(System.AttributeTargets.All)]
            internal sealed class TestSeamAttribute : System.Attribute
            {
                public string? Reason { get; set; }
            }

            [System.AttributeUsage(System.AttributeTargets.Method)]
            internal sealed class SingleRowStoreCommandAttribute : System.Attribute
            {
            }
        }

        namespace Npgsql
        {
            public sealed class NpgsqlCommand
            {
                public int ExecuteNonQuery() => 0;
            }
        }
        """;

    private static string DefaultScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi033,
        """
        "owners": ["Fixture.Product.WorkflowStore"],
        "entryPoint": "a live production caller, deletion of dead code, or a read-only [TestSeam(Reason = \"...\")] inspection probe"
        """);

    [Test]
    public async Task RejectsUnwiredPrivateAndInternalMethodsWhileAllowingTransitivelyWiredHelpers()
    {
        string source = MarkerStubs + """

            namespace Fixture.Product
            {
                public sealed class RuntimeService
                {
                    public int Execute(int value) => ComputeInternal(value);

                    internal static int ComputeInternal(int value) => DoubleValue(value);

                    private static int DoubleValue(int value) => value * 2;

                    internal static int DeadInternalHelper(int value) => value + 1;

                    private static int DeadPrivateHelper(int value) => value - 1;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi033, BfiCatalog.Bfi033]);
    }

    [Test]
    public async Task RecognizesOnlyTheCompilerLookupForADeclaredUnionCase()
    {
        const string source = """
            namespace System.Runtime.CompilerServices
            {
                [System.AttributeUsage(System.AttributeTargets.Struct)]
                internal sealed class UnionAttribute : System.Attribute { }
            }

            namespace Fixture.Product
            {
                public sealed class Owner
                {
                    [System.Runtime.CompilerServices.Union]
                    private readonly struct Choice
                    {
                        public Choice(int value) => Value = value;
                        public object Value { get; }
                        public bool HasValue => true;
                        public bool TryGetValue(out int value) { value = (int)Value; return true; }
                        public bool TryGetValue(out string value) { value = ""; return false; }
                    }

                    private readonly struct Lookup
                    {
                        public Lookup(int key) { }
                        public bool TryGetValue(out int value) { value = 0; return false; }
                    }
                }
            }
            """;
        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi033, BfiCatalog.Bfi033]);
        var sites = result.Diagnostics.Select(static d => d.Location.SourceTree?.GetText()
            .Lines.GetLineFromPosition(d.Location.SourceSpan.Start).ToString().Trim()).ToArray();
        await Assert.That(sites.Any(static site => site?.Contains("out string value", StringComparison.Ordinal) == true)).IsTrue();
        await Assert.That(sites.Any(static site => site?.Contains("value = 0", StringComparison.Ordinal) == true)).IsTrue();
    }

    [Test]
    public async Task AllowsInternalMethodsWhenAssemblyExposesInternalsToEnrolledProductFriend()
    {
        string friendScope = $$"""
            {
              "rules": {
                "{{BfiCatalog.Bfi033}}": {
                  "projects": ["{{AnalyzerHarness.Project}}", "Fixture.Server"],
                  "entryPoint": "a live production caller, deletion of dead code, or a read-only [TestSeam(Reason = \"...\")] inspection probe"
                }
              }
            }
            """;

        const string source = """
            [assembly: System.Runtime.CompilerServices.InternalsVisibleTo("Fixture.Server")]

            namespace Fixture.Product
            {
                internal static class SharedKernelBridge
                {
                    internal static int BridgeForServer(int value) => value + 10;

                    private static int StillUnwiredPrivate(int value) => value - 10;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, friendScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi033]);
    }

    [Test]
    public async Task AcceptsReadOnlyTestSeamWithReasonAndRejectsMissingReason()
    {
        string source = MarkerStubs + """

            namespace Fixture.Product
            {
                public sealed class InMemoryLedger
                {
                    private int count;

                    public void Increment() => this.count++;

                    [Bifrost.Conventions.TestSeam(Reason = "Read-only count probe verified by unit tests.")]
                    internal int PeekCount() => this.count;

                    [Bifrost.Conventions.TestSeam]
                    internal int PeekWithoutReason() => this.count;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi033, BfiCatalog.Bfi033]);
    }

    [Test]
    public async Task RejectsTestSeamOnStoreOwnerSingleRowCommandRawNpgsqlAndGroupCommitLane()
    {
        string source = MarkerStubs + """

            namespace Fixture.Product
            {
                internal sealed class GroupCommitLane<TIn, TOut>
                {
                    [Bifrost.Conventions.TestSeam(Reason = "Forbidden on GroupCommitLane.")]
                    internal int PendingCount() => 0;
                }

                internal sealed class WorkflowStore
                {
                    [Bifrost.Conventions.TestSeam(Reason = "Forbidden on store owner.")]
                    internal int ReadWatermark() => 0;
                }

                public sealed class AuxiliaryPersistence
                {
                    [Bifrost.Conventions.SingleRowStoreCommand]
                    [Bifrost.Conventions.TestSeam(Reason = "Forbidden on SingleRowStoreCommand.")]
                    internal static int SingleRowWrite() => 0;

                    [Bifrost.Conventions.TestSeam(Reason = "Forbidden on raw Npgsql command wrapper.")]
                    internal static int RawSqlWrite()
                    {
                        var cmd = new Npgsql.NpgsqlCommand();
                        return cmd.ExecuteNonQuery();
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(
        [
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
            BfiCatalog.Bfi033,
        ]);
    }

    [Test]
    public async Task Bfi022RejectsRentRelaxedInDigestAndAuthenticatedEnvelopeProducers()
    {
        string scope = AnalyzerHarness.Scope(
            BfiCatalog.Bfi022,
            """
            "lists": {
              "writerOwners": ["Fixture.Product.PooledJsonWriterScope"],
              "sortOwners": ["Fixture.Product.CanonicalJsonDigest"],
              "detachOwners": ["Fixture.Product.DetachedJson"]
            }
            """);

        const string source = """
            namespace Fixture.Product
            {
                public readonly struct PooledJsonWriterScope : System.IDisposable
                {
                    public static PooledJsonWriterScope RentRelaxed() => default;
                    public static PooledJsonWriterScope RentValidatedRelaxed() => default;
                    public static PooledJsonWriterScope RentDefaultEscaping() => default;
                    public void Dispose() { }
                }

                public static class ScopedQueryCursor
                {
                    public static void EncodeBad()
                    {
                        using var scope = PooledJsonWriterScope.RentRelaxed();
                    }

                    public static void EncodeGood()
                    {
                        using var scope = PooledJsonWriterScope.RentDefaultEscaping();
                    }
                }

                public static class EnvelopeBuilder
                {
                    public static void BuildSignaturePayloadBad()
                    {
                        using var scope = PooledJsonWriterScope.RentValidatedRelaxed();
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi022]);
    }
}
