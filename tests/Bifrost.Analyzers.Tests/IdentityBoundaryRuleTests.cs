// =============================================================================
// <copyright file="IdentityBoundaryRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI004: a protected boundary takes typed identities and never a default one (U-13).</summary>
public sealed class IdentityBoundaryRuleTests
{
    private const string Identities = """
        namespace Fixture.Product
        {
            public readonly record struct RunId(System.Guid Value);

            public readonly record struct LeaseId(System.Guid Value);
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(
        BfiCatalog.Bfi004,
        """
        "boundaries": ["Fixture.Product.KernelStore"],
        "identityTypes": ["Fixture.Product.RunId", "Fixture.Product.LeaseId"]
        """);

    [Test]
    public async Task TypedIdentitiesFromTheCodecAreValid()
    {
        var result = await AnalyzerHarness.RunAsync(Identities + """
            namespace Fixture.Product
            {
                public sealed class KernelStore
                {
                    public bool TryClaim(RunId run, LeaseId lease, int attempt) => attempt > 0;

                    private bool Probe(System.Guid runId) => runId != System.Guid.Empty;
                }

                public sealed class Host
                {
                    public void Untyped(System.Guid runId)
                    {
                    }

                    public bool Claim(KernelStore store, System.Guid run, System.Guid lease) =>
                        store.TryClaim(new RunId(run), new LeaseId(lease), 1);
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task UntypedParameterAndDefaultArgumentsReportBfi004()
    {
        var result = await AnalyzerHarness.RunAsync(Identities + """
            namespace Fixture.Product
            {
                public sealed class KernelStore
                {
                    public bool TryClaim(RunId run, LeaseId lease, int attempt) => attempt > 0;

                    public bool TryRelease(System.Guid runId, long leaseToken) => leaseToken > 0;

                    internal bool TryRenew(RunId run, LeaseId lease = default) => true;
                }

                public sealed class Host
                {
                    public bool Claim(KernelStore store, RunId run) =>
                        store.TryClaim(run, default, 1) && store.TryClaim(new RunId(), new LeaseId(System.Guid.Empty), 1) && store.TryRenew(run);
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(Enumerable.Repeat(BfiCatalog.Bfi004, 6).ToList());
        await Assert.That(result.Diagnostics.Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)))
            .Contains(message => message.Contains("System.Guid runId", StringComparison.Ordinal) && message.Contains("(" + BfiCatalog.UntypedIdentity.Invariant + ")", StringComparison.Ordinal));
    }
}
