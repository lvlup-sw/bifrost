// =============================================================================
// <copyright file="CoverageGateTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Check 24.6 (U-24): unit tests and broken controls for <c>eng/Bifrost.Coverage</c>:
/// shipping-assembly Cobertura module boundary, <c>TRX_ONLY</c> meta-suite mode,
/// 10s default / 25s allowlist per-test duration ceilings, and stale allowlist detection.
/// </summary>
public sealed class CoverageGateTests
{
    [Test]
    public async Task CheckCoverageAcceptsShippingProductAssembliesAndRejectsTestToolAndThirdPartyModules()
    {
        string tempDir = CreateTempDir();
        try
        {
            string validXml = Path.Combine(tempDir, "valid.cobertura.xml");
            File.WriteAllText(validXml, BuildCobertura("Bifrost", "Bifrost.Durable", "Bifrost.Server"));
            var (names, valid, covered) = Bifrost.Coverage.Program.CheckCoverage(validXml, allowEmpty: false);
            await Assert.That(names).IsEquivalentTo(["Bifrost", "Bifrost.Durable", "Bifrost.Server"]);
            await Assert.That((int)valid).IsEqualTo(100);
            await Assert.That((int)covered).IsEqualTo(85);

            foreach (string forbidden in (string[])[
                "Bifrost.Server.Tests",
                "Bifrost.Analyzers",
                "Bifrost.Coverage",
                "Bifrost.RuntimeParity",
                "CustomProbe",
                "JasperFx.Core",
                "Wolverine",
                "Marten",
                "Weasel.Postgresql",
                "Npgsql"])
            {
                string badXml = Path.Combine(tempDir, forbidden + ".cobertura.xml");
                File.WriteAllText(badXml, BuildCobertura("Bifrost", forbidden));
                await AssertCheckCoverageThrowsAsync(badXml);
            }
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    [Test]
    public async Task BatchCommandSupportsTrxOnlyMetaSuitesAndEnforcesTenSecondDurationCeiling()
    {
        string tempDir = CreateTempDir();
        try
        {
            string fastTrx = Path.Combine(tempDir, "fast.trx");
            File.WriteAllText(fastTrx, BuildTrx(("FastCase", "00:00:01.2500000")));

            int okCode = Bifrost.Coverage.Program.ResolveCommand(["batch", fastTrx + "|" + Bifrost.Coverage.Program.TrxOnlyToken]);
            await Assert.That(okCode).IsEqualTo(0);

            string slowTrx = Path.Combine(tempDir, "slow.trx");
            File.WriteAllText(slowTrx, BuildTrx(("SlowCase", "00:00:12.5000000")));
            await AssertResolveThrowsAsync(["batch", slowTrx + "|" + Bifrost.Coverage.Program.TrxOnlyToken]);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    [Test]
    public async Task SlowTestAllowlistAllowsUpToTwentyFiveSecondsAndRejectsOverCeilingOrStaleEntries()
    {
        string tempDir = CreateTempDir();
        try
        {
            string allowlist = Path.Combine(tempDir, "slow.tsv");
            File.WriteAllText(allowlist, "# comment\nBifrost.Server.Tests\tIntentionalLockWaitCase\tintentional lock wait\n");

            string withinAllowlistTrx = Path.Combine(tempDir, "within.trx");
            File.WriteAllText(withinAllowlistTrx, BuildTrx(("IntentionalLockWaitCase", "00:00:18.0000000")));
            int okCode = Bifrost.Coverage.Program.ResolveCommand(
                ["batch", "--slow-allowlist", allowlist, withinAllowlistTrx + "|" + Bifrost.Coverage.Program.TrxOnlyToken]);
            await Assert.That(okCode).IsEqualTo(0);

            string overCeilingTrx = Path.Combine(tempDir, "over.trx");
            File.WriteAllText(overCeilingTrx, BuildTrx(("IntentionalLockWaitCase", "00:00:26.0000000")));
            await AssertResolveThrowsAsync(
                ["batch", "--slow-allowlist", allowlist, overCeilingTrx + "|" + Bifrost.Coverage.Program.TrxOnlyToken]);

            string staleTrx = Path.Combine(tempDir, "stale.trx");
            File.WriteAllText(staleTrx, BuildTrx(("DifferentFastCase", "00:00:00.5000000")));
            await AssertResolveThrowsAsync(
                ["batch", "--slow-allowlist", allowlist, staleTrx + "|" + Bifrost.Coverage.Program.TrxOnlyToken]);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    private static async Task AssertCheckCoverageThrowsAsync(string badXml) =>
        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.Run(() => Bifrost.Coverage.Program.CheckCoverage(badXml, allowEmpty: false)));

    private static async Task AssertResolveThrowsAsync(string[] args) =>
        await Assert.ThrowsAsync<InvalidDataException>(
            () => Task.Run(() => Bifrost.Coverage.Program.ResolveCommand(args)));

    private static string CreateTempDir()
    {
        string path = Path.Combine(Path.GetTempPath(), "bifrost-cov-gate-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(path);
        return path;
    }

    private static string BuildCobertura(params string[] packageNames)
    {
        string packages = string.Join(
            Environment.NewLine,
            packageNames.Select(name => $"    <package name=\"{name}\" line-rate=\"0.85\" branch-rate=\"0.5\" complexity=\"1\" />"));
        return $"""
            <coverage lines-valid="100" lines-covered="85" line-rate="0.85">
              <packages>
            {packages}
              </packages>
            </coverage>
            """;
    }

    private static string BuildTrx(params (string TestName, string Duration)[] results)
    {
        string items = string.Join(
            Environment.NewLine,
            results.Select(r => $"    <UnitTestResult testName=\"{r.TestName}\" duration=\"{r.Duration}\" outcome=\"Passed\" />"));
        return $"""
            <TestRun xmlns="http://microsoft.com/schemas/VisualStudio/TeamTest/2010">
              <Results>
            {items}
              </Results>
              <ResultSummary outcome="Completed">
                <Counters total="{results.Length}" executed="{results.Length}" passed="{results.Length}" failed="0" />
              </ResultSummary>
            </TestRun>
            """;
    }
}
