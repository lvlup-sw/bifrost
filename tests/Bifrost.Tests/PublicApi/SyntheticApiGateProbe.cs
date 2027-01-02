// =============================================================================
// <copyright file="SyntheticApiGateProbe.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Xml.Linq;
using Bifrost.Tests.FixtureExport;
using Bifrost.Tests.Shared;

namespace Bifrost.Tests.PublicApi;

/// <summary>
/// Canonical verification owner (U-24, BFI035) that exercises <c>scripts/check-builder-api-stability.sh</c>
/// against a 1-file synthetic packable project in a temporary directory without mutating tracked
/// repository baselines or recompiling <c>src/Bifrost</c> / <c>src/Bifrost.Ontology</c>.
/// </summary>
internal static class SyntheticApiGateProbe
{
    private const string SyntheticMemberLine =
        "static SyntheticApi.ProbeSurface.Ping(int value) -> int";

    private const string SyntheticSource = """
        namespace SyntheticApi;

        public sealed class ProbeSurface
        {
            public static int Ping(int value) => value + 1;
        }
        """;

    private static readonly TimeSpan GateTimeout = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Creates a 1-file synthetic packable project wired with the repository's
    /// <c>Lvlup.Build</c> PublicApiAnalyzers profile, verifies <c>scripts/check-builder-api-stability.sh</c>
    /// fails closed on synthetic <c>RS0016</c> drift, and verifies it passes once the baseline is restored.
    /// </summary>
    /// <param name="currentTfm">The active target framework moniker (for example <c>net10.0</c>).</param>
    /// <returns>The drift run and clean run results.</returns>
    public static async Task<((int ExitCode, string Output) Drift, (int ExitCode, string Output) Clean)>
        RunDriftAndRestoreAsync(string currentTfm)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(currentTfm);

        var tempDir = Directory.CreateTempSubdirectory("bifrost-synthetic-api-gate-").FullName;
        try
        {
            var projectPath = Path.Combine(tempDir, "SyntheticApi.csproj");
            var sourcePath = Path.Combine(tempDir, "ProbeSurface.cs");
            var apiDir = Path.Combine(tempDir, "PublicAPI", currentTfm);
            Directory.CreateDirectory(apiDir);

            var shippedPath = Path.Combine(apiDir, "PublicAPI.Shipped.txt");
            var unshippedPath = Path.Combine(apiDir, "PublicAPI.Unshipped.txt");
            var lvlupBuildVersion = ReadLvlupBuildVersion();

            await File.WriteAllTextAsync(sourcePath, SyntheticSource);
            await File.WriteAllTextAsync(projectPath, BuildSyntheticProject(currentTfm, lvlupBuildVersion));
            await File.WriteAllTextAsync(unshippedPath, "#nullable enable\n");

            await File.WriteAllTextAsync(shippedPath, "#nullable enable\nSyntheticApi.ProbeSurface\nSyntheticApi.ProbeSurface.ProbeSurface() -> void\n");
            var drift = await RunGateScriptAsync(projectPath, currentTfm, Path.Combine(tempDir, "out-drift"));

            await File.WriteAllTextAsync(
                shippedPath,
                $"#nullable enable\nSyntheticApi.ProbeSurface\nSyntheticApi.ProbeSurface.ProbeSurface() -> void\n{SyntheticMemberLine}\n");
            var clean = await RunGateScriptAsync(projectPath, currentTfm, Path.Combine(tempDir, "out-clean"));

            return (drift, clean);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    private static string BuildSyntheticProject(string tfm, string lvlupBuildVersion) => $$"""
        <Project Sdk="Microsoft.NET.Sdk">
          <PropertyGroup>
            <TargetFramework>{{tfm}}</TargetFramework>
            <Nullable>enable</Nullable>
            <ImplicitUsings>enable</ImplicitUsings>
            <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
            <ManagePackageVersionsCentrally>false</ManagePackageVersionsCentrally>
            <LvlupPublicApiConventions>true</LvlupPublicApiConventions>
            <LvlupConfigureAwait>false</LvlupConfigureAwait>
            <NoWarn>$(NoWarn);VSTHRD111;SA1600;SA1633;SA1611;SA1615</NoWarn>
            <MinVerSkip>true</MinVerSkip>
            <IsPackable>true</IsPackable>
          </PropertyGroup>
          <ItemGroup>
            <PackageReference Include="Lvlup.Build" Version="{{lvlupBuildVersion}}" PrivateAssets="all" />
          </ItemGroup>
        </Project>
        """;

    private static string ReadLvlupBuildVersion()
    {
        var packagesProps = Path.Combine(FixturePaths.RepoRoot, "Directory.Packages.props");
        var doc = XDocument.Load(packagesProps);
        var version = doc.Descendants("PackageVersion")
            .FirstOrDefault(static el => string.Equals((string?)el.Attribute("Include"), "Lvlup.Build", StringComparison.Ordinal))
            ?.Attribute("Version")?.Value;
        return !string.IsNullOrWhiteSpace(version)
            ? version
            : throw new InvalidOperationException("Lvlup.Build PackageVersion not found in Directory.Packages.props.");
    }

    private static async Task<(int ExitCode, string Output)> RunGateScriptAsync(
        string projectPath,
        string currentTfm,
        string outputDir)
    {
        var gateScript = Path.Combine(FixturePaths.RepoRoot, "scripts", "check-builder-api-stability.sh");
        var psi = new ProcessStartInfo("bash")
        {
            WorkingDirectory = FixturePaths.RepoRoot,
        };
        psi.ArgumentList.Add(gateScript);
        psi.ArgumentList.Add(projectPath);
        psi.Environment["BIFROST_BUILDER_API_TARGET_FRAMEWORK"] = currentTfm;
        psi.Environment["BIFROST_BUILDER_API_OUTPUT_DIR"] = outputDir;

        var (exitCode, stdout, stderr) = await AsyncResourceStack.RunProcessAsync(psi, GateTimeout);
        return (exitCode, stdout + stderr);
    }
}
