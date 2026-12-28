// -----------------------------------------------------------------------
// <copyright file="NpmPackageParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.IO;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Contracts.Tests;

/// <summary>
/// The npm package and the NuGet package are two shapes of ONE contract version
/// (exarchos#1901). These pin the places that can silently drift apart.
/// </summary>
/// <remarks>
/// The publish workflow already refuses a tag whose version does not match
/// <c>contracts/package.json</c>. That check fires at publish time, on a tag, when
/// the cheapest correction is a retag. These fire on every build, so the drift is
/// caught by the pull request that introduces it.
/// </remarks>
[Property("Category", "Unit")]
public sealed partial class NpmPackageParityTests
{
    /// <summary>The npm version equals the version of the NuGet project.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task NpmVersion_EqualsPinnedContractsVersion()
    {
        var pinned = PinnedContractsVersion();
        var npm = Manifest().GetProperty("version").GetString();

        await Assert.That(npm).IsEqualTo(pinned)
            .Because(
                "the npm package and the NuGet package project one contract version. A consumer "
                + "that pins the npm package by version must get the schemas that version's C# "
                + "records were generated from.");
    }

    /// <summary>The platform assembly, which ships inside the NuGet package, carries the version of that package.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PlatformAssemblyVersion_EqualsTheNpmVersion()
    {
        var assembly = typeof(ContractsMarker).Assembly.GetName().Version?.ToString(3);

        await Assert.That(assembly).IsEqualTo(Manifest().GetProperty("version").GetString());
    }

    /// <summary>The release workflow can publish one manifest to either registry.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Manifest_LeavesRegistrySelectionToTheReleaseWorkflow()
    {
        var manifest = Manifest();

        await Assert.That(manifest.TryGetProperty("private", out _)).IsFalse()
            .Because("a manifest marked private cannot be published at all.");

        await Assert.That(manifest.TryGetProperty("publishConfig", out _)).IsFalse()
            .Because("the public and transition steps publish the same manifest to different registries.");
        await Assert.That(manifest.GetProperty("license").GetString()).IsEqualTo("Apache-2.0");
    }

    /// <summary>
    /// <c>zod</c> is declared as a peer dependency, not only as a dev dependency.
    /// </summary>
    /// <remarks>
    /// The emitted modules call <c>z.enum(...)</c> and friends at module scope, so
    /// zod is RUNTIME code for a consumer, not a build-time tool. Left as a dev
    /// dependency only, the published package would resolve for us and fail to
    /// import for everyone else.
    /// </remarks>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Zod_IsAPeerDependency()
    {
        var manifest = Manifest();

        await Assert.That(manifest.TryGetProperty("peerDependencies", out var peers)).IsTrue()
            .Because("a consumer must supply zod: the emitted modules execute it at import time.");
        await Assert.That(peers.TryGetProperty("zod", out _)).IsTrue()
            .Because("zod is the one runtime dependency the emitted modules have.");
    }

    /// <summary>Only built output, the schemas and the third-party NOTICE ship, never the TypeScript sources.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Files_ShipsOnlyTheBuiltOutput()
    {
        var files = Manifest().GetProperty("files").EnumerateArray()
            .Select(entry => entry.GetString() ?? string.Empty)
            .ToArray();

        await Assert.That(files).IsEquivalentTo(new[] { "dist", "schemas", "NOTICE" })
            .Because(
                "the package ships compiled JavaScript, declarations and the bundled third-party NOTICE. "
                + "Shipping Generated/zod sources would make the consumer's build depend on our tsconfig.");
    }

    /// <summary>
    /// The <c>exports</c> map resolves the package root, each built module, and
    /// the design unit corpus under <c>design-units/</c>, all inside <c>dist</c>.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Exports_ResolveTheModulesAndTheDesignUnitCorpus()
    {
        var exports = Manifest().GetProperty("exports");
        var keys = exports.EnumerateObject().Select(entry => entry.Name).ToArray();

        await Assert.That(keys).IsEquivalentTo(new[] { ".", "./design-units/*.json", "./fixtures/service-definition-v4/cases.json", "./platform", "./platform/*", "./schemas/*", "./workflow" })
            .Because("a consumer resolves the index and the examples by package specifier, not by a node_modules path.");
        await Assert.That(exports.GetProperty("./design-units/*.json").GetString())
            .IsEqualTo("./dist/platform/design-units/*.json")
            .Because("the corpus is built into dist/design-units/ by the package build.");
        await Assert.That(exports.GetProperty("./fixtures/service-definition-v4/cases.json").GetString())
            .IsEqualTo("./dist/platform/fixtures/service-definition-v4/cases.json")
            .Because("the format 4 fixtures are one file, which the SDK tests and the runtime tests both read.");
        await Assert.That(exports.GetProperty("./platform/*").GetProperty("default").GetString()).IsEqualTo("./dist/platform/*.js");
        await Assert.That(exports.GetProperty("./workflow").GetProperty("default").GetString()).IsEqualTo("./dist/platform/index.js");
        await Assert.That(exports.GetProperty(".").GetProperty("default").GetString()).IsEqualTo("./dist/index.js");
    }

    private static JsonElement Manifest()
    {
        var path = Path.Combine(RepoRoot(), "contracts", "package.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        return document.RootElement.Clone();
    }

    private static string PinnedContractsVersion()
    {
        var path = Path.Combine(
            RepoRoot(), "src", "Bifrost.Contracts", "Bifrost.Contracts.csproj");
        var match = ContractsVersion().Match(File.ReadAllText(path));
        if (!match.Success)
        {
            throw new InvalidOperationException($"no <Version> in {path}");
        }

        return match.Groups["version"].Value;
    }

    private static string RepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null
            && !File.Exists(Path.Combine(directory.FullName, "global.json")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName
            ?? throw new InvalidOperationException(
                $"could not locate the repository root from {AppContext.BaseDirectory}.");
    }

    [GeneratedRegex(@"<Version>(?<version>[^<]+)</Version>")]
    private static partial Regex ContractsVersion();
}
