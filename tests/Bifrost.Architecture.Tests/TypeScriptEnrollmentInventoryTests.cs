// =============================================================================
// <copyright file="TypeScriptEnrollmentInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// DR-20: the closed world of the tracked JS/TS files. Each file belongs to exactly one of three sets: the sources
/// of a typed project (<c>tools/conventions/enrollment.json</c>, all BFT rules), the enrolled scripts and the
/// generated or vendored exclusions (both in <c>tools/conventions/script-enrollment.json</c>; BFT000 and BFT005
/// apply to the scripts). The equality is exact in both directions: no file outside the sets, no file in two sets,
/// and no entry without a file. <c>tools/conventions/bifrost-ts-rules.mjs --scripts</c> reports the same breaks as
/// BFT000 findings, and this suite pins what that tool cannot: the exclusions and the wiring of the CI step.
/// Scope limit: the closed world holds files by their JS or TS extension, so the inline <c>&lt;script&gt;</c> blocks
/// of <c>.astro</c> components, the client code of <c>benchmarks/site</c>, are outside it. No BFT rule reads them,
/// because the tool parses whole JS or TS files and has no <c>.astro</c> extractor. They are benchmark website code,
/// not product code.
/// </summary>
public sealed class TypeScriptEnrollmentInventoryTests
{
    private const string ProjectEnrollmentPath = "tools/conventions/enrollment.json";

    private const string ScriptEnrollmentPath = "tools/conventions/script-enrollment.json";

    private static readonly string[] Extensions = [".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs"];

    /// <summary>The only paths that no BFT rule reads: generated output and the vendored convention snapshot.</summary>
    private static readonly string[] PinnedGeneratedOrVendored =
    [
        "contracts/typescript/generated.ts",
        "src/Bifrost.Platform.Contracts/Generated/zod/",
        "tools/conventions/typescript/",
    ];

    /// <summary>The projects that the typed BFT rules check with a compiler program.</summary>
    private static readonly string[] PinnedTypedProjects = ["bifrost-wire", "bifrost-sdk"];

    /// <summary>Every tracked JS/TS file is in exactly one enrollment set, and every enrollment entry matches a file.</summary>
    [Test]
    public async Task EveryTrackedJsTsFile_BelongsToExactlyOneEnrollmentSet()
    {
        var tracked = TrackedSources();

        var result = Evaluate(tracked, LoadWorld());

        await Assert.That(tracked).IsNotEmpty();
        await Assert.That(result.Unenrolled).IsEmpty()
            .Because("every tracked JS/TS file must be a typed-project source, an enrolled script or a pinned exclusion:\n" + string.Join("\n", result.Unenrolled));
        await Assert.That(result.Overlapping).IsEmpty()
            .Because("a JS/TS file must be in one enrollment set only:\n" + string.Join("\n", result.Overlapping));
        await Assert.That(result.Stale).IsEmpty()
            .Because("an enrollment entry that matches no tracked file, or that is listed twice, must be removed:\n" + string.Join("\n", result.Stale));
    }

    /// <summary>The exclusions and the typed projects are the pinned ones, so a new exemption changes this test.</summary>
    [Test]
    public async Task ScriptEnrollment_ExcludesOnlyThePinnedPaths_AndTypesOnlyThePinnedProjects()
    {
        var world = LoadWorld();

        await Assert.That(world.Excluded).IsEquivalentTo(PinnedGeneratedOrVendored);
        await Assert.That(world.Projects.Select(project => project.Id).ToList()).IsEquivalentTo(PinnedTypedProjects);
        await Assert.That(world.Scripts).IsNotEmpty();
    }

    /// <summary>Moving a typed source to the script list would skip all checks that use the type checker.</summary>
    [Test]
    public async Task TypedProjects_CoverEveryAuthoredSourceInTheirBuildRoots()
    {
        var world = LoadWorld();
        var files = TrackedSources();

        await AssertTypedProject(world, files, "bifrost-sdk", "contracts/sdk/src/", "contracts/sdk/tsconfig.json");
        await AssertTypedProject(world, files, "bifrost-wire", "contracts/typescript/", "contracts/tsconfig.json");
    }

    /// <summary>Comment placement runs on the same source set as the BFT rules.</summary>
    [Test]
    public async Task CommentPlacement_CoversAllAuthoredSources()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("tools/conventions/comment-enrollment.json")));
        var project = doc.RootElement.GetProperty("projects").EnumerateArray().Single();

        await Assert.That(Text(project.GetProperty("id"))).IsEqualTo("bifrost-authored");
        await Assert.That(Texts(project.GetProperty("sources"))).IsEquivalentTo(["."]);
        await Assert.That(Texts(project.GetProperty("excluded")))
            .IsEquivalentTo(PinnedGeneratedOrVendored.Select(path => path.TrimEnd('/')).ToList());
    }

    /// <summary>Broken controls cover missing files, overlaps and stale or repeated entries.</summary>
    [Test]
    public async Task BrokenControls_EachBreakOfTheClosedWorldFails()
    {
        var tracked = TrackedSources();
        var world = LoadWorld();

        var rogue = Evaluate([.. tracked, "unclassified/rogue.ts"], world);
        await Assert.That(rogue.Unenrolled).IsEquivalentTo(["unclassified/rogue.ts"]);

        var twice = Evaluate(tracked, world with { Scripts = [.. world.Scripts, "contracts/typescript/index.ts"] });
        await Assert.That(twice.Overlapping).IsEquivalentTo(["contracts/typescript/index.ts"]);

        var staleScript = Evaluate(tracked, world with { Scripts = [.. world.Scripts, "scripts/does-not-exist.mjs"] });
        await Assert.That(staleScript.Stale).IsEquivalentTo(["scripts/does-not-exist.mjs"]);

        var staleExclusion = Evaluate(tracked, world with { Excluded = [.. world.Excluded, "does-not-exist/generated/"] });
        await Assert.That(staleExclusion.Stale).IsEquivalentTo(["does-not-exist/generated/"]);

        var duplicate = Evaluate(tracked, world with { Scripts = [.. world.Scripts, world.Scripts[0]] });
        await Assert.That(duplicate.Stale).IsEquivalentTo([world.Scripts[0]]);
    }

    /// <summary>The conventions step runs the BFT rules over both typed projects and over the enrolled scripts.</summary>
    [Test]
    public async Task ConventionsStep_RunsTheTypeScriptRulesOverEachEnrollmentSet()
    {
        var wire = PackageScript("contracts/package.json", "conventions:check");
        var scripts = PackageScript("contracts/package.json", "conventions:scripts");
        var sdk = PackageScript("contracts/sdk/package.json", "conventions:check");
        var step = File.ReadAllText(RepoTree.RequireFile("scripts/ci/conventions.sh"));

        await Assert.That(wire).EndsWith("&& node ../tools/conventions/bifrost-ts-rules.mjs --project bifrost-wire");
        await Assert.That(sdk).Contains("node --test ../../tools/conventions/bifrost-ts-rules.test.mjs");
        await Assert.That(sdk).EndsWith("&& node ../../tools/conventions/bifrost-ts-rules.mjs --project bifrost-sdk");
        await Assert.That(scripts).IsEqualTo("node ../tools/conventions/bifrost-ts-rules.mjs --scripts");
        await Assert.That(step).Contains("npm --prefix contracts run --silent conventions:check");
        await Assert.That(step).Contains("npm --prefix contracts/sdk run --silent conventions:check");
        await Assert.That(step).Contains("npm --prefix contracts run --silent conventions:scripts");
        await Assert.That(step).Contains("npm --prefix contracts run --silent conventions:comments:all");
    }

    /// <summary>Verifies verification/policy/repository.json enables typescript alongside csharp.</summary>
    [Test]
    public async Task PolicyRepository_EnablesTypeScriptAlongsideCSharp()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("verification/policy/repository.json")));
        var languages = doc.RootElement.GetProperty("languages").EnumerateArray().Select(e => e.GetString()).ToList();

        await Assert.That(languages).Contains("csharp").And.Contains("typescript");
    }

    /// <summary>Both convention runners must cover all authored files in the project's build root.</summary>
    private static async Task AssertTypedProject(
        EnrollmentWorld world,
        IReadOnlyList<string> files,
        string id,
        string root,
        string config)
    {
        var project = world.Projects.Single(project => project.Id == id);
        var expected = files.Where(file => file.StartsWith(root, StringComparison.Ordinal))
            .Except(PinnedGeneratedOrVendored, StringComparer.Ordinal)
            .ToList();

        await Assert.That(expected).IsNotEmpty();
        await Assert.That(project.Config).IsEqualTo(config);
        await Assert.That(project.TypedSources).IsEquivalentTo(project.Sources);
        await Assert.That(files.Where(project.Holds).ToList()).IsEquivalentTo(expected);
    }

    /// <summary>Lists the tracked JS/TS files in ordinal order.</summary>
    private static List<string> TrackedSources() =>
        RepoTree.TrackedFiles
            .Where(path => Extensions.Any(extension => path.EndsWith(extension, StringComparison.OrdinalIgnoreCase)))
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>Reads both enrollment files.</summary>
    private static EnrollmentWorld LoadWorld()
    {
        using var projects = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile(ProjectEnrollmentPath)));
        using var scripts = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile(ScriptEnrollmentPath)));
        var typed = projects.RootElement.GetProperty("projects").EnumerateArray()
            .Select(project => new TypedProject(
                Text(project.GetProperty("id")),
                Text(project.GetProperty("tsconfig")),
                Texts(project.GetProperty("sources")),
                Texts(project.GetProperty("typedSources")),
                Texts(project.GetProperty("excluded"))))
            .ToList();
        var excluded = scripts.RootElement.GetProperty("excluded").EnumerateArray()
            .Select(entry => Text(entry.GetProperty("path")))
            .ToList();

        return new EnrollmentWorld(typed, Texts(scripts.RootElement.GetProperty("scripts")), excluded);
    }

    /// <summary>Reads one script of a package manifest.</summary>
    private static string PackageScript(string manifestPath, string name)
    {
        using var manifest = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile(manifestPath)));

        return Text(manifest.RootElement.GetProperty("scripts").GetProperty(name));
    }

    /// <summary>Reads a JSON string that must be present.</summary>
    private static string Text(JsonElement element) =>
        element.GetString() ?? throw new InvalidDataException("An enrollment or manifest value is not a string.");

    /// <summary>Reads a JSON array of strings.</summary>
    private static List<string> Texts(JsonElement array) => array.EnumerateArray().Select(Text).ToList();

    /// <summary>True when the file is the entry, or lies below an entry that names a directory.</summary>
    private static bool Covers(string entry, string file) =>
        file == entry || file.StartsWith(entry.EndsWith('/') ? entry : entry + "/", StringComparison.Ordinal);

    /// <summary>Names the enrollment sets that hold one file.</summary>
    private static List<string> SetsOf(string file, EnrollmentWorld world, HashSet<string> scripts)
    {
        var sets = world.Projects.Where(project => project.Holds(file)).Select(project => project.Id).ToList();
        if (scripts.Contains(file))
        {
            sets.Add("scripts");
        }

        if (world.Excluded.Any(entry => Covers(entry, file)))
        {
            sets.Add("excluded");
        }

        return sets;
    }

    /// <summary>Sorts the files into their sets and collects each break of the closed world.</summary>
    private static Evaluation Evaluate(IReadOnlyList<string> files, EnrollmentWorld world)
    {
        var scripts = new HashSet<string>(world.Scripts, StringComparer.Ordinal);
        var tracked = new HashSet<string>(files, StringComparer.Ordinal);
        var memberships = files.Select(file => (Name: file, Sets: SetsOf(file, world, scripts))).ToList();
        var repeated = world.Scripts.GroupBy(entry => entry, StringComparer.Ordinal)
            .Where(entries => entries.Count() > 1)
            .Select(entries => entries.Key);
        var prefixes = world.Excluded.Concat(world.Projects.SelectMany(project => project.Sources.Concat(project.Excluded)));
        var stale = world.Scripts.Where(entry => !tracked.Contains(entry))
            .Concat(repeated)
            .Concat(prefixes.Where(entry => !files.Any(file => Covers(entry, file))))
            .Order(StringComparer.Ordinal)
            .ToList();

        return new Evaluation(
            memberships.Where(membership => membership.Sets.Count == 0).Select(membership => membership.Name).ToList(),
            memberships.Where(membership => membership.Sets.Count > 1).Select(membership => membership.Name).ToList(),
            stale);
    }

    /// <summary>One typed project of <c>enrollment.json</c>.</summary>
    private sealed record TypedProject(
        string Id,
        string Config,
        IReadOnlyList<string> Sources,
        IReadOnlyList<string> TypedSources,
        IReadOnlyList<string> Excluded)
    {
        /// <summary>True when the file is a source of the project and not one of its exclusions.</summary>
        public bool Holds(string file) =>
            Sources.Any(entry => Covers(entry, file)) && !Excluded.Any(entry => Covers(entry, file));
    }

    /// <summary>The three enrollment sets.</summary>
    private sealed record EnrollmentWorld(
        IReadOnlyList<TypedProject> Projects,
        IReadOnlyList<string> Scripts,
        IReadOnlyList<string> Excluded);

    /// <summary>The breaks of the closed world.</summary>
    private sealed record Evaluation(List<string> Unenrolled, List<string> Overlapping, List<string> Stale);
}
