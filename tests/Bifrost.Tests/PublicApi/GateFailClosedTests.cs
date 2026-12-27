// =============================================================================
// <copyright file="GateFailClosedTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Bifrost.Tests.FixtureExport;

namespace Bifrost.Tests.PublicApi;

/// <summary>
/// #51 builder API-stability gate (PR-B), DIM-6. Proves the gate FAILS CLOSED on
/// real builder API drift, and PASSES on the unmodified baseline.
/// <para>
/// Approach: a REAL build-level proof (not a stubbed log fixture). The test
/// removes one tracked member line from the committed
/// <c>src/Bifrost/PublicAPI/PublicAPI.Shipped.txt</c> (a synthetic drift),
/// drives <c>scripts/check-builder-api-stability.sh</c> end-to-end — which runs
/// <c>dotnet build … /warnaserror</c> with the PublicApiAnalyzers wired exactly
/// as CI does — and asserts the script exits NON-ZERO and emits the VERBATIM
/// remediation message. It then restores the baseline and asserts the
/// unmodified gate exits ZERO. This exercises the analyzer, the .editorconfig
/// scoping, and the script's branch logic together, so it would catch a neutered
/// script, a broken analyzer wiring, OR a baseline that stopped being enforced.
/// </para>
/// <para>
/// Chosen over a stubbed-log fixture because the incremental Bifrost build is
/// ~1s on a warm tree, so a real proof is affordable and strictly stronger: a
/// stub would only test the grep branch, not that the analyzer actually raises
/// RS0016 for a dropped member.
/// </para>
/// <para>
/// These tests mutate tracked files in place, so the class is <see cref="NotInParallelAttribute"/>
/// and every test restores the original bytes in a finally regardless of outcome.
/// </para>
/// </summary>
[NotInParallel("PublicAPI.Shipped.txt-mutation")]
public sealed class GateFailClosedTests
{
    /// <summary>
    /// The verbatim remediation protocol the gate must print on drift. Mirrors
    /// the constant pinned in <see cref="ApiDriftRemediationMessageTests"/> and
    /// the gate script itself — the exarchos bifrost-api-mirror.test.ts
    /// consumer depends on this exact string.
    /// </summary>
    private const string Remediation =
        "Update PublicAPI.Unshipped.txt and add a CHANGELOG entry under Cross-product breaking changes.";

    /// <summary>A tracked member line guaranteed present in the baseline; dropping it is the synthetic drift.</summary>
    private const string DriftLineToRemove =
        "Bifrost.Steps.StepContext.WorkflowId.get -> System.Guid";

    /// <summary>
    /// An Ontology member line guaranteed present in that package's shipped baseline
    /// (rolled from Unshipped for 3.0.0-rc.1, the first Ontology release roll, and shipped in 3.0.0); dropping
    /// it is the synthetic drift for the second gated project.
    /// </summary>
    private const string OntologyDriftLineToRemove =
        "Bifrost.Ontology.OntologyGraphBuilder.Build() -> Bifrost.Ontology.OntologyGraph!";

    private static string CurrentTfm =>
#if NET11_0_OR_GREATER
        "net11.0";
#else
        "net10.0";
#endif

    private static string ShippedBaselinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost", "PublicAPI", CurrentTfm, "PublicAPI.Shipped.txt");

    private static string UnshippedBaselinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost", "PublicAPI", CurrentTfm, "PublicAPI.Unshipped.txt");

    private static string OntologyShippedBaselinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "src", "Bifrost.Ontology", "PublicAPI", CurrentTfm, "PublicAPI.Shipped.txt");

    private static string GateScriptPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "scripts", "check-builder-api-stability.sh");

    private static string PlacementScriptPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "scripts", "check-unshipped-against-tag.sh");

    private static string RolledScriptPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "scripts", "check-public-api-rolled.sh");

    private static string ShipScriptPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "scripts", "ship-public-api.py");

    /// <summary>A member added after the fixture tag; it belongs in Unshipped until a release rolls it.</summary>
    private const string FixtureNewLine =
        "Bifrost.Builders.IBranchBuilder<TState>.Otherwise() -> void";

    private const string BifrostProject = "src/Bifrost/Bifrost.csproj";

    private const string OntologyProject = "src/Bifrost.Ontology/Bifrost.Ontology.csproj";

    /// <summary>The v* tag carried by the throwaway repo the placement-gate proofs run against.</summary>
    private const string FixtureTag = "v1.0.0";

    /// <summary>The header a PublicAPI baseline opens with; the gate skips comment lines.</summary>
    private const string FixtureBaselineHeader = "#nullable enable";

    /// <summary>A member the fixture tag's <c>PublicAPI.Shipped.txt</c> already lists.</summary>
    private const string FixtureTagShippedLine =
        "Bifrost.Builders.IBranchBuilder<TState>.Complete() -> void";

    /// <summary>
    /// One of the three sources the gate reads out of the tag, as it stood at that tag.
    /// Declares a property and a two-parameter factory so both line shapes the gate
    /// reconstructs — accessor by member name, method by name plus parameter types —
    /// have something real to match against.
    /// </summary>
    private const string FixtureScopedSource = """
        namespace Bifrost.Steps;

        public sealed record StepContext
        {
            public string? IdempotencyKey { get; init; }

            public static StepContext Create(Guid workflowId, string stepName) => new();
        }
        """;

    // Guard: the synthetic-drift line must really be in the baseline, else
    // the "drift" would be a no-op and the test would prove nothing.
    //
    // --- DRIFT: drop one tracked member from the shipped baseline. ---
    //
    // Fails closed: non-zero exit.
    //
    // Emits the analyzer drift diagnostic and the VERBATIM remediation.
    //
    // Always restore the committed baseline, even if an assertion threw.
    //
    // --- BASELINE: unmodified baseline must pass (exit zero). ---
    [Test]
    public async Task Gate_FailsClosedWithVerbatimRemediation_OnDrift_ThenPassesOnRestoredBaseline()
    {
        var original = await File.ReadAllTextAsync(ShippedBaselinePath);

        await Assert.That(original)
            .Contains(DriftLineToRemove);

        try
        {
            var drifted = string.Join(
                '\n',
                original
                    .Split('\n')
                    .Where(line => line.Trim() != DriftLineToRemove));
            await File.WriteAllTextAsync(ShippedBaselinePath, drifted);

            var (driftExit, driftOutput) = await RunGateAsync(BifrostProject);

            await Assert.That(driftExit).IsNotEqualTo(0);

            await Assert.That(driftOutput).Contains("RS0016");
            await Assert.That(driftOutput).Contains(Remediation);
        }
        finally
        {
            await File.WriteAllTextAsync(ShippedBaselinePath, original);
        }

        var (cleanExit, cleanOutput) = await RunGateAsync(BifrostProject);

        await Assert.That(cleanExit).IsEqualTo(0);
        await Assert.That(cleanOutput).Contains("Builder public API stable against baseline.");
    }

    /// <summary>
    /// The gate accepts several projects and stops at the first failure. The Ontology
    /// package publishes its own baseline that the exarchos mirror also consumes, so
    /// the same real-build proof runs against it: drop one tracked Ontology member
    /// from <c>PublicAPI.Shipped.txt</c> and require the gate to fail closed with the
    /// verbatim remediation, then pass once the baseline is restored.
    /// </summary>
    [Test]
    public async Task Gate_FailsClosed_OnOntologyBaselineDrift_ThenPassesOnRestoredBaseline()
    {
        var original = await File.ReadAllTextAsync(OntologyShippedBaselinePath);

        await Assert.That(original)
            .Contains(OntologyDriftLineToRemove);

        try
        {
            var drifted = string.Join(
                '\n',
                original
                    .Split('\n')
                    .Where(line => line.Trim() != OntologyDriftLineToRemove));
            await File.WriteAllTextAsync(OntologyShippedBaselinePath, drifted);

            var (driftExit, driftOutput) = await RunGateAsync(OntologyProject);

            await Assert.That(driftExit).IsNotEqualTo(0);
            await Assert.That(driftOutput).Contains("RS0016");
            await Assert.That(driftOutput).Contains(Remediation);
        }
        finally
        {
            await File.WriteAllTextAsync(OntologyShippedBaselinePath, original);
        }

        var (cleanExit, cleanOutput) = await RunGateAsync(OntologyProject);

        await Assert.That(cleanExit).IsEqualTo(0);
        await Assert.That(cleanOutput).Contains("Builder public API stable against baseline (" + OntologyProject + ").");
    }

    /// <summary>
    /// Placement gate self-test. <c>PublicAPI.Shipped.txt</c> is defined as "present in
    /// the last v* release" and <c>PublicAPI.Unshipped.txt</c> as "added since"; the
    /// PublicApiAnalyzers accept a member in either file, so only
    /// <c>scripts/check-unshipped-against-tag.sh</c> keeps the two apart.
    /// <para>
    /// The gate reads the baselines out of the last v* tag with <c>git show</c>, so a
    /// proof anchored on this checkout only runs where that tag and its blobs are
    /// present. The shared build-and-test workflow checks out at depth 1 with no tags,
    /// where the gate is correctly indeterminate (exit 2) rather than fail-closed, so
    /// the logic proof runs against a purpose-built fixture repo instead: a throwaway
    /// git repo carrying both baselines, one scoped source, and a v* tag. All three of
    /// the gate's answers — misplaced by the tag's baseline, misplaced by the tag's
    /// source, and clean — are then provable in any checkout.
    /// </para>
    /// </summary>
    [Test]
    public async Task PlacementGate_FailsClosed_WhenAnUnshippedLineIsAlreadyInTheTagsShippedBaseline()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureTagShippedLine);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains($"already shipped at {FixtureTag} (present in that tag's PublicAPI.Shipped.txt)");
        await Assert.That(output).Contains(FixtureTagShippedLine);
        await Assert.That(output).Contains("Move each flagged line to PublicAPI.Shipped.txt");
    }

    /// <summary>
    /// The second misplacement route: a member the tag's <c>PublicAPI.Shipped.txt</c>
    /// could not list because the .editorconfig re-enable block only brought its file
    /// into analyzer scope after that release. Both line shapes the gate reconstructs
    /// are exercised — a property accessor (matched on member name) and a method
    /// (matched on name plus the parameter type list).
    /// </summary>
    [Test]
    public async Task PlacementGate_FailsClosed_WhenAnUnshippedMemberIsDeclaredInTheTagsScopedSource()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        const string propertyLine = "Bifrost.Steps.StepContext.IdempotencyKey.get -> string?";
        const string methodLine =
            "static Bifrost.Steps.StepContext.Create(System.Guid workflowId, string! stepName) -> Bifrost.Steps.StepContext!";

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, propertyLine, methodLine);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains($"already shipped at {FixtureTag} (declared in that tag's source): {propertyLine}");
        await Assert.That(output).Contains($"already shipped at {FixtureTag} (declared in that tag's source): {methodLine}");
    }

    /// <summary>
    /// Kill fixture for the two fail-closed proofs: an unshipped baseline holding only
    /// genuinely new members must pass. Covers both skip routes — a member of a type the
    /// gate does not inspect, and a member of an in-scope type that the tag's source does
    /// not declare — so a gate that flagged everything would fail here.
    /// </summary>
    [Test]
    public async Task PlacementGate_Passes_WhenEveryUnshippedLineIsGenuinelyNew()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        await fixture.WriteUnshippedAsync(
            FixtureBaselineHeader,
            "Bifrost.Builders.IBranchBuilder<TState>.Abandon() -> void",
            "Bifrost.Steps.StepContext.CompensationDeadline.get -> System.TimeSpan?",
            "static Bifrost.Steps.StepContext.Create(System.Guid workflowId, string! stepName, string! currentPhase) -> Bifrost.Steps.StepContext!");

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(0);
        await Assert.That(output).Contains($"holds only members added since {FixtureTag}");
    }

    /// <summary>
    /// A checkout with no reachable v* tag — the depth-1, tagless checkout the shared
    /// build-and-test workflow performs — must report indeterminate (exit 2), never a
    /// clean pass. Pins the distinction the placement gate depends on: enforcement is
    /// the <c>builder-api-stability</c> CI job, which checks out at depth 0 with tags.
    /// </summary>
    [Test]
    public async Task PlacementGate_IsIndeterminate_WhenNoVersionTagIsReachable()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: false);

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureTagShippedLine);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(2);
        await Assert.That(output).Contains("no v* tag reachable from HEAD; result indeterminate");
    }

    /// <summary>
    /// The committed baselines run through the same gate. Where this checkout can see the
    /// last v* tag the gate must pass; where it cannot (a tagless shallow checkout) the gate
    /// must report missing tags specifically rather than passing when baseline files are missing.
    /// Either way a misplaced committed line (exit 1) or missing committed baseline fails this test.
    /// </summary>
    [Test]
    public async Task PlacementGate_OnCommittedBaseline_PassesOrReportsIndeterminate_ButNeverMisplacement()
    {
        var (exitCode, output) = await RunScriptAsync(FixturePaths.RepoRoot, PlacementScriptPath);

        if (exitCode == 2)
        {
            await Assert.That(output).Contains("no v* tag reachable from HEAD; result indeterminate");
            return;
        }

        await Assert.That(exitCode).IsEqualTo(0);
        await Assert.That(output).Contains("holds only members added since");
    }

    /// <summary>
    /// Verifies that the placement gate falls back cleanly to the pre-TFM tag layout
    /// (<c>src/Bifrost/PublicAPI/PublicAPI.Shipped.txt</c>) when comparing per-TFM
    /// working-tree baselines against an older release tag.
    /// </summary>
    [Test]
    public async Task PlacementGate_FailsClosed_WhenAnUnshippedLineIsInLegacyPreTfmTagsShippedBaseline()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true, legacyTagLayout: true);

        await fixture.WriteUnshippedForTfmAsync("net11.0", FixtureBaselineHeader, FixtureTagShippedLine);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains("src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt");
        await Assert.That(output).Contains($"already shipped at {FixtureTag} (present in that tag's PublicAPI.Shipped.txt)");
        await Assert.That(output).Contains(FixtureTagShippedLine);
    }

    /// <summary>
    /// Verifies that missing per-TFM baseline files fail closed (exit 1) rather than
    /// reporting indeterminate (exit 2).
    /// </summary>
    [Test]
    public async Task PlacementGate_FailsClosed_WhenLocalBaselineFilesAreMissing()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        File.Delete(Path.Combine(fixture.Root, "src", "Bifrost", "PublicAPI", "net11.0", "PublicAPI.Shipped.txt"));

        var (exitCode, output) = await RunScriptAsync(fixture.Root, PlacementScriptPath);

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains("baseline files missing for net11.0");
    }

    /// <summary>
    /// The release check refuses a commit that still lists a member in Unshipped. A tag on such a
    /// commit makes the placement gate fail on every later PR (v4.1.0-rc.5, rc.6 and rc.7, repaired by #500),
    /// so <c>eng/release/pack.sh</c> runs this check before it packs a product tag.
    /// </summary>
    [Test]
    public async Task RolledGate_FailsClosed_WhenAnUnshippedEntryRemains()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        await fixture.WriteUnshippedForTfmAsync("net11.0", FixtureBaselineHeader, FixtureNewLine);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, RolledScriptPath);

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains("src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt::1 unshipped entry");
        await Assert.That(output).DoesNotContain("src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt::");
        await Assert.That(output).Contains("python3 scripts/ship-public-api.py --all");
    }

    /// <summary>
    /// <c>ship-public-api.py --all</c> is the step <c>eng/release/release.sh</c> runs in the release PR.
    /// It moves additions to Shipped, applies <c>*REMOVED*</c> lines, and leaves a commit the release check accepts.
    /// </summary>
    [Test]
    public async Task RolledGate_Passes_AfterShipPublicApiAllRollsTheBaselines()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureNewLine, "*REMOVED*" + FixtureTagShippedLine);

        var (shipExit, shipOutput) = await RunProcessAsync("python3", fixture.Root, ShipScriptPath, "--all");
        var (exitCode, output) = await RunScriptAsync(fixture.Root, RolledScriptPath);
        var shipped = await File.ReadAllTextAsync(
            Path.Combine(fixture.Root, "src", "Bifrost", "PublicAPI", "net10.0", "PublicAPI.Shipped.txt"));
        var unshipped = await File.ReadAllTextAsync(
            Path.Combine(fixture.Root, "src", "Bifrost", "PublicAPI", "net10.0", "PublicAPI.Unshipped.txt"));

        await Assert.That(shipExit).IsEqualTo(0).Because(shipOutput);
        await Assert.That(exitCode).IsEqualTo(0).Because(output);
        await Assert.That(shipped).IsEqualTo(FixtureBaselineHeader + "\n" + FixtureNewLine + "\n");
        await Assert.That(unshipped).IsEqualTo(FixtureBaselineHeader + "\n");
    }

    /// <summary>
    /// A PR that declares a new product tag in <c>eng/release/candidate.json</c> must roll every baseline
    /// in the same change. This is the shape of #497, which declared v4.1.0-rc.7 with 484 unshipped lines.
    /// </summary>
    [Test]
    public async Task RolledGate_DeclaredSince_FailsClosed_WhenANewProductTagIsDeclaredWithoutRolling()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);
        await fixture.WriteCandidateAsync("v1.0.0");
        await fixture.CommitAllAsync("candidate v1.0.0");

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureNewLine);
        await fixture.CommitAllAsync("add a member");
        await fixture.WriteCandidateAsync("v1.1.0");
        await fixture.CommitAllAsync("release: Declare v1.1.0");

        var (exitCode, output) = await RunScriptAsync(fixture.Root, RolledScriptPath, "--declared-since", "HEAD~1");

        await Assert.That(exitCode).IsEqualTo(1);
        await Assert.That(output).Contains("unshipped entry in the release PR for v1.1.0");
    }

    /// <summary>
    /// Ordinary PRs add members to Unshipped between releases. The PR check applies only when the change
    /// declares a new product tag, so a PR that leaves the candidate alone, or declares a contracts tag, passes.
    /// </summary>
    /// <param name="declared">The tag the PR leaves in <c>eng/release/candidate.json</c>.</param>
    [Test]
    [Arguments("v1.0.0")]
    [Arguments("bifrost-contracts-v0.24.0")]
    public async Task RolledGate_DeclaredSince_Passes_WhenNoNewProductTagIsDeclared(string declared)
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);
        await fixture.WriteCandidateAsync("v1.0.0");
        await fixture.CommitAllAsync("candidate v1.0.0");

        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureNewLine);
        await fixture.WriteCandidateAsync(declared);
        await fixture.CommitAllAsync("add a member");

        var (exitCode, output) = await RunScriptAsync(fixture.Root, RolledScriptPath, "--declared-since", "HEAD~1");

        await Assert.That(exitCode).IsEqualTo(0).Because(output);
        await Assert.That(output).Contains("declares no new product tag");
    }

    /// <summary>The release PR that rolls its baselines in the same change passes the PR check.</summary>
    [Test]
    public async Task RolledGate_DeclaredSince_Passes_WhenTheReleasePrRollsEveryBaseline()
    {
        using var fixture = await GitFixture.CreateAsync(tagged: true);
        await fixture.WriteCandidateAsync("v1.0.0");
        await fixture.WriteUnshippedAsync(FixtureBaselineHeader, FixtureNewLine);
        await fixture.CommitAllAsync("candidate v1.0.0 and a new member");

        await fixture.WriteCandidateAsync("v1.1.0");
        var (shipExit, shipOutput) = await RunProcessAsync("python3", fixture.Root, ShipScriptPath, "--all");
        await fixture.CommitAllAsync("release: Declare v1.1.0");

        var (exitCode, output) = await RunScriptAsync(fixture.Root, RolledScriptPath, "--declared-since", "HEAD~1");

        await Assert.That(shipExit).IsEqualTo(0).Because(shipOutput);
        await Assert.That(exitCode).IsEqualTo(0).Because(output);
        await Assert.That(output).Contains("the release PR for v1.1.0 lists its whole surface as shipped");
    }

    private static async Task<(int ExitCode, string Output)> RunGateAsync(params string[] projects)
    {
        var probeOut = Directory.CreateTempSubdirectory("bifrost-builder-api-gate-").FullName;
        try
        {
            var env = new Dictionary<string, string>
            {
                ["BIFROST_BUILDER_API_TARGET_FRAMEWORK"] = CurrentTfm,
                ["BIFROST_BUILDER_API_OUTPUT_DIR"] = probeOut,
            };
            return await RunScriptWithEnvAsync(FixturePaths.RepoRoot, GateScriptPath, env, projects);
        }
        finally
        {
            Directory.Delete(probeOut, recursive: true);
        }
    }

    private static Task<(int ExitCode, string Output)> RunScriptAsync(
        string workingDirectory,
        string scriptPath,
        params string[] arguments)
    {
        return RunScriptWithEnvAsync(workingDirectory, scriptPath, null, arguments);
    }

    private static Task<(int ExitCode, string Output)> RunProcessAsync(
        string interpreter,
        string workingDirectory,
        string scriptPath,
        params string[] arguments)
    {
        return RunScriptWithEnvAsync(workingDirectory, scriptPath, null, arguments, interpreter);
    }

    // Bound the wait so a wedged gate (e.g. a hung `dotnet build`) fails the
    // test deterministically instead of hanging CI. 5 min comfortably covers
    // a cold restore+build while still being a hard ceiling.
    private static async Task<(int ExitCode, string Output)> RunScriptWithEnvAsync(
        string workingDirectory,
        string scriptPath,
        IReadOnlyDictionary<string, string>? environment,
        string[] arguments,
        string interpreter = "bash")
    {
        var psi = new ProcessStartInfo(interpreter)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = workingDirectory,
        };
        psi.ArgumentList.Add(scriptPath);
        foreach (var argument in arguments)
        {
            psi.ArgumentList.Add(argument);
        }

        if (environment is not null)
        {
            foreach (var pair in environment)
            {
                psi.Environment[pair.Key] = pair.Value;
            }
        }

        using var proc = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi)!;
        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        try
        {
            await proc.WaitForExitAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            proc.Kill(entireProcessTree: true);
            var timedOutStdout = await stdoutTask;
            var timedOutStderr = await stderrTask;
            return (-1, $"TIMEOUT: gate did not exit within 5 minutes.\n{timedOutStdout}{timedOutStderr}");
        }

        var stdout = await stdoutTask;
        var stderr = await stderrTask;

        return (proc.ExitCode, stdout + stderr);
    }

    /// <summary>
    /// A throwaway git repo shaped like the paths the placement gate reads — both
    /// PublicAPI baselines and one scoped source, committed and optionally tagged.
    /// The gate resolves its comparison baseline with <c>git show &lt;tag&gt;:&lt;path&gt;</c>,
    /// so proving its logic against a fixture keeps the proof independent of how deep
    /// the surrounding checkout is and whether it carries tags at all.
    /// </summary>
    private sealed class GitFixture : IDisposable
    {
        private static readonly string[] TargetFrameworks = ["net10.0", "net11.0"];

        private GitFixture(string root) => Root = root;

        /// <summary>The fixture repo's working-tree root; the gate runs with this as its cwd.</summary>
        public string Root { get; }

        public static async Task<GitFixture> CreateAsync(bool tagged, bool legacyTagLayout = false)
        {
            var root = Path.Combine(
                Path.GetTempPath(),
                "bifrost-placement-gate-" + Guid.NewGuid().ToString("N"));
            var fixture = new GitFixture(root);

            Directory.CreateDirectory(Path.Combine(root, "src", "Bifrost", "PublicAPI"));
            Directory.CreateDirectory(Path.Combine(root, "src", "Bifrost", "Steps"));

            await File.WriteAllTextAsync(
                Path.Combine(root, "src", "Bifrost", "Steps", "StepContext.cs"),
                FixtureScopedSource + "\n");

            await RunGitAsync(root, "init", "--quiet", "--initial-branch=main");

            if (legacyTagLayout)
            {
                var legacyShipped = Path.Combine(root, "src", "Bifrost", "PublicAPI", "PublicAPI.Shipped.txt");
                var legacyUnshipped = Path.Combine(root, "src", "Bifrost", "PublicAPI", "PublicAPI.Unshipped.txt");
                await File.WriteAllTextAsync(legacyShipped, FixtureBaselineHeader + "\n" + FixtureTagShippedLine + "\n");
                await File.WriteAllTextAsync(legacyUnshipped, FixtureBaselineHeader + "\n");

                await RunGitAsync(root, "add", "--all");
                await RunGitAsync(root, "commit", "--quiet", "--no-verify", "-m", "legacy tag baseline");

                if (tagged)
                {
                    await RunGitAsync(root, "tag", FixtureTag);
                }

                File.Delete(legacyShipped);
                File.Delete(legacyUnshipped);
            }

            foreach (var tfm in TargetFrameworks)
            {
                var tfmDir = Path.Combine(root, "src", "Bifrost", "PublicAPI", tfm);
                Directory.CreateDirectory(tfmDir);
                await File.WriteAllTextAsync(
                    Path.Combine(tfmDir, "PublicAPI.Shipped.txt"),
                    FixtureBaselineHeader + "\n" + FixtureTagShippedLine + "\n");
            }

            await fixture.WriteUnshippedAsync(FixtureBaselineHeader);

            await RunGitAsync(root, "add", "--all");
            await RunGitAsync(root, "commit", "--quiet", "--no-verify", "-m", "fixture baseline");

            if (tagged && !legacyTagLayout)
            {
                await RunGitAsync(root, "tag", FixtureTag);
            }

            return fixture;
        }

        /// <summary>Rewrites the working-tree unshipped baseline across all TFMs.</summary>
        public async Task WriteUnshippedAsync(params string[] lines)
        {
            foreach (var tfm in TargetFrameworks)
            {
                await WriteUnshippedForTfmAsync(tfm, lines);
            }
        }

        /// <summary>Writes <c>eng/release/candidate.json</c> as <c>eng/release/release.sh</c> does.</summary>
        public Task WriteCandidateAsync(string tag)
        {
            Directory.CreateDirectory(Path.Combine(Root, "eng", "release"));
            return File.WriteAllTextAsync(
                Path.Combine(Root, "eng", "release", "candidate.json"),
                "{\n  \"tag\": \"" + tag + "\"\n}\n");
        }

        /// <summary>Commits every working-tree change.</summary>
        public async Task CommitAllAsync(string message)
        {
            await RunGitAsync(Root, "add", "--all");
            await RunGitAsync(Root, "commit", "--quiet", "--no-verify", "--allow-empty", "-m", message);
        }

        /// <summary>Rewrites the working-tree unshipped baseline for a specific TFM.</summary>
        public Task WriteUnshippedForTfmAsync(string tfm, params string[] lines)
        {
            return File.WriteAllTextAsync(
                Path.Combine(Root, "src", "Bifrost", "PublicAPI", tfm, "PublicAPI.Unshipped.txt"),
                string.Join('\n', lines) + "\n");
        }

        // A temp tree that outlives the test is not a test result.
        //
        // Same: cleanup is best-effort, the assertions already ran.
        public void Dispose()
        {
            try
            {
                Directory.Delete(Root, recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        // Ignore ambient git configuration so the fixture is byte-identical on a
        // developer machine and on a runner: no hooks, no signing, no template dir,
        // and an identity that does not depend on the machine having one.
        private static async Task RunGitAsync(string workingDirectory, params string[] arguments)
        {
            var psi = new ProcessStartInfo("git")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                WorkingDirectory = workingDirectory,
            };
            foreach (var argument in arguments)
            {
                psi.ArgumentList.Add(argument);
            }

            psi.Environment["GIT_CONFIG_GLOBAL"] = "/dev/null";
            psi.Environment["GIT_CONFIG_SYSTEM"] = "/dev/null";
            psi.Environment["GIT_AUTHOR_NAME"] = "Bifrost Tests";
            psi.Environment["GIT_AUTHOR_EMAIL"] = "tests@bifrost.invalid";
            psi.Environment["GIT_COMMITTER_NAME"] = "Bifrost Tests";
            psi.Environment["GIT_COMMITTER_EMAIL"] = "tests@bifrost.invalid";

            using var proc = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(psi)!;
            var stdoutTask = proc.StandardOutput.ReadToEndAsync();
            var stderrTask = proc.StandardError.ReadToEndAsync();
            await proc.WaitForExitAsync();

            var stdout = await stdoutTask;
            var stderr = await stderrTask;

            if (proc.ExitCode != 0)
            {
                throw new InvalidOperationException(
                    $"git {string.Join(' ', arguments)} exited {proc.ExitCode}: {stdout}{stderr}");
            }
        }
    }
}
