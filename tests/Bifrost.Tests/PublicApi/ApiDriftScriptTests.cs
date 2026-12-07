// =============================================================================
// <copyright file="ApiDriftScriptTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

using Bifrost.Tests.FixtureExport;

namespace Bifrost.Tests.PublicApi;

/// <summary>
/// Regression proofs for <c>scripts/ci/api-drift.sh</c> and its CI path triggers
/// after moving <c>Bifrost</c> and <c>Bifrost.Ontology</c> baselines into per-TFM
/// <c>PublicAPI/{net10.0,net11.0}/PublicAPI.*.txt</c> directories.
/// </summary>
public sealed class ApiDriftScriptTests
{
    private static string ApiDriftScriptPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, "scripts", "ci", "api-drift.sh");

    private static string WorkflowPath { get; } = Path.Combine(
        FixturePaths.RepoRoot, ".github", "workflows", "public-api-drift.yml");

    private static string BuildkitePipelinePath { get; } = Path.Combine(
        FixturePaths.RepoRoot, ".buildkite", "pipeline.yml");

    /// <summary>
    /// Verifies CI workflow and pipeline triggers watch the per-TFM PublicAPI directories
    /// rather than deleted pre-TFM root paths.
    /// </summary>
    [Test]
    public async Task CiTriggers_WatchPerTfmPublicApiPaths()
    {
        var workflow = await File.ReadAllTextAsync(WorkflowPath);
        await Assert.That(workflow).Contains("'src/Bifrost/PublicAPI/**'");
        await Assert.That(workflow).Contains("'src/Bifrost.Ontology/PublicAPI/**'");
        await Assert.That(workflow).DoesNotContain("'src/Bifrost.Ontology/PublicAPI.Shipped.txt'");
        await Assert.That(workflow).DoesNotContain("'src/Bifrost.Ontology/PublicAPI.Unshipped.txt'");

        var pipeline = await File.ReadAllTextAsync(BuildkitePipelinePath);
        await Assert.That(pipeline).Contains("\"src/Bifrost/PublicAPI/**/*.txt\"");
        await Assert.That(pipeline).Contains("\"src/Bifrost.Ontology/PublicAPI/**/*.txt\"");
    }

    /// <summary>
    /// Verifies <c>scripts/ci/api-drift.sh --shipped-only</c> reports no drift when per-TFM
    /// shipped baselines match the pre-TFM baseline at the base commit.
    /// </summary>
    [Test]
    public async Task ApiDriftScript_ReportsNoDrift_WhenPerTfmBaselinesMatchLegacyBase()
    {
        using var fixture = await ApiDriftGitFixture.CreateAsync(changedInNet11: false);

        var (exitCode, output) = await RunScriptAsync(fixture.Root, "v1.0.0", "--shipped-only");

        await Assert.That(exitCode).IsEqualTo(0);
        var driftFile = Path.Combine(fixture.Root, "ci-out", "api-drift.txt");
        await Assert.That(File.Exists(driftFile)).IsTrue();
        var drift = await File.ReadAllTextAsync(driftFile);
        await Assert.That(drift).IsEmpty();
        await Assert.That(output).DoesNotContain("error:");
    }

    /// <summary>
    /// Verifies <c>scripts/ci/api-drift.sh</c> detects drift in per-TFM baselines
    /// against both a legacy pre-TFM base tag and a per-TFM base commit.
    /// </summary>
    [Test]
    public async Task ApiDriftScript_DetectsPerTfmDrift_InShippedOnlyAndDefaultModes()
    {
        using var fixture = await ApiDriftGitFixture.CreateAsync(changedInNet11: true);

        var (shippedOnlyExit, _) = await RunScriptAsync(fixture.Root, "v1.0.0", "--shipped-only");
        await Assert.That(shippedOnlyExit).IsEqualTo(0);

        var shippedDrift = await File.ReadAllTextAsync(Path.Combine(fixture.Root, "ci-out", "api-drift.txt"));
        await Assert.That(shippedDrift).Contains("+Bifrost.Ontology.Net11AddedMember");

        var (defaultExit, defaultOutput) = await RunScriptAsync(fixture.Root, "v1.0.0");
        await Assert.That(defaultExit).IsEqualTo(0);
        await Assert.That(defaultOutput).Contains("Public API drift written to ci-out/api-drift.txt");

        var filteredDrift = await File.ReadAllTextAsync(Path.Combine(fixture.Root, "ci-out", "api-drift.txt"));
        await Assert.That(filteredDrift).Contains("+Bifrost.Ontology.Net11AddedMember");
    }

    private static async Task<(int ExitCode, string Output)> RunScriptAsync(
        string workingDirectory,
        string baseSha,
        params string[] arguments)
    {
        var psi = new ProcessStartInfo("bash")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            WorkingDirectory = workingDirectory,
        };
        psi.ArgumentList.Add(ApiDriftScriptPath);
        foreach (var argument in arguments)
        {
            psi.ArgumentList.Add(argument);
        }

        psi.Environment["BASE_SHA"] = baseSha;

        using var proc = Process.Start(psi)!;
        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync();

        var stdout = await stdoutTask;
        var stderr = await stderrTask;
        return (proc.ExitCode, stdout + stderr);
    }

    private sealed class ApiDriftGitFixture : IDisposable
    {
        private static readonly string[] TargetFrameworks = ["net10.0", "net11.0"];

        private ApiDriftGitFixture(string root) => Root = root;

        public string Root { get; }

        public static async Task<ApiDriftGitFixture> CreateAsync(bool changedInNet11)
        {
            var root = Path.Combine(
                Path.GetTempPath(),
                "bifrost-api-drift-" + Guid.NewGuid().ToString("N"));
            var fixture = new ApiDriftGitFixture(root);

            var bifrostLegacyDir = Path.Combine(root, "src", "Bifrost", "PublicAPI");
            var ontologyDir = Path.Combine(root, "src", "Bifrost.Ontology");
            Directory.CreateDirectory(bifrostLegacyDir);
            Directory.CreateDirectory(ontologyDir);

            const string bifrostShipped = "#nullable enable\nBifrost.Builders.IWorkflowBuilder<TState>\n";
            const string ontologyShipped = "#nullable enable\nBifrost.Ontology.OntologyGraph\n";
            const string emptyUnshipped = "#nullable enable\n";

            await File.WriteAllTextAsync(Path.Combine(bifrostLegacyDir, "PublicAPI.Shipped.txt"), bifrostShipped);
            await File.WriteAllTextAsync(Path.Combine(bifrostLegacyDir, "PublicAPI.Unshipped.txt"), emptyUnshipped);
            await File.WriteAllTextAsync(Path.Combine(ontologyDir, "PublicAPI.Shipped.txt"), ontologyShipped);
            await File.WriteAllTextAsync(Path.Combine(ontologyDir, "PublicAPI.Unshipped.txt"), emptyUnshipped);

            await RunGitAsync(root, "init", "--quiet", "--initial-branch=main");
            await RunGitAsync(root, "add", "--all");
            await RunGitAsync(root, "commit", "--quiet", "--no-verify", "-m", "legacy layout");
            await RunGitAsync(root, "tag", "v1.0.0");

            File.Delete(Path.Combine(bifrostLegacyDir, "PublicAPI.Shipped.txt"));
            File.Delete(Path.Combine(bifrostLegacyDir, "PublicAPI.Unshipped.txt"));
            File.Delete(Path.Combine(ontologyDir, "PublicAPI.Shipped.txt"));
            File.Delete(Path.Combine(ontologyDir, "PublicAPI.Unshipped.txt"));

            foreach (var tfm in TargetFrameworks)
            {
                var bifrostTfmDir = Path.Combine(bifrostLegacyDir, tfm);
                var ontologyTfmDir = Path.Combine(ontologyDir, "PublicAPI", tfm);
                Directory.CreateDirectory(bifrostTfmDir);
                Directory.CreateDirectory(ontologyTfmDir);

                await File.WriteAllTextAsync(Path.Combine(bifrostTfmDir, "PublicAPI.Shipped.txt"), bifrostShipped);
                await File.WriteAllTextAsync(Path.Combine(bifrostTfmDir, "PublicAPI.Unshipped.txt"), emptyUnshipped);

                var ontologyContent = changedInNet11 && tfm == "net11.0"
                    ? ontologyShipped + "Bifrost.Ontology.Net11AddedMember\n"
                    : ontologyShipped;
                await File.WriteAllTextAsync(Path.Combine(ontologyTfmDir, "PublicAPI.Shipped.txt"), ontologyContent);
                await File.WriteAllTextAsync(Path.Combine(ontologyTfmDir, "PublicAPI.Unshipped.txt"), emptyUnshipped);
            }

            await RunGitAsync(root, "add", "--all");
            await RunGitAsync(root, "commit", "--quiet", "--no-verify", "-m", "per-tfm layout");

            return fixture;
        }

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

            using var proc = Process.Start(psi)!;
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
