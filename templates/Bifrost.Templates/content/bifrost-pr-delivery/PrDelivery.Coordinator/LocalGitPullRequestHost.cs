using System.Diagnostics;
using System.Globalization;
using System.Text;
using PrDelivery.Catalog;

namespace PrDelivery.Coordinator;

/// <summary>
/// A pull request host over local Git repositories. Repository <c>owner/name</c> is the directory
/// <c>{root}/owner/name</c>, and pull request N is its branch <c>pr/N</c>. The host builds the commit with Git plumbing,
/// so it needs no work tree, and it moves the branch with <c>git update-ref</c> and the revision head as the old value.
/// </summary>
public sealed class LocalGitPullRequestHost : IPullRequestHost
{
    /// <summary>The commit trailer that carries the terminal message identity.</summary>
    public const string EmissionTrailer = "Bifrost-Emission";

    private readonly string root;

    /// <summary>Creates a host for the repositories under a root directory.</summary>
    public LocalGitPullRequestHost(string root)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(root);
        this.root = Path.GetFullPath(root);
    }

    /// <summary>Runs after the checks and before the branch moves. Tests use it to push a new head in that window.</summary>
    public Func<CancellationToken, Task>? BeforeRefUpdate { get; init; }

    /// <summary>The branch ref of a pull request.</summary>
    public static string Branch(int number) => "refs/heads/pr/" + number.ToString(CultureInfo.InvariantCulture);

    /// <summary>The Git directory of a repository.</summary>
    public string RepositoryPath(string repository)
    {
        if (!DeliveryLimits.IsRepository(repository))
        {
            throw new ArgumentException("Use an owner/name repository.", nameof(repository));
        }

        return Path.Combine(this.root, repository.Replace('/', Path.DirectorySeparatorChar));
    }

    /// <inheritdoc/>
    public async Task<PublishOutcome> ApplyAsync(Guid emissionId, Patch patch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(patch);
        var revision = patch.Revision;
        var git = new Git(this.RepositoryPath(revision.Repository));
        var branch = Branch(revision.Number);
        var trailer = $"{EmissionTrailer}: {emissionId:D}";
        if (await this.AppliedAsync(git, branch, revision.Head, trailer, cancellationToken))
        {
            return PublishOutcome.AlreadyApplied;
        }

        if (patch.Edits.IsDefaultOrEmpty)
        {
            return PublishOutcome.NoChange;
        }

        if (await HeadAsync(git, branch, cancellationToken) != revision.Head)
        {
            return PublishOutcome.Stale;
        }

        var index = Path.Combine(Path.GetTempPath(), "pr-delivery-index-" + Guid.NewGuid().ToString("N"));
        try
        {
            var environment = new Dictionary<string, string> { ["GIT_INDEX_FILE"] = index };
            await git.RunAsync(["read-tree", revision.Head], environment: environment, cancellationToken: cancellationToken);
            foreach (var edit in patch.Edits)
            {
                var entry = await git.RunAsync(["ls-tree", revision.Head, "--", edit.Path], cancellationToken: cancellationToken);
                var fields = entry.Output.Split([' ', '\t'], 4);
                if (fields.Length < 4 || fields[1] != "blob" ||
                    DeliveryIdentity.Sha256((await git.RunAsync(["cat-file", "blob", fields[2]], cancellationToken: cancellationToken)).Output) != edit.OriginalSha256)
                {
                    return PublishOutcome.Conflict;
                }

                var blob = (await git.RunAsync(["hash-object", "-w", "--stdin"], edit.Content, cancellationToken: cancellationToken)).Output.Trim();
                await git.RunAsync(["update-index", "--cacheinfo", $"{fields[0]},{blob},{edit.Path}"], environment: environment, cancellationToken: cancellationToken);
            }

            var tree = (await git.RunAsync(["write-tree"], environment: environment, cancellationToken: cancellationToken)).Output.Trim();
            var message = $"Apply the delivered patch to pull request {revision.Number.ToString(CultureInfo.InvariantCulture)}\n\n{trailer}\n";
            var commit = (await git.RunAsync(["commit-tree", tree, "-p", revision.Head], message, cancellationToken: cancellationToken)).Output.Trim();
            if (this.BeforeRefUpdate is { } hook)
            {
                await hook(cancellationToken);
            }

            var moved = await git.RunAsync(["update-ref", branch, commit, revision.Head], check: false, cancellationToken: cancellationToken);
            if (moved.ExitCode == 0)
            {
                return PublishOutcome.Applied;
            }

            if (await this.AppliedAsync(git, branch, revision.Head, trailer, cancellationToken))
            {
                return PublishOutcome.AlreadyApplied;
            }

            return await HeadAsync(git, branch, cancellationToken) != revision.Head
                ? PublishOutcome.Stale
                : throw new InvalidOperationException($"git update-ref {branch} failed while the branch was still at its head; retry the publish.");
        }
        finally
        {
            File.Delete(index);
        }
    }

    /// <summary>
    /// Returns the commit the branch names, or <see langword="null"/> when the branch does not exist. Any other git failure, for
    /// example a held ref lock or a missing repository, throws, so the durable queue retries the publish.
    /// </summary>
    private static async Task<string?> HeadAsync(Git git, string branch, CancellationToken cancellationToken)
    {
        var current = await git.RunAsync(["rev-parse", "--verify", "--quiet", branch], check: false, cancellationToken: cancellationToken);
        return current.ExitCode switch
        {
            0 => current.Output.Trim(),
            1 => null,
            _ => throw new InvalidOperationException($"git rev-parse {branch} failed with exit code {current.ExitCode}."),
        };
    }

    private async Task<bool> AppliedAsync(Git git, string branch, string head, string trailer, CancellationToken cancellationToken)
    {
        var log = await git.RunAsync(["log", "--format=%B%x00", $"{head}..{branch}"], check: false, cancellationToken: cancellationToken);
        return log.ExitCode == 0 && log.Output.Split('\0').Any(body => body.Split('\n').Any(line => line.Trim() == trailer));
    }

    private sealed class Git(string directory)
    {
        public async Task<(int ExitCode, string Output)> RunAsync(IReadOnlyList<string> arguments, string? input = null,
            IReadOnlyDictionary<string, string>? environment = null, bool check = true, CancellationToken cancellationToken = default)
        {
            var start = new ProcessStartInfo("git")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                StandardInputEncoding = new UTF8Encoding(false),
                StandardOutputEncoding = Encoding.UTF8,
                UseShellExecute = false,
            };
            start.ArgumentList.Add("-C");
            start.ArgumentList.Add(directory);
            foreach (var argument in arguments)
            {
                start.ArgumentList.Add(argument);
            }

            start.Environment["GIT_AUTHOR_NAME"] = "PR delivery";
            start.Environment["GIT_AUTHOR_EMAIL"] = "pr-delivery@localhost";
            start.Environment["GIT_COMMITTER_NAME"] = "PR delivery";
            start.Environment["GIT_COMMITTER_EMAIL"] = "pr-delivery@localhost";
            foreach (var (name, value) in environment ?? new Dictionary<string, string>())
            {
                start.Environment[name] = value;
            }

            using var process = Process.Start(start) ?? throw new InvalidOperationException("Cannot start git.");
            await using var stop = cancellationToken.Register(() => Stop(process));
            var output = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var error = process.StandardError.ReadToEndAsync(cancellationToken);
            if (input is not null)
            {
                await process.StandardInput.WriteAsync(input.AsMemory(), cancellationToken);
            }

            process.StandardInput.Close();
            await process.WaitForExitAsync(cancellationToken);
            if (check && process.ExitCode != 0)
            {
                throw new InvalidOperationException($"git {string.Join(' ', arguments)} failed: {(await error).Trim()}");
            }

            return (process.ExitCode, await output);
        }

        /// <summary>Stops a git process that a cancelled call started. A process that already exited needs no stop.</summary>
        private static void Stop(Process process)
        {
            try
            {
                process.Kill(entireProcessTree: true);
            }
            catch (InvalidOperationException)
            {
            }
        }
    }
}
