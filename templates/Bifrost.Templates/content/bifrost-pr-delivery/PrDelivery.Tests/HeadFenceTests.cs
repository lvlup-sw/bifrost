using System.Diagnostics;
using PrDelivery.Catalog;
using PrDelivery.Coordinator;

namespace PrDelivery.Tests;

/// <summary>The publisher writes a patch only on the head it was built on, in a real Git repository.</summary>
public sealed class HeadFenceTests
{
    [Test]
    public async Task Apply_HeadUnchanged_WritesOneCommitOnTheRevisionHead()
    {
        using var repository = GitRepository.Create();
        var patch = repository.Patch(new FileEdit("README.md", DeliveryIdentity.Sha256("hello  \n"), "hello\n"));

        var outcome = await repository.Host.ApplyAsync(Guid.NewGuid(), patch, CancellationToken.None);

        await Assert.That(outcome).IsEqualTo(PublishOutcome.Applied);
        await Assert.That(repository.Git("rev-parse", "pr/7^")).IsEqualTo(repository.Head);
        await Assert.That(repository.Git("show", "pr/7:README.md")).IsEqualTo("hello");
        await Assert.That(repository.Git("show", "pr/7:other.txt")).IsEqualTo("keep  ");
    }

    [Test]
    public async Task Apply_HeadMoved_WritesNothingAndReportsStale()
    {
        using var repository = GitRepository.Create();
        var patch = repository.Patch(new FileEdit("README.md", DeliveryIdentity.Sha256("hello  \n"), "hello\n"));
        var pushed = repository.Push("other.txt", "pushed\n");

        var outcome = await repository.Host.ApplyAsync(Guid.NewGuid(), patch, CancellationToken.None);

        await Assert.That(outcome).IsEqualTo(PublishOutcome.Stale);
        await Assert.That(repository.Git("rev-parse", "pr/7")).IsEqualTo(pushed);
    }

    [Test]
    public async Task Apply_OriginalContentDiffers_WritesNothingAndReportsConflict()
    {
        using var repository = GitRepository.Create();
        var patch = repository.Patch(new FileEdit("README.md", DeliveryIdentity.Sha256("something else"), "hello\n"));

        var outcome = await repository.Host.ApplyAsync(Guid.NewGuid(), patch, CancellationToken.None);

        await Assert.That(outcome).IsEqualTo(PublishOutcome.Conflict);
        await Assert.That(repository.Git("rev-parse", "pr/7")).IsEqualTo(repository.Head);
    }

    [Test]
    public async Task Apply_SameEmissionTwice_WritesOneCommitAndReportsAlreadyApplied()
    {
        using var repository = GitRepository.Create();
        var patch = repository.Patch(new FileEdit("README.md", DeliveryIdentity.Sha256("hello  \n"), "hello\n"));
        var emission = Guid.NewGuid();

        var first = await repository.Host.ApplyAsync(emission, patch, CancellationToken.None);
        var tip = repository.Git("rev-parse", "pr/7");
        var second = await repository.Host.ApplyAsync(emission, patch, CancellationToken.None);

        await Assert.That(first).IsEqualTo(PublishOutcome.Applied);
        await Assert.That(second).IsEqualTo(PublishOutcome.AlreadyApplied);
        await Assert.That(repository.Git("rev-parse", "pr/7")).IsEqualTo(tip);
    }

    [Test]
    public async Task Apply_EmptyPatch_WritesNothingAndReportsNoChange()
    {
        using var repository = GitRepository.Create();

        var outcome = await repository.Host.ApplyAsync(Guid.NewGuid(), repository.Patch(), CancellationToken.None);

        await Assert.That(outcome).IsEqualTo(PublishOutcome.NoChange);
        await Assert.That(repository.Git("rev-parse", "pr/7")).IsEqualTo(repository.Head);
    }

    [Test]
    public async Task Apply_HeadPushedBetweenCheckAndWrite_KeepsThePushedHeadAndReportsStale()
    {
        using var repository = GitRepository.Create();
        string? pushed = null;
        var host = new LocalGitPullRequestHost(repository.Root)
        {
            BeforeRefUpdate = _ =>
            {
                pushed = repository.Push("other.txt", "raced\n");
                return Task.CompletedTask;
            },
        };
        var patch = repository.Patch(new FileEdit("README.md", DeliveryIdentity.Sha256("hello  \n"), "hello\n"));

        var outcome = await host.ApplyAsync(Guid.NewGuid(), patch, CancellationToken.None);

        await Assert.That(outcome).IsEqualTo(PublishOutcome.Stale);
        await Assert.That(repository.Git("rev-parse", "pr/7")).IsEqualTo(pushed);
    }

    /// <summary>A Git repository <c>acme/widgets</c> under a temporary root, with pull request 7 at one commit.</summary>
    internal sealed class GitRepository : IDisposable
    {
        private GitRepository(string root)
        {
            this.Root = root;
            this.Path = System.IO.Path.Combine(root, "acme", "widgets");
            Directory.CreateDirectory(this.Path);
            this.Git("init", "--quiet", "--initial-branch=main");
            File.WriteAllText(System.IO.Path.Combine(this.Path, "README.md"), "hello  \n");
            File.WriteAllText(System.IO.Path.Combine(this.Path, "other.txt"), "keep  \n");
            this.Git("add", ".");
            this.Git("commit", "--quiet", "-m", "base");
            this.Base = this.Git("rev-parse", "HEAD");
            this.Git("checkout", "--quiet", "-b", "pr/7");
            File.WriteAllText(System.IO.Path.Combine(this.Path, "notes.txt"), "pull request\n");
            this.Git("add", ".");
            this.Git("commit", "--quiet", "-m", "head");
            this.Head = this.Git("rev-parse", "HEAD");
            this.Git("checkout", "--quiet", "main");
            this.Host = new LocalGitPullRequestHost(root);
        }

        public string Root { get; }

        public string Path { get; }

        public string Base { get; }

        public string Head { get; }

        public LocalGitPullRequestHost Host { get; }

        public PullRequestRevision Revision => new("acme/widgets", 7, this.Head, this.Base, 1);

        public static GitRepository Create() => new(System.IO.Path.Combine(System.IO.Path.GetTempPath(), "pr-delivery-git", Guid.NewGuid().ToString("N")));

        public Patch Patch(params FileEdit[] edits) => new(this.Revision, [.. edits]);

        /// <summary>Commits a change on pr/7 as another pusher would, and returns the new head.</summary>
        public string Push(string file, string content)
        {
            var tip = this.Git("rev-parse", "pr/7");
            var blob = this.GitWithInput(content, "hash-object", "-w", "--stdin");
            var index = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "pr-delivery-push-" + Guid.NewGuid().ToString("N"));
            var environment = new Dictionary<string, string> { ["GIT_INDEX_FILE"] = index };
            this.Run(environment, null, "read-tree", tip);
            this.Run(environment, null, "update-index", "--cacheinfo", $"100644,{blob},{file}");
            var tree = this.Run(environment, null, "write-tree");
            var commit = this.GitWithInput("push\n", "commit-tree", tree, "-p", tip);
            this.Git("update-ref", "refs/heads/pr/7", commit, tip);
            File.Delete(index);
            return commit;
        }

        public string Git(params string[] arguments) => this.Run(null, null, arguments);

        public void Dispose()
        {
            try
            {
                Directory.Delete(this.Root, recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        private string GitWithInput(string input, params string[] arguments) => this.Run(null, input, arguments);

        private string Run(Dictionary<string, string>? environment, string? input, params string[] arguments)
        {
            var start = new ProcessStartInfo("git")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            start.ArgumentList.Add("-C");
            start.ArgumentList.Add(this.Path);
            foreach (var argument in arguments)
            {
                start.ArgumentList.Add(argument);
            }

            start.Environment["GIT_AUTHOR_NAME"] = "test";
            start.Environment["GIT_AUTHOR_EMAIL"] = "test@localhost";
            start.Environment["GIT_COMMITTER_NAME"] = "test";
            start.Environment["GIT_COMMITTER_EMAIL"] = "test@localhost";
            foreach (var (name, value) in environment ?? [])
            {
                start.Environment[name] = value;
            }

            using var process = Process.Start(start)!;
            if (input is not null)
            {
                process.StandardInput.Write(input);
            }

            process.StandardInput.Close();
            var output = process.StandardOutput.ReadToEnd();
            var error = process.StandardError.ReadToEnd();
            process.WaitForExit();
            return process.ExitCode == 0
                ? output.TrimEnd('\n')
                : throw new InvalidOperationException($"git {string.Join(' ', arguments)} failed: {error}");
        }
    }
}
