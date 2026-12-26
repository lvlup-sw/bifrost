using System.Diagnostics;
using System.Net.Sockets;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.WorkerRunner.Testing;

using TUnit.Core;

namespace Bifrost.WorkerRunner.Docker.Tests;

/// <summary>Skips a test when no local Docker Engine answers, unless <c>BIFROST_DOCKER_TESTS=required</c>.</summary>
internal sealed class SkipIfNoDockerAttribute() : SkipAttribute("Requires a local Docker Engine.")
{
    public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
        Task.FromResult(!DockerFixture.EngineAvailable && Environment.GetEnvironmentVariable("BIFROST_DOCKER_TESTS") != "required");
}

/// <summary>Builds the conformance worker image once and creates backends over one state directory.</summary>
internal static class DockerFixture
{
    private static readonly Lazy<string> ImageId = new(BuildImage);

    /// <summary>Gets whether an Engine answers at the default endpoint of the backend: a Unix socket or a named pipe.</summary>
    internal static bool EngineAvailable
    {
        get
        {
            var endpoint = DockerWorkerIsolationOptions.DefaultEndpoint;
            try
            {
                if (endpoint.Scheme == "npipe")
                {
                    using var pipe = new System.IO.Pipes.NamedPipeClientStream(".", endpoint.Segments[^1], System.IO.Pipes.PipeDirection.InOut);
                    pipe.Connect(2000);
                    return true;
                }

                if (!File.Exists(endpoint.AbsolutePath))
                {
                    return false;
                }

                using var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
                socket.Connect(new UnixDomainSocketEndPoint(endpoint.AbsolutePath));
                return true;
            }
            catch (Exception error) when (error is SocketException or IOException or TimeoutException)
            {
                return false;
            }
        }
    }

    /// <summary>The pinned reference of the conformance worker image, by its local image ID.</summary>
    internal static string Image => "bifrost-conformance-worker@" + ImageId.Value;

    internal static string NewDirectory()
    {
        string path = Path.Combine(Path.GetTempPath(), "bifrost-docker-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(path);
        return path;
    }

    internal static DockerWorkerIsolationOptions Options(string root) => new()
    {
        StateDirectory = Path.Combine(root, "state"),
        ArtifactDirectory = Path.Combine(root, "artifacts"),
        PullMissingImages = false,
        MemoryBytes = 64 * 1024 * 1024,
    };

    /// <summary>Runs one Docker CLI command and returns its trimmed output.</summary>
    /// <remarks>
    /// The command uses the default builder. A builder with the docker-container driver keeps a build result in its cache only.
    /// Then the Engine has no image, and the conformance target cannot find it.
    /// </remarks>
    internal static string Docker(params string[] arguments)
    {
        var start = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        start.Environment["BUILDX_BUILDER"] = "default";
        foreach (string argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start)!;
        string output = process.StandardOutput.ReadToEnd();
        string error = process.StandardError.ReadToEnd();
        process.WaitForExit();
        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker {string.Join(' ', arguments)} failed: {error}");
        }

        return output.Trim();
    }

    private static string BuildImage()
    {
        string context = Path.Combine(AppContext.BaseDirectory, "ConformanceWorker");
        const string tag = "localhost/bifrost-conformance-worker:test";
        Docker("build", "--quiet", "--load", "--tag", tag, context);
        return Docker("image", "inspect", "--format", "{{.Id}}", tag);
    }
}

/// <summary>The Docker backend as a conformance target.</summary>
/// <remarks>The kit bounds every backend call and the clean-up with <see cref="Timeout"/>. The backend bounds each Engine call.</remarks>
internal sealed class DockerConformanceTarget : WorkerIsolationConformanceTarget
{
    private readonly string root = DockerFixture.NewDirectory();

    public override TimeSpan Timeout => TimeSpan.FromSeconds(30);

    public override IWorkerIsolationBackend CreateBackend() => new DockerWorkerIsolationBackend(DockerFixture.Options(this.root));

    public override WorkerIsolationDeployment Deployment(WorkerConformanceBehavior behavior, IsolatedWorkerRequest request) =>
        new(request.Executable.ArtifactDigest, DockerFixture.Image, "65534:65534");
}
