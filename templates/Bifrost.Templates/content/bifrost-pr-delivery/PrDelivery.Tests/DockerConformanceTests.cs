using System.Diagnostics;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.WorkerRunner.Docker;
using Bifrost.WorkerRunner.Testing;

namespace PrDelivery.Tests;

/// <summary>
/// Runs the Bifrost isolation conformance kit against the Docker backend that the runner uses. A backend that you write
/// for another sandbox runs the same cases: derive a target from <see cref="WorkerIsolationConformanceTarget"/>.
/// </summary>
public sealed class DockerConformanceTests
{
    public static IEnumerable<string> CaseNames() => WorkerIsolationConformance.Cases.Select(entry => entry.Name);

    [Test]
    [SkipWithoutDocker]
    [MethodDataSource(nameof(CaseNames))]
    public async Task Case_DockerBackend_Passes(string name) =>
        await WorkerIsolationConformance.Find(name).RunAsync(new DockerTarget());

    /// <summary>Skips when no local Docker Engine answers, unless <c>DELIVERY_DOCKER_TESTS=required</c>.</summary>
    internal sealed class SkipWithoutDockerAttribute() : SkipAttribute("Requires a local Docker Engine.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(!EngineAvailable() && Environment.GetEnvironmentVariable("DELIVERY_DOCKER_TESTS") != "required");

        /// <summary>Checks both the backend's default Engine socket and the Docker CLI.</summary>
        private static bool EngineAvailable()
        {
            var endpoint = DockerWorkerIsolationOptions.DefaultEndpoint;
            try
            {
                if (endpoint.Scheme == "npipe")
                {
                    using var pipe = new System.IO.Pipes.NamedPipeClientStream(".", endpoint.Segments[^1], System.IO.Pipes.PipeDirection.InOut);
                    pipe.Connect(2000);
                }
                else
                {
                    if (!File.Exists(endpoint.AbsolutePath))
                    {
                        return false;
                    }

                    using var socket = new System.Net.Sockets.Socket(
                        System.Net.Sockets.AddressFamily.Unix,
                        System.Net.Sockets.SocketType.Stream,
                        System.Net.Sockets.ProtocolType.Unspecified);
                    socket.Connect(new System.Net.Sockets.UnixDomainSocketEndPoint(endpoint.AbsolutePath));
                }

                using var probe = Process.Start(new ProcessStartInfo("docker", ["version", "--format", "{{.Server.Version}}"])
                {
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                }) ?? throw new InvalidOperationException("docker did not start.");
                if (!probe.WaitForExit(TimeSpan.FromSeconds(15)))
                {
                    probe.Kill(entireProcessTree: true);
                    return false;
                }

                return probe.ExitCode == 0;
            }
            catch (Exception error) when (error is System.ComponentModel.Win32Exception or InvalidOperationException or System.Net.Sockets.SocketException or IOException or TimeoutException)
            {
                return false;
            }
        }
    }

    /// <summary>The Docker backend with the runner's options, and a small worker image that acts out each behavior.</summary>
    private sealed class DockerTarget : WorkerIsolationConformanceTarget
    {
        private static readonly Lazy<string> Image = new(BuildImage);

        private readonly string root = Directory.CreateDirectory(
            Path.Combine(Path.GetTempPath(), "pr-delivery-conformance", Guid.NewGuid().ToString("N"))).FullName;

        public override TimeSpan Timeout => TimeSpan.FromSeconds(60);

        public override IWorkerIsolationBackend CreateBackend() => new DockerWorkerIsolationBackend(new DockerWorkerIsolationOptions
        {
            StateDirectory = Path.Combine(this.root, "runner-state"),
            ArtifactDirectory = Path.Combine(this.root, "artifacts"),
            PullMissingImages = false,
        });

        public override WorkerIsolationDeployment Deployment(WorkerConformanceBehavior behavior, IsolatedWorkerRequest request) =>
            new(request.Executable.ArtifactDigest, Image.Value, "65534:65534");

        private static string BuildImage()
        {
            var context = Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), "pr-delivery-conformance-image")).FullName;
            File.WriteAllText(Path.Combine(context, "Dockerfile"), """
                FROM busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec
                COPY worker.sh /worker.sh
                ENTRYPOINT ["/bin/sh", "/worker.sh"]
                """);
            File.WriteAllText(Path.Combine(context, "worker.sh"), """
                #!/bin/sh
                set -eu
                request="$(cat "${BIFROST_REQUEST}")"
                case "$request" in
                  *'"conformance":"fail"'*) exit 3 ;;
                  *'"conformance":"wait"'*) exec sleep 3600 ;;
                  *'"conformance":"defer"'*)
                    printf '{"kind":"deferred","retryAt":"2099-01-01T00:00:00Z","reason":"conformance-defer"}' > "${BIFROST_OUTCOME}"
                    exit 75 ;;
                  *'"conformance":"finalfailure"'*)
                    printf '{"kind":"finalFailure","reason":"conformance-final"}' > "${BIFROST_OUTCOME}"
                    exit 2 ;;
                esac
                nonce="$(printf '%s' "$request" | sed -n 's/.*"nonce":"\([0-9a-f]*\)".*/\1/p')"
                printf '{"echo":"%s"}' "$nonce" > "${BIFROST_RESULT}"
                """.ReplaceLineEndings("\n"));
            const string tag = "localhost/pr-delivery-conformance-worker:test";
            Docker("build", "--quiet", "--load", "--tag", tag, context);
            return "pr-delivery-conformance-worker@" + Docker("image", "inspect", "--format", "{{.Id}}", tag);
        }

        private static string Docker(params string[] arguments)
        {
            var start = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
            foreach (var argument in arguments)
            {
                start.ArgumentList.Add(argument);
            }

            using var process = Process.Start(start)!;
            var output = process.StandardOutput.ReadToEnd();
            var error = process.StandardError.ReadToEnd();
            process.WaitForExit();
            return process.ExitCode == 0 ? output.Trim() : throw new InvalidOperationException($"docker failed: {error}");
        }
    }
}
