namespace Bifrost.WorkerRunner.Docker;

/// <summary>Configures the local Docker isolation backend.</summary>
public sealed class DockerWorkerIsolationOptions
{
    /// <summary>The default Engine endpoint for the current operating system.</summary>
    public static Uri DefaultEndpoint { get; } = OperatingSystem.IsWindows()
        ? new Uri("npipe://./pipe/docker_engine")
        : new Uri("unix:///var/run/docker.sock");

    /// <summary>Gets or sets the Docker Engine endpoint: <c>unix://</c>, <c>npipe://</c>, <c>tcp://</c> or <c>http://</c>.</summary>
    public Uri Endpoint { get; set; } = DefaultEndpoint;

    /// <summary>Gets or sets the directory that holds the durable stop tombstones.</summary>
    /// <remarks>Use one runner process for each state directory. The directory must survive a runner restart.</remarks>
    public string StateDirectory { get; set; } = string.Empty;

    /// <summary>Gets or sets the directory that holds content-addressed result artifacts.</summary>
    /// <remarks>The dispatcher reads the same directory through <see cref="FileWorkerArtifactVerifier"/>.</remarks>
    public string ArtifactDirectory { get; set; } = string.Empty;

    /// <summary>Gets or sets the prefix of each container name. The launch ID completes the name.</summary>
    public string ContainerPrefix { get; set; } = "bifrost-launch-";

    /// <summary>Gets or sets the container network mode. The default, <c>none</c>, gives the worker no network.</summary>
    public string NetworkMode { get; set; } = "none";

    /// <summary>Gets or sets the memory limit of each worker container in bytes, or zero for no limit.</summary>
    public long MemoryBytes { get; set; }

    /// <summary>Gets or sets the CPU limit of each worker container in billionths of a CPU, or zero for no limit.</summary>
    public long NanoCpus { get; set; }

    /// <summary>Gets or sets the largest result file the backend reads, in bytes.</summary>
    public long MaxResultBytes { get; set; } = 4 * 1024 * 1024;

    /// <summary>Gets or sets the delay before the supervisor starts again after the backend cannot get the image.</summary>
    public TimeSpan ImageRetryDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets whether the backend pulls an image that the Engine does not have.</summary>
    public bool PullMissingImages { get; set; } = true;

    internal bool IsValid() =>
        this.Endpoint is not null
        && DockerEngineClient.IsSupported(this.Endpoint)
        && !string.IsNullOrWhiteSpace(this.StateDirectory)
        && !string.IsNullOrWhiteSpace(this.ArtifactDirectory)
        && !string.IsNullOrWhiteSpace(this.ContainerPrefix)
        && !string.IsNullOrWhiteSpace(this.NetworkMode)
        && this.MemoryBytes >= 0
        && this.NanoCpus >= 0
        && this.MaxResultBytes > 0
        && this.ImageRetryDelay >= TimeSpan.Zero;

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(this.Endpoint);
        if (!DockerEngineClient.IsSupported(this.Endpoint))
        {
            throw new ArgumentException($"The Docker endpoint '{this.Endpoint}' is not supported.", nameof(this.Endpoint));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(this.StateDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(this.ArtifactDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(this.ContainerPrefix);
        ArgumentException.ThrowIfNullOrWhiteSpace(this.NetworkMode);
        ArgumentOutOfRangeException.ThrowIfNegative(this.MemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(this.NanoCpus);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.MaxResultBytes);
        ArgumentOutOfRangeException.ThrowIfLessThan(this.ImageRetryDelay, TimeSpan.Zero);
    }
}
