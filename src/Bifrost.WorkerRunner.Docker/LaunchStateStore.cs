using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>The stop state of a launch cannot be read, so the backend cannot tell whether the launch was stopped.</summary>
internal sealed class LaunchStateException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Stores the stop marker and the stop tombstone of each launch as flushed files.</summary>
/// <remarks>
/// The stop marker fences new starts before the container is killed. The tombstone records the confirmed stop and its
/// spend. Both survive a runner restart. A read that cannot tell a missing file from an access or I/O failure throws
/// <see cref="LaunchStateException"/>, so the backend reports Unknown and starts nothing.
/// </remarks>
internal sealed class LaunchStateStore
{
    private readonly string directory;

    internal LaunchStateStore(string directory)
    {
        this.directory = Path.GetFullPath(directory);
        Directory.CreateDirectory(this.directory);
    }

    internal bool IsStopping(Guid launchId) => this.Exists(this.MarkerPath(launchId));

    internal void MarkStopping(Guid launchId) => WriteDurably(this.MarkerPath(launchId), "{}"u8.ToArray());

    internal async Task<IsolatedWorkerObservation?> ReadTombstoneAsync(Guid launchId, CancellationToken cancellationToken)
    {
        string path = this.TombstonePath(launchId);
        if (!this.Exists(path))
        {
            return null;
        }

        try
        {
            await using var stream = File.OpenRead(path);
            return await JsonSerializer.DeserializeAsync(stream, WorkerIsolationProtocol.Observation, cancellationToken)
                ?? throw new LaunchStateException($"The stop tombstone {path} is empty.");
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException or JsonException)
        {
            throw new LaunchStateException($"The stop tombstone {path} cannot be read.", error);
        }
    }

    internal void WriteTombstone(Guid launchId, IsolatedWorkerObservation tombstone) =>
        WriteDurably(this.TombstonePath(launchId), JsonSerializer.SerializeToUtf8Bytes(tombstone, WorkerIsolationProtocol.Observation));

    private bool Exists(string path)
    {
        try
        {
            if (!Directory.Exists(this.directory))
            {
                throw new LaunchStateException($"The state directory {this.directory} is missing.");
            }

            _ = File.GetAttributes(path);
            return true;
        }
        catch (FileNotFoundException)
        {
            return false;
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            throw new LaunchStateException($"The stop state {path} cannot be read.", error);
        }
    }

    private string MarkerPath(Guid launchId) => Path.Combine(this.directory, $"{launchId:N}.stopping");

    private string TombstonePath(Guid launchId) => Path.Combine(this.directory, $"{launchId:N}.tombstone.json");

    private static void WriteDurably(string path, byte[] bytes)
    {
        string temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096,
            FileOptions.WriteThrough))
        {
            stream.Write(bytes);
            stream.Flush(flushToDisk: true);
        }

        File.Move(temporary, path, overwrite: true);
    }
}
