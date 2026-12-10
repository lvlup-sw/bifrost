using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>Stores the stop marker and the stop tombstone of each launch as flushed files.</summary>
/// <remarks>
/// The stop marker fences new starts before the container is killed. The tombstone records the confirmed stop and its
/// spend. Both survive a runner restart.
/// </remarks>
internal sealed class LaunchStateStore
{
    private readonly string directory;

    internal LaunchStateStore(string directory)
    {
        this.directory = Path.GetFullPath(directory);
        Directory.CreateDirectory(this.directory);
    }

    internal bool IsStopping(Guid launchId) => File.Exists(this.MarkerPath(launchId));

    internal void MarkStopping(Guid launchId) => WriteDurably(this.MarkerPath(launchId), "{}"u8.ToArray());

    internal async Task<IsolatedWorkerObservation?> ReadTombstoneAsync(Guid launchId, CancellationToken cancellationToken)
    {
        string path = this.TombstonePath(launchId);
        if (!File.Exists(path))
        {
            return null;
        }

        await using var stream = File.OpenRead(path);
        return await JsonSerializer.DeserializeAsync(stream, WorkerIsolationProtocol.Observation, cancellationToken);
    }

    internal void WriteTombstone(Guid launchId, IsolatedWorkerObservation tombstone) =>
        WriteDurably(this.TombstonePath(launchId), JsonSerializer.SerializeToUtf8Bytes(tombstone, WorkerIsolationProtocol.Observation));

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
