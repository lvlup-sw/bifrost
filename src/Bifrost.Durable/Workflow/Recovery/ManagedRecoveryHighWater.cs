using System.Globalization;
using System.Text;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Stores the highest managed epoch outside the workload database, so a restored database is detected.</summary>
public interface IManagedRecoveryHighWater
{
    /// <summary>Reads the highest epoch recorded for the installation, or null when none was recorded.</summary>
    ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default);

    /// <summary>Records the epoch when it is higher than the recorded value. A lower value leaves the record unchanged.</summary>
    ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default);
}

/// <summary>Keeps the managed epoch high-water mark in one file per installation, replaced atomically.</summary>
/// <remarks>
/// Each host keeps its own file. Use a shared store when several hosts must detect the same restore. Stores in several
/// processes that share the directory serialize each update with an exclusive lock file, so a lower epoch never replaces a higher one.
/// </remarks>
public sealed class FileManagedRecoveryHighWater : IManagedRecoveryHighWater
{
    private readonly string directory;
    private readonly SemaphoreSlim writer = new(1, 1);

    /// <summary>Stores the files in the directory, which is created when missing.</summary>
    public FileManagedRecoveryHighWater(string directory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        this.directory = directory;
    }

    /// <inheritdoc />
    public async ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default)
    {
        var path = this.PathOf(installation);
        if (!File.Exists(path))
        {
            return null;
        }

        var text = await File.ReadAllTextAsync(path, cancellationToken);
        return long.TryParse(text.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var value) && value > 0
            ? value
            : throw new RecoveryGateException("The managed recovery high-water file is unreadable.");
    }

    /// <inheritdoc />
    public async ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(epoch);
        await this.writer.WaitAsync(cancellationToken);
        try
        {
            Directory.CreateDirectory(this.directory);
            await using var exclusive = await LockAsync(this.PathOf(epoch.Installation) + ".lock", cancellationToken);
            if (await this.ReadAsync(epoch.Installation, cancellationToken) is { } recorded && recorded >= epoch.Value)
            {
                return;
            }

            var path = this.PathOf(epoch.Installation);
            var staged = $"{path}.{Guid.NewGuid():N}.staged";
            await using (var stream = new FileStream(staged, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
            {
                await stream.WriteAsync(Encoding.UTF8.GetBytes(epoch.Value.ToString(CultureInfo.InvariantCulture)), cancellationToken);
                await stream.FlushAsync(cancellationToken);
            }

            File.Move(staged, path, overwrite: true);
        }
        finally
        {
            this.writer.Release();
        }
    }

    /// <summary>Opens the lock file without sharing. Waits while another process holds it.</summary>
    private static async Task<FileStream> LockAsync(string path, CancellationToken cancellationToken)
    {
        while (true)
        {
            try
            {
                return new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException) when (File.Exists(path))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), cancellationToken);
            }
        }
    }

    private string PathOf(string installation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(installation);
        var name = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(installation)));
        return Path.Combine(this.directory, "bifrost-managed-epoch-" + name);
    }
}
