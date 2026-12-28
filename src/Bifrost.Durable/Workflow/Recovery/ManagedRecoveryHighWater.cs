using System.Globalization;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Transport;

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
    private static readonly KeyedAsyncMutex<string> Writers =
        ProcessLifetime.Own(new KeyedAsyncMutex<string>(StringComparer.Ordinal)).Value;

    private static readonly TimeSpan LockRetryDelay = TimeSpan.FromMilliseconds(20);

    private readonly string directory;

    /// <summary>Stores the files in the directory, which is created when missing.</summary>
    public FileManagedRecoveryHighWater(string directory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        this.directory = directory;
    }

    internal TimeProvider RetryClock { get; init; } = TimeProvider.System;

    /// <inheritdoc />
    public async ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default) =>
        await ReadFileAsync(this.PathOf(installation), cancellationToken);

    private static async ValueTask<long?> ReadFileAsync(string path, CancellationToken cancellationToken)
    {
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
        var path = this.PathOf(epoch.Installation);
        using var lease = await Writers.AcquireAsync(path, cancellationToken);
        Directory.CreateDirectory(this.directory);
        await using var exclusive = await this.LockAsync(path + ".lock", cancellationToken);
        if (await ReadFileAsync(path, cancellationToken) is { } recorded && recorded >= epoch.Value)
        {
            return;
        }

        var staged = $"{path}.{Guid.NewGuid():N}.staged";
        await using (var stream = new FileStream(staged, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
        {
            await stream.WriteAsync(Encoding.UTF8.GetBytes(epoch.Value.ToString(CultureInfo.InvariantCulture)), cancellationToken);
            await stream.FlushAsync(cancellationToken);
        }

        File.Move(staged, path, overwrite: true);
    }

    /// <summary>Opens the lock file without sharing. Waits while another process holds it.</summary>
    private async Task<FileStream> LockAsync(string path, CancellationToken cancellationToken)
    {
        var retry = BackoffRetry.Start(this.RetryClock, LockRetryDelay);
        while (true)
        {
            try
            {
                return new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException error) when (File.Exists(path) && retry.ShouldRetry(error))
            {
                await retry.DelayNextAsync(cancellationToken);
            }
        }
    }

    private string PathOf(string installation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(installation);
        var name = Utf8Sha256.HexLower(installation);
        return Path.Combine(this.directory, "bifrost-managed-epoch-" + name);
    }
}
