// =============================================================================
// <copyright file="InMemoryArtifactStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Compression;
using Bifrost.Configuration;

using BitFaster.Caching.Lru;

using CommunityToolkit.HighPerformance.Buffers;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Infrastructure.ArtifactStores;

/// <summary>
/// In-memory implementation of <see cref="IArtifactStore"/> for testing and development.
/// </summary>
/// <remarks>
/// <para>
/// This implementation stores artifacts in memory using BitFaster's <see cref="ConcurrentLru{K, V}"/>
/// with a configurable bounded capacity. When the capacity is exceeded, the least recently used
/// artifacts are evicted.
/// </para>
/// <para>
/// For production use with durability requirements, use <see cref="FileSystemArtifactStore"/>
/// or a cloud-based implementation.
/// </para>
/// <list type="bullet">
///   <item><description>Thread-safe via <see cref="ConcurrentLru{K, V}"/></description></item>
///   <item><description>Bounded capacity with LRU eviction</description></item>
///   <item><description>Uses JSON serialization for artifact storage</description></item>
///   <item><description>URI scheme: memory://artifacts/{category}/{id}</description></item>
/// </list>
/// </remarks>
public sealed class InMemoryArtifactStore : IArtifactStore
{
    private readonly ConcurrentLru<(string Category, long Id), byte[]> _artifacts;
    private readonly ILogger<InMemoryArtifactStore> _logger;
    private readonly BlobCompressionOptions _compression;
    private long _counter;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryArtifactStore"/> class.
    /// Uses default settings (10,000 item capacity, no logging).
    /// </summary>
    public InMemoryArtifactStore()
        : this(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions()))
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryArtifactStore"/> class.
    /// Uses configurable capacity and logging.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <param name="options">Configuration options for cache behavior.</param>
    public InMemoryArtifactStore(
        ILogger<InMemoryArtifactStore> logger,
        IOptions<InMemoryArtifactStoreOptions> options)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        ArgumentNullException.ThrowIfNull(options, nameof(options));

        _logger = logger;
        var storeOptions = options.Value;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(storeOptions.MaxCapacity, nameof(storeOptions.MaxCapacity));
        _compression = VersionedBlobCodec.Snapshot(storeOptions.Compression ?? new BlobCompressionOptions());
        _artifacts = new ConcurrentLru<(string Category, long Id), byte[]>(storeOptions.MaxCapacity);
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="artifact"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="category"/> is null, whitespace, or not a single segment of
    /// ASCII letters, digits, '-', '.', '_' or '~'.
    /// </exception>
    public ValueTask<Uri> StoreAsync<T>(T artifact, string category, CancellationToken cancellationToken)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(artifact, nameof(artifact));
        ArtifactCategory.ThrowIfInvalid(category, nameof(category));

        var id = Interlocked.Increment(ref _counter);
        byte[] storedBytes;
        if (_compression.Enabled)
        {
            using var jsonBuffer = new ArrayPoolBufferWriter<byte>();
            using (var writer = new Utf8JsonWriter(jsonBuffer))
            {
                JsonSerializer.Serialize(writer, artifact);
            }

            storedBytes = VersionedBlobCodec.Encode(jsonBuffer.WrittenSpan, _compression);
        }
        else
        {
            storedBytes = JsonSerializer.SerializeToUtf8Bytes(artifact);
        }

        if (_artifacts.Count >= _artifacts.Capacity)
        {
            _logger.LogWarning(
                "InMemoryArtifactStore at capacity ({Capacity}). Least recently used items will be evicted.",
                _artifacts.Capacity);
        }

        _artifacts.AddOrUpdate((category, id), storedBytes);

        var uri = new Uri(string.Create(CultureInfo.InvariantCulture, $"memory://artifacts/{category}/{id}"));
        return new ValueTask<Uri>(uri);
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="reference"/> is null.
    /// </exception>
    /// <exception cref="KeyNotFoundException">
    /// Thrown when no artifact exists at the specified reference.
    /// </exception>
    public ValueTask<T> RetrieveAsync<T>(Uri reference, CancellationToken cancellationToken)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(reference, nameof(reference));

        if (!TryGetKey(reference, out var key) || !_artifacts.TryGet(key, out var storedBytes))
        {
            throw new KeyNotFoundException($"Artifact not found: {reference}");
        }

        T? artifact;
        if (_compression.Enabled && storedBytes.Length > 0 && storedBytes[0] == (byte)BlobCompressionCodecKind.Raw)
        {
            // Raw needs no scratch buffer; DecodeToSpan still enforces the decoded-size limit.
            using var noScratch = new ArrayPoolBufferWriter<byte>(1);
            artifact = JsonSerializer.Deserialize<T>(VersionedBlobCodec.DecodeToSpan(storedBytes, noScratch, _compression));
        }
        else if (_compression.Enabled)
        {
            using var scratch = new ArrayPoolBufferWriter<byte>(Math.Max(256, storedBytes.Length * 2));
            var jsonSpan = VersionedBlobCodec.DecodeToSpan(storedBytes, scratch, _compression);
            artifact = JsonSerializer.Deserialize<T>(jsonSpan);
        }
        else
        {
            artifact = JsonSerializer.Deserialize<T>(storedBytes);
        }

        if (artifact is null)
        {
            throw new InvalidOperationException($"Failed to deserialize artifact: {reference}");
        }

        return new ValueTask<T>(artifact);
    }

    internal bool TryGetStoredBytes(Uri reference, out byte[] storedBytes)
    {
        ArgumentNullException.ThrowIfNull(reference, nameof(reference));
        if (!TryGetKey(reference, out var key))
        {
            storedBytes = [];
            return false;
        }

        return _artifacts.TryGet(key, out storedBytes!);
    }

    internal Uri StorePreEncodedBlob(string category, byte[] encodedBlob)
    {
        ArtifactCategory.ThrowIfInvalid(category, nameof(category));
        ArgumentNullException.ThrowIfNull(encodedBlob, nameof(encodedBlob));

        var id = Interlocked.Increment(ref _counter);
        _artifacts.AddOrUpdate((category, id), encodedBlob);
        return new Uri(string.Create(CultureInfo.InvariantCulture, $"memory://artifacts/{category}/{id}"));
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="reference"/> is null.
    /// </exception>
    /// <remarks>
    /// This method is idempotent - deleting a non-existent artifact succeeds silently.
    /// </remarks>
    public ValueTask DeleteAsync(Uri reference, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reference, nameof(reference));

        if (TryGetKey(reference, out var key))
        {
            _artifacts.TryRemove(key);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Maps a reference back to the key <see cref="StoreAsync{T}"/> stored it under.
    /// </summary>
    /// <remarks>
    /// The path must be exactly <c>/{category}/{id}</c> with a valid category and a canonical id, and the
    /// reference may carry no query or fragment. Anything else resolves to no artifact, so URI parsing
    /// never picks a key other than the one the reference was issued for.
    /// </remarks>
    private static bool TryGetKey(Uri reference, out (string Category, long Id) key)
    {
        key = default;

        if (!reference.IsAbsoluteUri
            || reference.Query.Length != 0
            || reference.Fragment.Length != 0
            || reference.OriginalString.AsSpan().IndexOfAny('?', '#') >= 0)
        {
            return false;
        }

        var path = reference.AbsolutePath.AsSpan();
        if (path.Length < 4 || path[0] != '/')
        {
            return false;
        }

        var rest = path[1..];
        var slashIndex = rest.IndexOf('/');
        if (slashIndex <= 0)
        {
            return false;
        }

        var categorySpan = rest[..slashIndex];
        var idSpan = rest[(slashIndex + 1)..];
        if (idSpan.IsEmpty
            || idSpan.IndexOf('/') >= 0
            || idSpan[0] is < '1' or > '9'
            || !ArtifactCategory.IsValid(categorySpan)
            || !long.TryParse(idSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var id)
            || id <= 0)
        {
            return false;
        }

        key = (categorySpan.ToString(), id);
        return true;
    }
}
