// =============================================================================
// <copyright file="InMemoryArtifactStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;

using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Compression;
using Bifrost.Configuration;

using BitFaster.Caching;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Infrastructure.ArtifactStores;

/// <summary>
/// In-memory implementation of <see cref="IArtifactStore"/> for testing and development.
/// </summary>
/// <remarks>
/// <para>
/// This implementation stores artifacts in a least-recently-used cache of <see cref="BoundedCache"/>
/// with a configurable bounded capacity. When the capacity is exceeded, the least recently used
/// artifacts are evicted.
/// </para>
/// <para>
/// For production use with durability requirements, use <see cref="FileSystemArtifactStore"/>
/// or a cloud-based implementation.
/// </para>
/// <list type="bullet">
///   <item><description>Thread-safe via <see cref="BoundedCache"/></description></item>
///   <item><description>Bounded capacity with LRU eviction</description></item>
///   <item><description>Uses JSON serialization for artifact storage</description></item>
///   <item><description>URI scheme: memory://artifacts/{category}/{id}</description></item>
/// </list>
/// </remarks>
public sealed class InMemoryArtifactStore : IArtifactStore
{
    private readonly ICache<(string Category, long Id), byte[]> _artifacts;
    private readonly ILogger<InMemoryArtifactStore> _logger;
    private readonly BlobCompressionOptions _compression;
    private readonly int _capacity;
    private long _counter;
    private int _capacityWarned;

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
        _capacity = storeOptions.MaxCapacity;
        _artifacts = BoundedCache.Lru<(string Category, long Id), byte[]>(_capacity);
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
        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        JsonSerializer.Serialize(writerScope.Writer, artifact);
        writerScope.Writer.Flush();
        byte[] storedBytes = _compression.Enabled
            ? VersionedBlobCodec.Encode(writerScope.WrittenSpan, _compression)
            : writerScope.WrittenSpan.ToArray();

        if (id > _capacity && Interlocked.Exchange(ref _capacityWarned, 1) == 0)
        {
            _logger.LogWarning(
                "InMemoryArtifactStore stored more than its capacity ({Capacity}). Least recently used items are evicted from now on.",
                _capacity);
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

        var artifact = ReadStored<T>(storedBytes, _compression);
        if (artifact is null)
        {
            throw new InvalidOperationException($"Failed to deserialize artifact: {reference}");
        }

        return new ValueTask<T>(artifact);
    }

    private static T? ReadStored<T>(byte[] storedBytes, BlobCompressionOptions compression)
        where T : class
    {
        if (!compression.Enabled)
        {
            return JsonSerializer.Deserialize<T>(storedBytes);
        }

        if (VersionedBlobCodec.TryGetRawPayload(storedBytes, compression, out var raw))
        {
            return JsonSerializer.Deserialize<T>(raw);
        }

        using var scratch = VersionedBlobCodec.RentScratch(storedBytes.Length);
        return JsonSerializer.Deserialize<T>(VersionedBlobCodec.DecodeToSpan(storedBytes, scratch, compression));
    }

    [Bifrost.Conventions.TestSeam(Reason = "Read-only inspection of stored encoded bytes for compression envelope verification.")]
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

        if (!reference.IsAbsoluteUri)
        {
            return false;
        }

        var original = reference.OriginalString.AsSpan();
        if (original.IndexOfAny('?', '#') >= 0)
        {
            return false;
        }

        var path = TryExtractRawPathSpan(original, out var rawPath)
            ? rawPath
            : reference.AbsolutePath.AsSpan();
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

    private static bool TryExtractRawPathSpan(ReadOnlySpan<char> original, out ReadOnlySpan<char> path)
    {
        path = default;
        if (original.IndexOfAny('%', '\\') >= 0)
        {
            return false;
        }

        int schemeSeparator = original.IndexOf("://", StringComparison.Ordinal);
        if (schemeSeparator <= 0)
        {
            return false;
        }

        var afterAuthorityStart = original[(schemeSeparator + 3)..];
        int pathSlash = afterAuthorityStart.IndexOf('/');
        if (pathSlash <= 0)
        {
            return false;
        }

        path = afterAuthorityStart[pathSlash..];
        return true;
    }
}
