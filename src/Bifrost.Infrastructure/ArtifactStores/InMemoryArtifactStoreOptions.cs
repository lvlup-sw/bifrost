// =============================================================================
// <copyright file="InMemoryArtifactStoreOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Configuration;

namespace Bifrost.Infrastructure.ArtifactStores;

/// <summary>
/// Configuration options for <see cref="InMemoryArtifactStore"/>.
/// </summary>
public sealed class InMemoryArtifactStoreOptions
{
    /// <summary>
    /// Gets or sets the maximum number of artifacts to store.
    /// When the capacity is exceeded, the least recently used artifacts are evicted.
    /// </summary>
    public int MaxCapacity { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the opt-in version-tagged blob compression options for stored artifact payloads.
    /// When <see cref="BlobCompressionOptions.Enabled"/> is <see langword="true"/>, payloads larger than
    /// <see cref="BlobCompressionOptions.CompressionThresholdBytes"/> (default 512 bytes) are compressed
    /// and prefixed with the 1-byte codec header.
    /// </summary>
    public BlobCompressionOptions Compression { get; set; } = new();
}
