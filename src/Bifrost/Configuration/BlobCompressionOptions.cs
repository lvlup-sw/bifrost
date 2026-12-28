// =============================================================================
// <copyright file="BlobCompressionOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Configuration;

/// <summary>
/// Identifies the mandatory 1-byte version-tagged codec header prefixed to persisted binary blobs
/// for mixed .NET 10 / .NET 11 rolling-upgrade safety.
/// </summary>
public enum BlobCompressionCodecKind : byte
{
    /// <summary>
    /// Raw uncompressed payload (<c>0x00</c>).
    /// </summary>
    Raw = 0x00,

    /// <summary>
    /// Brotli-compressed payload (<c>0x01</c>), supported on both .NET 10 and .NET 11.
    /// </summary>
    Brotli = 0x01,

    /// <summary>
    /// Zstandard-compressed payload with a fixed 4-byte dictionary ID header (<c>0x02</c>),
    /// supported on .NET 11 and later.
    /// </summary>
    Zstandard = 0x02,
}

/// <summary>
/// Configuration options for opt-in version-tagged blob compression.
/// </summary>
public sealed class BlobCompressionOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether blob compression is enabled.
    /// </summary>
    /// <value>Default is <see langword="false"/> (opt-in).</value>
    public bool Enabled { get; set; }

    /// <summary>
    /// Gets or sets the payload size threshold in bytes above which compression is applied.
    /// Payloads less than or equal to this threshold are stored with the <c>0x00</c> raw header.
    /// </summary>
    /// <value>Default is 512 bytes.</value>
    public int CompressionThresholdBytes { get; set; } = 512;

    /// <summary>
    /// Gets or sets the preferred compression codec when <see cref="Enabled"/> is <see langword="true"/>
    /// and the payload exceeds <see cref="CompressionThresholdBytes"/>.
    /// </summary>
    /// <value>Default is <see cref="BlobCompressionCodecKind.Brotli"/>.</value>
    public BlobCompressionCodecKind Codec { get; set; } = BlobCompressionCodecKind.Brotli;

    /// <summary>
    /// Gets or sets a value indicating whether .NET 11 writers should force <c>0x01</c> Brotli
    /// instead of <c>0x02</c> Zstandard so .NET 10 readers can decode all newly written blobs during
    /// a rolling cluster upgrade.
    /// </summary>
    /// <value>Default is <see langword="false"/>.</value>
    public bool ForceMixedClusterBrotli { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether encoding configured for <see cref="BlobCompressionCodecKind.Zstandard"/>
    /// should fall back cleanly to <see cref="BlobCompressionCodecKind.Brotli"/> when running on .NET 10.
    /// When <see langword="false"/>, attempting to encode with Zstandard on .NET 10 throws <see cref="NotSupportedException"/>.
    /// </summary>
    /// <value>Default is <see langword="true"/>.</value>
    public bool FallbackToBrotliWhenUnsupported { get; set; } = true;

    /// <summary>
    /// Gets or sets the Brotli compression quality level (0..11).
    /// </summary>
    /// <value>Default is 4.</value>
    public int BrotliQuality { get; set; } = 4;

    /// <summary>
    /// Gets or sets the maximum allowed decompressed payload size in bytes to guard against corrupt or oversized frames.
    /// </summary>
    /// <value>Default is 67,108,864 bytes (64 MiB).</value>
    public int MaxDecompressedBytes { get; set; } = 64 * 1024 * 1024;

#if NET11_0_OR_GREATER
    /// <summary>
    /// Gets or sets the Zstandard compression quality level.
    /// </summary>
    public int ZstandardQuality { get; set; } = System.IO.Compression.ZstandardCompressionOptions.DefaultQuality;

    /// <summary>
    /// Gets or sets an optional trained <see cref="System.IO.Compression.ZstandardDictionary"/>
    /// used for <c>0x02</c> Zstandard compression and decompression.
    /// The caller owns the dictionary and must keep it alive while the codec uses it.
    /// </summary>
    public System.IO.Compression.ZstandardDictionary? ZstandardDictionary { get; set; }

    /// <summary>
    /// Gets or sets the fixed 32-bit dictionary identifier written into the <c>0x02</c> header.
    /// When 0 and <see cref="ZstandardDictionary"/> is set, a deterministic non-zero identifier
    /// is derived from the dictionary bytes.
    /// </summary>
    public uint ZstandardDictionaryId { get; set; }

    /// <summary>
    /// Gets or sets an optional resolver for looking up historical or rotated
    /// <see cref="System.IO.Compression.ZstandardDictionary"/> instances by dictionary ID during decompression.
    /// The resolver retains ownership. A dictionary can be reused across calls.
    /// </summary>
    public Func<uint, System.IO.Compression.ZstandardDictionary?>? ZstandardDictionaryResolver { get; set; }
#endif
}
