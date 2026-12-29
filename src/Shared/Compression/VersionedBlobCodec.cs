// =============================================================================
// <copyright file="VersionedBlobCodec.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;

using Bifrost.Buffers;
using Bifrost.Configuration;

namespace Bifrost.Compression;

/// <summary>
/// Version-tagged binary blob compression codec supporting <c>0x00</c> raw,
/// <c>0x01</c> Brotli (.NET 10 + .NET 11), and <c>0x02</c> Zstandard + 4-byte dictionary ID (.NET 11+).
/// </summary>
internal static class VersionedBlobCodec
{
    internal const int CodecHeaderBytes = 1;
    internal const int ZstandardDictionaryHeaderBytes = 4;
    internal const int ZstandardEnvelopeHeaderBytes = CodecHeaderBytes + ZstandardDictionaryHeaderBytes;
    private const int DefaultMaxDecompressedBytes = 64 * 1024 * 1024;
    private const int BrotliWindowBits = 22;

    /// <summary>
    /// Validates the supplied <see cref="BlobCompressionOptions"/> values.
    /// </summary>
    /// <param name="options">The options to validate.</param>
    internal static void ValidateOptions(BlobCompressionOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegative(options.CompressionThresholdBytes, nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDecompressedBytes, nameof(options));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.BrotliQuality, 0, nameof(options));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.BrotliQuality, 11, nameof(options));

        if (!Enum.IsDefined(options.Codec))
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.Codec, "Unsupported blob compression codec.");
        }

#if NET11_0_OR_GREATER
        ArgumentOutOfRangeException.ThrowIfLessThan(
            options.ZstandardQuality,
            ZstandardCompressionOptions.MinQuality,
            nameof(options));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            options.ZstandardQuality,
            ZstandardCompressionOptions.MaxQuality,
            nameof(options));
#endif
    }

    /// <summary>
    /// Copies and validates <paramref name="options"/>, so later mutations of the caller's instance
    /// cannot change how a store reads entries it has already written.
    /// </summary>
    /// <param name="options">The options to snapshot.</param>
    /// <returns>A validated copy.</returns>
    internal static BlobCompressionOptions Snapshot(BlobCompressionOptions options)
    {
        ValidateOptions(options);
        return new BlobCompressionOptions
        {
            Enabled = options.Enabled,
            CompressionThresholdBytes = options.CompressionThresholdBytes,
            Codec = options.Codec,
            ForceMixedClusterBrotli = options.ForceMixedClusterBrotli,
            FallbackToBrotliWhenUnsupported = options.FallbackToBrotliWhenUnsupported,
            BrotliQuality = options.BrotliQuality,
            MaxDecompressedBytes = options.MaxDecompressedBytes,
#if NET11_0_OR_GREATER
            ZstandardQuality = options.ZstandardQuality,
            ZstandardDictionary = options.ZstandardDictionary,
            ZstandardDictionaryId = options.ZstandardDictionaryId,
            ZstandardDictionaryResolver = options.ZstandardDictionaryResolver,
#endif
        };
    }

    /// <summary>
    /// Inspects the mandatory 1-byte codec header of an encoded blob.
    /// </summary>
    /// <param name="blob">The encoded blob.</param>
    /// <returns>The codec tag declared by byte 0.</returns>
    internal static BlobCompressionCodecKind PeekCodec(ReadOnlySpan<byte> blob)
    {
        if (blob.IsEmpty)
        {
            throw new InvalidDataException("Compressed blob payload cannot be empty.");
        }

        if (blob[0] > (byte)BlobCompressionCodecKind.Zstandard)
        {
            throw new NotSupportedException($"Unsupported blob compression codec header 0x{blob[0]:x2}.");
        }

        return (BlobCompressionCodecKind)blob[0];
    }

#if NET11_0_OR_GREATER
    /// <summary>
    /// Computes the fixed 32-bit dictionary identifier for a <see cref="ZstandardDictionary"/>.
    /// </summary>
    /// <param name="dictionary">The Zstandard dictionary.</param>
    /// <param name="configuredId">Optional explicit non-zero dictionary identifier.</param>
    /// <returns>A non-zero 32-bit identifier.</returns>
    internal static uint ResolveDictionaryId(ZstandardDictionary dictionary, uint configuredId = 0)
    {
        ArgumentNullException.ThrowIfNull(dictionary);
        if (configuredId != 0)
        {
            return configuredId;
        }

        const uint offsetBasis = 2166136261u;
        const uint prime = 16777619u;
        uint hash = offsetBasis;
        foreach (byte b in dictionary.Data.Span)
        {
            hash ^= b;
            hash *= prime;
        }

        return hash == 0 ? 1u : hash;
    }
#endif

    /// <summary>
    /// Encodes a payload with a mandatory 1-byte version-tagged codec header according to <paramref name="options"/>.
    /// </summary>
    /// <param name="source">The uncompressed payload bytes.</param>
    /// <param name="options">The compression options.</param>
    /// <returns>The version-tagged blob.</returns>
    internal static byte[] Encode(ReadOnlySpan<byte> source, BlobCompressionOptions options)
    {
        ValidateOptions(options);

        if (source.Length > options.MaxDecompressedBytes)
        {
            throw new InvalidDataException(
                $"Blob payload is {source.Length} bytes, above the configured MaxDecompressedBytes ({options.MaxDecompressedBytes}).");
        }

        if (source.Length <= options.CompressionThresholdBytes)
        {
            return EncodeRaw(source);
        }

        var targetCodec = options.Codec;
        if (options.ForceMixedClusterBrotli && targetCodec == BlobCompressionCodecKind.Zstandard)
        {
            targetCodec = BlobCompressionCodecKind.Brotli;
        }

        return targetCodec switch
        {
            BlobCompressionCodecKind.Raw => EncodeRaw(source),
            BlobCompressionCodecKind.Brotli => EncodeBrotli(source, options.BrotliQuality),
            BlobCompressionCodecKind.Zstandard => EncodeZstandardOrFallback(source, options),
            _ => throw new NotSupportedException($"Unsupported blob compression codec {targetCodec}."),
        };
    }

    /// <summary>
    /// Decodes a version-tagged blob into a newly allocated uncompressed byte array.
    /// </summary>
    /// <param name="blob">The version-tagged blob.</param>
    /// <param name="options">Optional compression options providing dictionary resolvers and bounds.</param>
    /// <returns>The uncompressed payload bytes.</returns>
    internal static byte[] Decode(ReadOnlySpan<byte> blob, BlobCompressionOptions? options = null)
    {
        if (blob.IsEmpty)
        {
            throw new InvalidDataException("Compressed blob payload cannot be empty.");
        }

        if (blob[0] == (byte)BlobCompressionCodecKind.Raw)
        {
            var raw = blob[CodecHeaderBytes..];
            ThrowIfRawTooLarge(raw, options?.MaxDecompressedBytes ?? DefaultMaxDecompressedBytes);
            return raw.ToArray();
        }

        using var scratch = RentScratch(blob.Length);
        return DecodeToSpan(blob, scratch, options).ToArray();
    }

    /// <summary>
    /// Rents the scratch writer that <see cref="DecodeToSpan"/> decompresses into. The decoder enforces the
    /// decompressed limit of its options, so the writer itself carries no second limit.
    /// </summary>
    /// <param name="blobLength">The length of the version-tagged blob.</param>
    /// <returns>A scoped pooled writer sized for a typical compression ratio.</returns>
    internal static PooledByteBufferWriter RentScratch(int blobLength) =>
        new((int)Math.Clamp(blobLength * 2L, 256, Array.MaxLength));

    /// <summary>
    /// Reads the payload of a raw (<c>0x00</c>) blob in place, so a caller rents no scratch writer for it.
    /// </summary>
    /// <param name="blob">The version-tagged blob.</param>
    /// <param name="options">Optional compression options providing bounds.</param>
    /// <param name="payload">The uncompressed payload when the blob is raw.</param>
    /// <returns><see langword="true"/> when the blob is raw.</returns>
    internal static bool TryGetRawPayload(
        ReadOnlySpan<byte> blob,
        BlobCompressionOptions? options,
        out ReadOnlySpan<byte> payload)
    {
        payload = default;
        if (blob.IsEmpty || blob[0] != (byte)BlobCompressionCodecKind.Raw)
        {
            return false;
        }

        payload = blob[CodecHeaderBytes..];
        ThrowIfRawTooLarge(payload, options?.MaxDecompressedBytes ?? DefaultMaxDecompressedBytes);
        return true;
    }

    /// <summary>
    /// Decodes a version-tagged blob into a span, using <paramref name="scratch"/> only when decompression is needed.
    /// </summary>
    /// <param name="blob">The version-tagged blob.</param>
    /// <param name="scratch">A caller-owned pooled buffer writer for decompressed payloads.</param>
    /// <param name="options">Optional compression options providing dictionary resolvers and bounds.</param>
    /// <returns>A span view over the uncompressed payload bytes.</returns>
    internal static ReadOnlySpan<byte> DecodeToSpan(
        ReadOnlySpan<byte> blob,
        PooledByteBufferWriter scratch,
        BlobCompressionOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(scratch);

        if (blob.IsEmpty)
        {
            throw new InvalidDataException("Compressed blob payload cannot be empty.");
        }

        int maxDecompressedBytes = options?.MaxDecompressedBytes ?? DefaultMaxDecompressedBytes;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDecompressedBytes, nameof(options));

        switch ((BlobCompressionCodecKind)blob[0])
        {
            case BlobCompressionCodecKind.Raw:
                var raw = blob[CodecHeaderBytes..];
                ThrowIfRawTooLarge(raw, maxDecompressedBytes);
                return raw;

            case BlobCompressionCodecKind.Brotli:
                DecodeBrotli(blob[CodecHeaderBytes..], scratch, maxDecompressedBytes);
                return scratch.WrittenSpan;

            case BlobCompressionCodecKind.Zstandard:
                if (blob.Length < ZstandardEnvelopeHeaderBytes)
                {
                    throw new InvalidDataException("Truncated Zstandard blob header.");
                }

                uint dictionaryId = BinaryPrimitives.ReadUInt32LittleEndian(
                    blob.Slice(CodecHeaderBytes, ZstandardDictionaryHeaderBytes));

#if !NET11_0_OR_GREATER
                throw new NotSupportedException(
                    $"Blob compression codec 0x02 (Zstandard, dictionary ID 0x{dictionaryId:x8}) requires .NET 11 or later. " +
                    "Configure ForceMixedClusterBrotli = true on .NET 11 writers during rolling upgrades.");
#else
                DecodeZstandard(
                    blob[ZstandardEnvelopeHeaderBytes..],
                    dictionaryId,
                    scratch,
                    options,
                    maxDecompressedBytes);
                return scratch.WrittenSpan;
#endif

            default:
                throw new NotSupportedException($"Unsupported blob compression codec header 0x{blob[0]:x2}.");
        }
    }

    private static void ThrowIfRawTooLarge(ReadOnlySpan<byte> raw, int maxDecompressedBytes)
    {
        if (raw.Length > maxDecompressedBytes)
        {
            throw new InvalidDataException(
                $"Raw blob payload is {raw.Length} bytes, above the configured MaxDecompressedBytes ({maxDecompressedBytes}).");
        }
    }

    /// <summary>
    /// Decodes a persisted catalog blob that may be either legacy untagged UTF-8 JSON or a version-tagged compressed envelope.
    /// </summary>
    /// <param name="stored">The stored bytes read from the catalog.</param>
    /// <param name="options">Optional compression options providing dictionary resolvers and bounds.</param>
    /// <returns>The uncompressed UTF-8 JSON bytes.</returns>
    internal static byte[] DecodeCatalogBlob(ReadOnlySpan<byte> stored, BlobCompressionOptions? options = null)
    {
        if (stored.IsEmpty)
        {
            return [];
        }

        if (IsLegacyJsonStart(stored))
        {
            return stored.ToArray();
        }

        return Decode(stored, options);
    }

    /// <summary>
    /// Determines whether <paramref name="blob"/> begins with an untagged UTF-8 JSON object or array token.
    /// </summary>
    /// <param name="blob">The stored payload bytes.</param>
    /// <returns><see langword="true"/> if the payload starts with JSON whitespace followed by <c>{</c> or <c>[</c>.</returns>
    internal static bool IsLegacyJsonStart(ReadOnlySpan<byte> blob)
    {
        foreach (byte b in blob)
        {
            if (b is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
            {
                continue;
            }

            return b is (byte)'{' or (byte)'[';
        }

        return false;
    }

    private static byte[] EncodeRaw(ReadOnlySpan<byte> source)
    {
        var result = new byte[CodecHeaderBytes + source.Length];
        result[0] = (byte)BlobCompressionCodecKind.Raw;
        source.CopyTo(result.AsSpan(CodecHeaderBytes));
        return result;
    }

    private static byte[] EncodeBrotli(ReadOnlySpan<byte> source, int quality)
    {
        int maxCompressedLength = BrotliEncoder.GetMaxCompressedLength(source.Length);
        using var buffer = PooledArrayLease<byte>.Rent(maxCompressedLength);

        if (!BrotliEncoder.TryCompress(source, buffer.Span, out int bytesWritten, quality, BrotliWindowBits) ||
            CodecHeaderBytes + bytesWritten >= CodecHeaderBytes + source.Length)
        {
            return EncodeRaw(source);
        }

        var result = new byte[CodecHeaderBytes + bytesWritten];
        result[0] = (byte)BlobCompressionCodecKind.Brotli;
        buffer.Span[..bytesWritten].CopyTo(result.AsSpan(CodecHeaderBytes));
        return result;
    }

    private static byte[] EncodeZstandardOrFallback(ReadOnlySpan<byte> source, BlobCompressionOptions options)
    {
#if !NET11_0_OR_GREATER
        if (options.FallbackToBrotliWhenUnsupported)
        {
            return EncodeBrotli(source, options.BrotliQuality);
        }

        throw new NotSupportedException(
            "Blob compression codec 0x02 (Zstandard) requires .NET 11 or later. " +
            "Enable FallbackToBrotliWhenUnsupported or configure BlobCompressionCodecKind.Brotli.");
#else
        long maxCompressedLong = ZstandardEncoder.GetMaxCompressedLength(source.Length);
        int maxCompressedLength = checked((int)maxCompressedLong);
        using var buffer = PooledArrayLease<byte>.Rent(maxCompressedLength);

        var compressionOptions = new ZstandardCompressionOptions
        {
            Quality = options.ZstandardQuality,
        };

        uint dictionaryId = 0;
        if (options.ZstandardDictionary is { } dictionary)
        {
            compressionOptions.Dictionary = dictionary;
            dictionaryId = ResolveDictionaryId(dictionary, options.ZstandardDictionaryId);
        }

        using var encoder = new ZstandardEncoder(compressionOptions);
        encoder.SetSourceLength(source.Length);
        OperationStatus status = encoder.Compress(
            source,
            buffer.Span,
            out int bytesConsumed,
            out int bytesWritten,
            isFinalBlock: true);

        if (status != OperationStatus.Done ||
            bytesConsumed != source.Length ||
            ZstandardEnvelopeHeaderBytes + bytesWritten >= CodecHeaderBytes + source.Length)
        {
            return EncodeRaw(source);
        }

        var result = new byte[ZstandardEnvelopeHeaderBytes + bytesWritten];
        result[0] = (byte)BlobCompressionCodecKind.Zstandard;
        BinaryPrimitives.WriteUInt32LittleEndian(
            result.AsSpan(CodecHeaderBytes, ZstandardDictionaryHeaderBytes),
            dictionaryId);
        buffer.Span[..bytesWritten].CopyTo(result.AsSpan(ZstandardEnvelopeHeaderBytes));
        return result;
#endif
    }

    private static void DecodeBrotli(
        ReadOnlySpan<byte> compressed,
        PooledByteBufferWriter destination,
        int maxDecompressedBytes)
    {
        if (compressed.IsEmpty)
        {
            throw new InvalidDataException("Truncated Brotli-compressed blob payload.");
        }

        using BrotliDecoder decoder = default;
        ReadOnlySpan<byte> remaining = compressed;
        var status = OperationStatus.DestinationTooSmall;
        int nextRequestSize = Math.Max(256, compressed.Length * 2);

        while (status != OperationStatus.Done)
        {
            Span<byte> output = destination.GetSpan(nextRequestSize);
            status = decoder.Decompress(remaining, output, out int bytesConsumed, out int bytesWritten);

            if (bytesWritten > 0)
            {
                if (destination.WrittenCount + bytesWritten > maxDecompressedBytes)
                {
                    throw new InvalidDataException(
                        $"Decompressed blob exceeds maximum allowed size of {maxDecompressedBytes} bytes.");
                }

                destination.Advance(bytesWritten);
            }

            remaining = remaining[bytesConsumed..];

            switch (status)
            {
                case OperationStatus.Done:
                    if (!remaining.IsEmpty)
                    {
                        throw new InvalidDataException("Trailing bytes found after Brotli-compressed stream.");
                    }

                    break;

                case OperationStatus.DestinationTooSmall:
                    nextRequestSize = Math.Max(4096, Math.Min(maxDecompressedBytes - destination.WrittenCount + 1, output.Length * 2));
                    break;

                case OperationStatus.NeedMoreData:
                    if (remaining.IsEmpty)
                    {
                        throw new InvalidDataException("Truncated Brotli-compressed blob payload.");
                    }

                    nextRequestSize = 4096;
                    break;

                case OperationStatus.InvalidData:
                default:
                    throw new InvalidDataException("Corrupt Brotli-compressed blob payload.");
            }
        }
    }

#if NET11_0_OR_GREATER
    private static void DecodeZstandard(
        ReadOnlySpan<byte> compressed,
        uint dictionaryId,
        PooledByteBufferWriter destination,
        BlobCompressionOptions? options,
        int maxDecompressedBytes)
    {
        if (compressed.IsEmpty)
        {
            throw new InvalidDataException("Truncated Zstandard-compressed blob payload.");
        }

        BorrowDecompressionDictionary(dictionaryId, options, out var dictionary);

        if (ZstandardDecoder.TryGetMaxDecompressedLength(compressed, out long expectedLength) &&
            expectedLength >= 0)
        {
            if (expectedLength > maxDecompressedBytes)
            {
                throw new InvalidDataException(
                    $"Decompressed blob exceeds maximum allowed size of {maxDecompressedBytes} bytes.");
            }

            if (expectedLength == 0)
            {
                Span<byte> probe = stackalloc byte[1];
                bool emptyOk = dictionary is null
                    ? ZstandardDecoder.TryDecompress(compressed, probe, out int emptyWritten)
                    : ZstandardDecoder.TryDecompress(compressed, probe, out emptyWritten, dictionary);
                if (!emptyOk || emptyWritten != 0)
                {
                    throw new InvalidDataException("Corrupt Zstandard-compressed blob payload.");
                }

                return;
            }

            Span<byte> output = destination.GetSpan((int)expectedLength);
            bool ok = dictionary is null
                ? ZstandardDecoder.TryDecompress(compressed, output, out int bytesWritten)
                : ZstandardDecoder.TryDecompress(compressed, output, out bytesWritten, dictionary);
            if (!ok)
            {
                throw new InvalidDataException("Corrupt Zstandard-compressed blob payload.");
            }

            destination.Advance(bytesWritten);
            return;
        }

        using var decoder = dictionary is null ? new ZstandardDecoder() : new ZstandardDecoder(dictionary);
        ReadOnlySpan<byte> remaining = compressed;
        var status = OperationStatus.DestinationTooSmall;
        int nextRequestSize = Math.Max(256, compressed.Length * 2);

        while (status != OperationStatus.Done)
        {
            Span<byte> output = destination.GetSpan(nextRequestSize);
            status = decoder.Decompress(remaining, output, out int bytesConsumed, out int bytesWritten);

            if (bytesWritten > 0)
            {
                if (destination.WrittenCount + bytesWritten > maxDecompressedBytes)
                {
                    throw new InvalidDataException(
                        $"Decompressed blob exceeds maximum allowed size of {maxDecompressedBytes} bytes.");
                }

                destination.Advance(bytesWritten);
            }

            remaining = remaining[bytesConsumed..];

            switch (status)
            {
                case OperationStatus.Done:
                    if (!remaining.IsEmpty)
                    {
                        throw new InvalidDataException("Trailing bytes found after Zstandard-compressed stream.");
                    }

                    break;

                case OperationStatus.DestinationTooSmall:
                    nextRequestSize = Math.Max(4096, Math.Min(maxDecompressedBytes - destination.WrittenCount + 1, output.Length * 2));
                    break;

                case OperationStatus.NeedMoreData:
                    if (remaining.IsEmpty)
                    {
                        throw new InvalidDataException("Truncated Zstandard-compressed blob payload.");
                    }

                    nextRequestSize = 4096;
                    break;

                case OperationStatus.InvalidData:
                default:
                    throw new InvalidDataException("Corrupt Zstandard-compressed blob payload.");
            }
        }
    }

    /// <summary>Both configured and rotated dictionaries belong to the caller and may be shared across decodes.</summary>
    private static void BorrowDecompressionDictionary(
        uint dictionaryId,
        BlobCompressionOptions? options,
        out ZstandardDictionary? dictionary)
    {
        if (dictionaryId == 0)
        {
            dictionary = null;
            return;
        }

        dictionary = options?.ZstandardDictionaryResolver?.Invoke(dictionaryId);
        if (dictionary is not null)
        {
            return;
        }

        if (options?.ZstandardDictionary is { } configured)
        {
            uint configuredId = ResolveDictionaryId(configured, options.ZstandardDictionaryId);
            if (configuredId == dictionaryId)
            {
                dictionary = configured;
                return;
            }

            throw new InvalidDataException(
                $"Zstandard dictionary mismatch: blob requires dictionary ID 0x{dictionaryId:x8}, " +
                $"but configured dictionary has ID 0x{configuredId:x8}.");
        }

        throw new InvalidDataException(
            $"Zstandard dictionary ID 0x{dictionaryId:x8} is required to decompress this blob, " +
            "but no matching dictionary was configured.");
    }
#endif
}
