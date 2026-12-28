// =============================================================================
// <copyright file="Utf8Sha256.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Security.Cryptography;
using System.Text;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Zero-intermediate-heap-allocation UTF-8 SHA-256 hashing helpers built atop <see cref="ValueByteBuffer"/>
/// (BFI021). Eliminates <c>SHA256.HashData(Encoding.UTF8.GetBytes(...))</c> allocations across hot paths.
/// </summary>
[ResourcePrimitive]
internal static class Utf8Sha256
{
    private const int StackScratchBytes = 512;

    /// <summary>Computes the 64-character lowercase hexadecimal SHA-256 digest of <paramref name="text"/> encoded as UTF-8.</summary>
    /// <param name="text">The input character span.</param>
    /// <returns>The lowercase hexadecimal SHA-256 digest.</returns>
    public static string HexLower(ReadOnlySpan<char> text)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        WriteDigest(text, digest);
        return Convert.ToHexStringLower(digest);
    }

    /// <summary>Computes the 64-character lowercase hexadecimal SHA-256 digest of <paramref name="bytes"/>.</summary>
    /// <param name="bytes">The input byte span.</param>
    /// <returns>The lowercase hexadecimal SHA-256 digest.</returns>
    public static string HexLower(ReadOnlySpan<byte> bytes)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(bytes, digest);
        return Convert.ToHexStringLower(digest);
    }

    /// <summary>Writes the 32-byte SHA-256 digest of <paramref name="text"/> encoded as UTF-8 into <paramref name="destination"/>.</summary>
    /// <param name="text">The input character span.</param>
    /// <param name="destination">A destination span of at least 32 bytes.</param>
    public static void WriteDigest(ReadOnlySpan<char> text, Span<byte> destination)
    {
        if (destination.Length < SHA256.HashSizeInBytes)
        {
            throw new ArgumentException("Destination span must hold at least 32 bytes.", nameof(destination));
        }

        int maxBytes = Encoding.UTF8.GetMaxByteCount(text.Length);
        Span<byte> scratch = stackalloc byte[StackScratchBytes];
        using var buffer = ValueByteBuffer.Acquire(scratch, maxBytes);
        int written = Encoding.UTF8.GetBytes(text, buffer.RawSpan);
        SHA256.HashData(buffer.RawSpan.Slice(0, written), destination);
    }

    /// <summary>Computes a deterministic <see cref="Guid"/> from the first 16 bytes of the UTF-8 SHA-256 digest of <paramref name="text"/>.</summary>
    /// <param name="text">The input character span.</param>
    /// <returns>A deterministic 16-byte <see cref="Guid"/>.</returns>
    public static Guid DeterministicGuid(ReadOnlySpan<char> text)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        WriteDigest(text, digest);
        return new Guid(digest.Slice(0, 16));
    }
}
