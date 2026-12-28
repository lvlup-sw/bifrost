// =============================================================================
// <copyright file="Utf8Sha256.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Security.Cryptography;
using System.Text;
#if NETSTANDARD2_0
using Bifrost.Generators.Conventions;
#else
using Bifrost.Conventions;
#endif

namespace Bifrost.Buffers;

/// <summary>
/// UTF-8 SHA-256 hashing helpers (BFI021). Product assemblies use a stack buffer with a pooled fallback.
/// The netstandard2.0 generator uses the array-based hashing and encoding APIs with a scoped rental.
/// </summary>
[ResourcePrimitive]
internal static class Utf8Sha256
{
#if NETSTANDARD2_0
    /// <summary>Computes a lowercase SHA-256 digest of UTF-8 text on array-based runtimes.</summary>
    /// <param name="text">The input text.</param>
    /// <returns>The lowercase hexadecimal SHA-256 digest.</returns>
    public static string HexLower(string text)
    {
        const string alphabet = "0123456789abcdef";
        using var scratch = PooledArrayLease<byte>.Rent(Encoding.UTF8.GetMaxByteCount(text.Length));
        int count = Encoding.UTF8.GetBytes(text, 0, text.Length, scratch.RawArray, 0);
        using var sha = SHA256.Create();
        var bytes = sha.ComputeHash(scratch.RawArray, 0, count);
        var digits = new char[bytes.Length * 2];
        for (int i = 0; i < bytes.Length; i++)
        {
            digits[i * 2] = alphabet[bytes[i] >> 4];
            digits[(i * 2) + 1] = alphabet[bytes[i] & 15];
        }

        return new string(digits);
    }
#else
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

    /// <summary>Returns the digest bytes for callers that retain the hash as a binary value.</summary>
    public static byte[] Digest(ReadOnlySpan<char> text, bool clearScratch = false)
    {
        var digest = new byte[SHA256.HashSizeInBytes];
        WriteDigest(text, digest, clearScratch);
        return digest;
    }

    /// <summary>Hashes already encoded UTF-8 that the caller also needs for storage or transport.</summary>
    public static byte[] Digest(ReadOnlySpan<byte> bytes) => SHA256.HashData(bytes);

    /// <summary>Computes a deterministic identifier from the first 16 digest bytes of preformatted UTF-8.</summary>
    public static Guid DeterministicGuid(ReadOnlySpan<byte> bytes)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(bytes, digest);
        return new Guid(digest.Slice(0, 16));
    }

    /// <summary>Writes the 32-byte SHA-256 digest of <paramref name="text"/> encoded as UTF-8 into <paramref name="destination"/>.</summary>
    /// <param name="text">The input character span.</param>
    /// <param name="destination">A destination span of at least 32 bytes.</param>
    /// <param name="clearScratch">Clear the encoded span before releasing storage used for sensitive input.</param>
    public static void WriteDigest(ReadOnlySpan<char> text, Span<byte> destination, bool clearScratch = false)
    {
        if (destination.Length < SHA256.HashSizeInBytes)
        {
            throw new ArgumentException("Destination span must hold at least 32 bytes.", nameof(destination));
        }

        int maxBytes = Encoding.UTF8.GetMaxByteCount(text.Length);
        Span<byte> scratch = stackalloc byte[StackScratchBytes];
        using var buffer = ValueByteBuffer.Acquire(scratch, maxBytes);
        int written = Encoding.UTF8.GetBytes(text, buffer.RawSpan);
        var encoded = buffer.RawSpan.Slice(0, written);
        SHA256.HashData(encoded, destination);
        if (clearScratch)
        {
            CryptographicOperations.ZeroMemory(encoded);
        }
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
#endif
}
