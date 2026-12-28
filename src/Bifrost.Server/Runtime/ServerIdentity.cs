// =============================================================================
// <copyright file="ServerIdentity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using Bifrost.Buffers;

namespace Bifrost.Server;

/// <summary>Preserves the NUL-delimited, network-byte-order IDs already stored for jobs and effects.</summary>
internal static class ServerIdentity
{
    internal static Guid DeriveGuid(string domain, params ReadOnlySpan<string> parts)
    {
        if (parts.IsEmpty) return FromIdentity(domain);

        int length = domain.Length;
        foreach (string part in parts) length = checked(length + 1 + part.Length);

        const int StackCharacters = 256;
        using var pooled = PooledArrayLease<char>.Rent(length > StackCharacters ? length : 0);
        Span<char> identity = length <= StackCharacters ? stackalloc char[length] : pooled.Span;
        domain.AsSpan().CopyTo(identity);
        int offset = domain.Length;
        foreach (string part in parts)
        {
            identity[offset++] = '\0';
            part.AsSpan().CopyTo(identity[offset..]);
            offset += part.Length;
        }

        return FromIdentity(identity);
    }

    private static Guid FromIdentity(ReadOnlySpan<char> identity)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        Utf8Sha256.WriteDigest(identity, hash);
        hash[6] = (byte)((hash[6] & 0x0F) | 0x50);
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80);
        return new Guid(hash[..16], bigEndian: true);
    }
}
