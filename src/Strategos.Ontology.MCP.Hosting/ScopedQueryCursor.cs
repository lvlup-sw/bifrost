using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.MCP.Hosting;

internal sealed class ScopedQueryCursorKey
{
    private const int NonceBytes = 12;
    private const int TagBytes = 16;
    private const int TokenBytes = NonceBytes + sizeof(int) + TagBytes;
    private const int EncodedLength = ((TokenBytes + 2) / 3) * 4;

    private const int KeyBytes = 32;
    private readonly byte[] key;

    internal ScopedQueryCursorKey()
    {
        this.key = RandomNumberGenerator.GetBytes(KeyBytes);
    }

    internal ScopedQueryCursorKey(string cursorCatalog, ReadOnlySpan<byte> cursorKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cursorCatalog);
        if (cursorKey.Length != KeyBytes)
        {
            throw new ArgumentException("A scoped query cursor key must contain 32 bytes.", nameof(cursorKey));
        }

        this.Catalog = cursorCatalog;
        this.key = cursorKey.ToArray();
    }

    internal string? Catalog { get; }

    internal string Protect(int offset, ReadOnlySpan<byte> scope)
    {
        Span<byte> token = stackalloc byte[TokenBytes];
        Span<byte> value = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(value, offset);
        RandomNumberGenerator.Fill(token[..NonceBytes]);

        using var cipher = new AesGcm(this.key, TagBytes);
        cipher.Encrypt(token[..NonceBytes], value, token[NonceBytes..^TagBytes], token[^TagBytes..], scope);
        return Convert.ToBase64String(token);
    }

    internal int Unprotect(string cursor, ReadOnlySpan<byte> scope)
    {
        Span<byte> token = stackalloc byte[TokenBytes];
        if (cursor.Length != EncodedLength || !Convert.TryFromBase64String(cursor, token, out int bytes) || bytes != TokenBytes)
        {
            throw InvalidCursor();
        }

        Span<byte> value = stackalloc byte[sizeof(int)];
        using var cipher = new AesGcm(this.key, TagBytes);
        try
        {
            cipher.Decrypt(token[..NonceBytes], token[NonceBytes..^TagBytes], token[^TagBytes..], value, scope);
        }
        catch (CryptographicException)
        {
            throw InvalidCursor();
        }

        int offset = BinaryPrimitives.ReadInt32BigEndian(value);
        return offset > 0 ? offset : throw InvalidCursor();
    }

    private static McpProtocolException InvalidCursor() =>
        new("The continuation cursor is unavailable for this scoped query.", McpErrorCode.InvalidParams);
}

internal sealed record ScopedQueryShape(
    string ObjectType, string? Domain, string? Filter, string? TraverseLink, string? InterfaceName, string? Include);

internal sealed class ScopedQueryCursorBinding(
    ScopedQueryCursorKey key, KnowledgeScope scope, string graphVersion, string grant)
{
    internal string Protect(ScopedQueryShape query, int offset) => key.Protect(offset, this.WriteScope(query).WrittenSpan);

    internal int Unprotect(ScopedQueryShape query, string cursor) => key.Unprotect(cursor, this.WriteScope(query).WrittenSpan);

    private ArrayBufferWriter<byte> WriteScope(ScopedQueryShape query)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();
            writer.WriteStringValue("Strategos.Ontology.MCP.structural-cursor.v1");
            writer.WriteStringValue(key.Catalog);
            writer.WriteStringValue(graphVersion);
            writer.WriteStringValue(grant);
            writer.WriteStringValue(scope.TenantId);
            writer.WriteStringValue(scope.Actor.PrincipalType);
            writer.WriteStringValue(scope.Actor.PrincipalId);
            writer.WriteStartArray();
            foreach (var authority in scope.Actor.GrantedAuthorities.Order(StringComparer.Ordinal))
            {
                writer.WriteStringValue(authority);
            }

            writer.WriteEndArray();
            writer.WriteStringValue(query.ObjectType);
            writer.WriteStringValue(query.Domain);
            writer.WriteStringValue(query.Filter);
            writer.WriteStringValue(query.TraverseLink);
            writer.WriteStringValue(query.InterfaceName);
            writer.WriteStringValue(query.Include);
            writer.WriteEndArray();
        }

        return buffer;
    }
}
