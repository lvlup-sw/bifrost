using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Bifrost.Buffers;
using Bifrost.Ontology.Knowledge;

namespace Bifrost.Ontology.MCP.Hosting;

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
    string ObjectType, string? Domain, string? Filter, string? TraverseLink, string? InterfaceName, string? Include, string? TargetFilter, string? ThenTraverseLink,
    IReadOnlyList<string>? LinkPath);

internal sealed class ScopedQueryCursorBinding(
    ScopedQueryCursorKey key, KnowledgeScope scope, string graphVersion, string grant)
{
    internal string Protect(ScopedQueryShape query, int offset)
    {
        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        this.WriteQueryScope(writerScope.Writer, query);
        writerScope.Writer.Flush();
        return key.Protect(offset, writerScope.WrittenSpan);
    }

    internal int Unprotect(ScopedQueryShape query, string cursor)
    {
        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        this.WriteQueryScope(writerScope.Writer, query);
        writerScope.Writer.Flush();
        return key.Unprotect(cursor, writerScope.WrittenSpan);
    }

    internal string ProtectTraversal(TraversalRequest request, int offset)
    {
        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        this.WriteTraversalScope(writerScope.Writer, request);
        writerScope.Writer.Flush();
        return key.Protect(offset, writerScope.WrittenSpan);
    }

    internal int UnprotectTraversal(TraversalRequest request, string cursor)
    {
        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        this.WriteTraversalScope(writerScope.Writer, request);
        writerScope.Writer.Flush();
        return key.Unprotect(cursor, writerScope.WrittenSpan);
    }

    private void WriteQueryScope(Utf8JsonWriter writer, ScopedQueryShape query)
    {
        string purpose = (query.LinkPath, query.ThenTraverseLink, query.TargetFilter) switch
        {
            (not null, _, _) => "Bifrost.Ontology.MCP.structural-link-path-cursor.v1",
            (_, not null, _) => "Bifrost.Ontology.MCP.structural-two-link-cursor.v1",
            (_, _, not null) => "Bifrost.Ontology.MCP.structural-target-filter-cursor.v1",
            _ => "Bifrost.Ontology.MCP.structural-cursor.v1",
        };
        this.WriteScopeHeader(writer, purpose);
        writer.WriteStringValue(query.ObjectType);
        writer.WriteStringValue(query.Domain);
        writer.WriteStringValue(query.Filter);
        writer.WriteStringValue(query.TraverseLink);
        writer.WriteStringValue(query.InterfaceName);
        writer.WriteStringValue(query.Include);
        if (query.LinkPath is not null)
        {
            writer.WriteStartArray();
            foreach (string link in query.LinkPath)
            {
                writer.WriteStringValue(link);
            }

            writer.WriteEndArray();
            writer.WriteStringValue(query.TargetFilter);
        }
        else if (query.ThenTraverseLink is not null)
        {
            writer.WriteStringValue(query.ThenTraverseLink);
            writer.WriteStringValue(query.TargetFilter);
        }
        else if (query.TargetFilter is not null)
        {
            writer.WriteStringValue(query.TargetFilter);
        }

        writer.WriteEndArray();
    }

    private void WriteTraversalScope(Utf8JsonWriter writer, TraversalRequest request)
    {
        this.WriteScopeHeader(writer, "Bifrost.Ontology.MCP.association-cursor.v1");
        writer.WriteStringValue(request.ObjectType);
        writer.WriteStringValue(request.Domain);
        writer.WriteStringValue(request.ObjectId);
        writer.WriteStringValue(request.LinkName);
        writer.WriteNumberValue((int)request.Direction);
        writer.WriteNumberValue(request.Depth);
        writer.WriteStartObject();
        if (request.EdgeFilter is { } filter)
        {
            foreach (var (name, value) in filter.OrderBy(pair => pair.Key, StringComparer.Ordinal))
            {
                writer.WriteString(name, value);
            }
        }

        writer.WriteEndObject();
        writer.WriteEndArray();
    }

    private void WriteScopeHeader(Utf8JsonWriter writer, string purpose)
    {
        writer.WriteStartArray();
        writer.WriteStringValue(purpose);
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
    }
}
