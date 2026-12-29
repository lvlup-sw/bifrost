// =============================================================================
// <copyright file="PgIdentifier.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Text;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Proof-carrying double-quoted PostgreSQL SQL identifier (<c>"..."</c>) validated against NUL bytes
/// and length limits with embedded <c>"</c> escaped as <c>""</c> (BFI020).
/// </summary>
internal readonly record struct QuotedPgIdentifier
{
    /// <summary>Gets the escaped, double-quoted SQL identifier token.</summary>
    public string Sql { get; }

    /// <summary>Gets the raw unquoted identifier.</summary>
    public string Raw { get; }

    private QuotedPgIdentifier(string raw)
    {
        this.Raw = raw;
        string escaped = raw.Contains('"', StringComparison.Ordinal)
            ? raw.Replace("\"", "\"\"", StringComparison.Ordinal)
            : raw;
        this.Sql = string.Concat("\"", escaped, "\"");
    }

    /// <summary>Constructs the token from the identifier alone, never from caller-supplied SQL.</summary>
    internal static QuotedPgIdentifier Create(string identifier, bool enforceByteLimit)
    {
        if (string.IsNullOrWhiteSpace(identifier))
        {
            throw new ArgumentException("PostgreSQL identifier cannot be null or whitespace.", nameof(identifier));
        }

        if (identifier.Contains('\0', StringComparison.Ordinal))
        {
            throw new ArgumentException("PostgreSQL identifier cannot contain NUL characters.", nameof(identifier));
        }

        if (enforceByteLimit && Encoding.UTF8.GetByteCount(identifier) > PgIdentifier.MaxIdentifierUtf8Bytes)
        {
            throw new ArgumentException(
                $"PostgreSQL identifier '{identifier}' exceeds the {PgIdentifier.MaxIdentifierUtf8Bytes}-byte NAMEDATALEN limit.",
                nameof(identifier));
        }

        return new QuotedPgIdentifier(identifier);
    }

    /// <inheritdoc/>
    public override string ToString() => this.Sql;
}

/// <summary>
/// Proof-carrying schema-qualified PostgreSQL object name (<c>"schema"."name"</c>) (BFI020).
/// </summary>
internal readonly record struct QualifiedPgObject
{
    /// <summary>Gets the quoted schema identifier.</summary>
    public QuotedPgIdentifier Schema { get; }

    /// <summary>Gets the quoted object identifier.</summary>
    public QuotedPgIdentifier Name { get; }

    /// <summary>Gets the schema-qualified SQL fragment <c>"schema"."name"</c>.</summary>
    public string Sql { get; }

    internal QualifiedPgObject(QuotedPgIdentifier schema, QuotedPgIdentifier name)
    {
        this.Schema = schema;
        this.Name = name;
        this.Sql = string.Concat(schema.Sql, ".", name.Sql);
    }

    /// <inheritdoc/>
    public override string ToString() => this.Sql;
}

/// <summary>
/// Canonical PostgreSQL identifier validation and escaping helper (BFI020). Eliminates ad-hoc
/// <c>QuoteIdentifier</c> clones and unescaped <c>"</c> interpolation vulnerabilities.
/// </summary>
[ResourcePrimitive]
internal static class PgIdentifier
{
    /// <summary>PostgreSQL <c>NAMEDATALEN - 1</c> maximum identifier UTF-8 byte length.</summary>
    public const int MaxIdentifierUtf8Bytes = 63;

    /// <summary>Validates and double-quotes <paramref name="identifier"/> into a <see cref="QuotedPgIdentifier"/>.</summary>
    /// <param name="identifier">The raw unquoted PostgreSQL identifier.</param>
    /// <param name="enforceByteLimit">When <see langword="true"/>, rejects identifiers exceeding 63 UTF-8 bytes.</param>
    /// <returns>A validated <see cref="QuotedPgIdentifier"/>.</returns>
    public static QuotedPgIdentifier Quote(string identifier, bool enforceByteLimit = true) =>
        QuotedPgIdentifier.Create(identifier, enforceByteLimit);

    /// <summary>Validates and quotes a schema-qualified PostgreSQL object (<c>"schema"."name"</c>).</summary>
    /// <param name="schema">The unquoted schema name.</param>
    /// <param name="name">The unquoted table, function, or index name.</param>
    /// <param name="enforceByteLimit">Whether to enforce the 63-byte PostgreSQL identifier limit.</param>
    /// <returns>A validated <see cref="QualifiedPgObject"/>.</returns>
    public static QualifiedPgObject Qualify(string schema, string name, bool enforceByteLimit = true) =>
        new(Quote(schema, enforceByteLimit), Quote(name, enforceByteLimit));

    /// <summary>
    /// Validates that <paramref name="identifier"/> matches strict ASCII identifier syntax (<c>[A-Za-z_][A-Za-z0-9_]*</c>)
    /// within 63 bytes (required for channels like <c>LISTEN</c>) and returns a <see cref="QuotedPgIdentifier"/>.
    /// </summary>
    /// <param name="identifier">The raw ASCII identifier.</param>
    /// <returns>A validated <see cref="QuotedPgIdentifier"/>.</returns>
    public static QuotedPgIdentifier RequireSimpleAscii(string identifier)
    {
        if (string.IsNullOrEmpty(identifier) || identifier.Length > MaxIdentifierUtf8Bytes)
        {
            throw new ArgumentException("PostgreSQL identifier must be 1..63 ASCII identifier characters.", nameof(identifier));
        }

        char first = identifier[0];
        if (!IsAsciiLetterOrUnderscore(first))
        {
            throw new ArgumentException($"Invalid PostgreSQL identifier '{identifier}'.", nameof(identifier));
        }

        for (int i = 1; i < identifier.Length; i++)
        {
            char c = identifier[i];
            if (!IsAsciiLetterOrUnderscore(c) && !char.IsAsciiDigit(c))
            {
                throw new ArgumentException($"Invalid PostgreSQL identifier '{identifier}'.", nameof(identifier));
            }
        }

        return Quote(identifier, enforceByteLimit: false);
    }

    private static bool IsAsciiLetterOrUnderscore(char c) =>
        char.IsAsciiLetter(c) || c == '_';
}
