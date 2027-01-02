// =============================================================================
// <copyright file="PortableIdentity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Identifies a declaration independently of its position and CLR representation.</summary>
public sealed record VersionedKey
{
    /// <summary>Creates a named version of a declaration.</summary>
    public VersionedKey(string name, int version)
    {
        this.Name = PortableIdentity.RequireIdentifier(name);
        PortablePlatform.ThrowIfNegativeOrZero(version, nameof(version));
        this.Version = version;
    }

    /// <summary>The declaration name.</summary>
    public string Name { get; }

    /// <summary>The explicit portable version.</summary>
    public int Version { get; }
}

/// <summary>Associates a CLR type with an explicitly identified, portable data schema.</summary>
public sealed class Schema<T>
{
    /// <summary>Creates a typed reference to an application schema.</summary>
    public Schema(string id) => this.Id = PortableIdentity.RequireIdentifier(id);

    /// <summary>The portable schema identifier independent of the CLR type.</summary>
    public string Id { get; }
}

/// <summary>Identifies one intended operation across redelivery and retry.</summary>
public sealed record OperationKey
{
    /// <summary>Creates an operation key in the portable identifier format.</summary>
    public OperationKey(string value) => this.Value = PortableIdentity.RequireIdentifier(value);

    private OperationKey(string value, bool validated) => this.Value = validated ? value : PortableIdentity.RequireIdentifier(value);

    /// <summary>The opaque, case-sensitive key.</summary>
    public string Value { get; }

    /// <summary>Wraps an identifier that has already passed <see cref="PortableIdentity"/> validation without re-scanning it.</summary>
    internal static OperationKey FromValidated(string value) => new(value, validated: true);
}

internal static class PortableIdentity
{
#if !BIFROST_ANALYZER
    private static readonly System.Buffers.SearchValues<char> AsciiAlphaNumeric =
        System.Buffers.SearchValues.Create("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz");

    private static readonly System.Buffers.SearchValues<char> PortableIdentifierChars =
        System.Buffers.SearchValues.Create("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._:-");
#endif

    internal static bool IsValidIdentifier(string? value) =>
        value is not null && IsValidIdentifier(value.AsSpan());

    internal static bool IsValidIdentifier(ReadOnlySpan<char> value)
    {
        if (value.Length is < 1 or > 128 || !IsFirstIdentifierChar(value[0]))
        {
            return false;
        }

#if !BIFROST_ANALYZER
        return value.Slice(1).IndexOfAnyExcept(PortableIdentifierChars) < 0;
#else
        for (var i = 1; i < value.Length; i++)
        {
            var character = value[i];
            if (!PortablePlatform.IsAsciiLetterOrDigit(character) && character is not ('.' or '_' or ':' or '-'))
            {
                return false;
            }
        }

        return true;
#endif
    }

    internal static string RequireIdentifier(string value)
    {
        PortablePlatform.ThrowIfNull(value, nameof(value));
        if (value.Length is < 1 or > 128 || !IsFirstIdentifierChar(value[0]))
        {
            throw new ArgumentException("An identifier must start with an ASCII letter or digit and contain at most 128 characters.", nameof(value));
        }

#if !BIFROST_ANALYZER
        if (value.AsSpan(1).IndexOfAnyExcept(PortableIdentifierChars) >= 0)
        {
            throw new ArgumentException("An identifier permits ASCII letters, digits, periods, underscores, colons, and hyphens.", nameof(value));
        }
#else
        for (var i = 1; i < value.Length; i++)
        {
            var character = value[i];
            if (!PortablePlatform.IsAsciiLetterOrDigit(character) && character is not ('.' or '_' or ':' or '-'))
            {
                throw new ArgumentException("An identifier permits ASCII letters, digits, periods, underscores, colons, and hyphens.", nameof(value));
            }
        }
#endif

        return value;
    }

    private static bool IsFirstIdentifierChar(char value) =>
#if !BIFROST_ANALYZER
        AsciiAlphaNumeric.Contains(value);
#else
        PortablePlatform.IsAsciiLetterOrDigit(value);
#endif
}
