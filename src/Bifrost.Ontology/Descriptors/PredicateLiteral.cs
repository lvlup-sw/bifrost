using System;
using System.Globalization;
using System.Numerics;
using System.Text.Json.Serialization;

namespace Strategos.Ontology.Descriptors;

/// <summary>Closed set of literal families supported by action predicates.</summary>
public enum PredicateLiteralKind
{
    Null,
    Boolean,
    Integer,
    Decimal,
    String,
    Enum,
    Symbol,
}

/// <summary>
/// A lossless, language-neutral literal in the decidable action-predicate
/// fragment. Equality is based on its kind, optional type name, and canonical
/// invariant value.
/// </summary>
public sealed record PredicateLiteral
{
    private const int SmallIntegerMin = -16;
    private const int SmallIntegerMax = 256;

    private static readonly PredicateLiteral FalseLiteral = new(PredicateLiteralKind.Boolean, "false");
    private static readonly PredicateLiteral TrueLiteral = new(PredicateLiteralKind.Boolean, "true");
    private static readonly PredicateLiteral[] SmallIntegers = CreateSmallIntegers();

    private readonly BigInteger parsedInteger;
    private readonly PredicateDecimal parsedDecimal;

    private PredicateLiteral(
        PredicateLiteralKind kind,
        string canonicalValue,
        string? typeName = null,
        BigInteger parsedInteger = default,
        PredicateDecimal parsedDecimal = default)
    {
        Kind = kind;
        CanonicalValue = canonicalValue;
        TypeName = typeName;
        this.parsedInteger = parsedInteger;
        this.parsedDecimal = parsedDecimal;
    }

    /// <summary>Gets the literal family.</summary>
    public PredicateLiteralKind Kind { get; }

    /// <summary>Gets the lossless invariant representation of the value.</summary>
    public string CanonicalValue { get; }

    /// <summary>Gets the language-neutral enum type name, when applicable.</summary>
    public string? TypeName { get; }

    /// <summary>Gets the singleton null literal.</summary>
    public static PredicateLiteral Null { get; } = new(PredicateLiteralKind.Null, string.Empty);

    public static PredicateLiteral Boolean(bool value) => value ? TrueLiteral : FalseLiteral;

    public static PredicateLiteral Integer(BigInteger value)
    {
        if (value >= SmallIntegerMin && value <= SmallIntegerMax)
        {
            return SmallIntegers[(int)value - SmallIntegerMin];
        }

        return new PredicateLiteral(
            PredicateLiteralKind.Integer,
            value.ToString(CultureInfo.InvariantCulture),
            parsedInteger: value);
    }

    public static PredicateLiteral Decimal(PredicateDecimal value) =>
        new(PredicateLiteralKind.Decimal, value.ToString(), parsedDecimal: value);

    public static PredicateLiteral Decimal(decimal value) => Decimal(PredicateDecimal.FromDecimal(value));

    public static PredicateLiteral Decimal(string value) => Decimal(PredicateDecimal.Parse(value));

    public static PredicateLiteral String(string value)
    {
        if (value is null)
        {
            throw new ArgumentNullException(nameof(value));
        }

        return new PredicateLiteral(PredicateLiteralKind.String, value);
    }

    public static PredicateLiteral Enum(string typeName, string memberName)
    {
        RequireName(typeName, nameof(typeName));
        RequireName(memberName, nameof(memberName));
        return new PredicateLiteral(PredicateLiteralKind.Enum, memberName, typeName);
    }

    public static PredicateLiteral Enum<TEnum>(TEnum value)
        where TEnum : struct, Enum
    {
        var values = System.Enum.GetValues<TEnum>();
        var matches = 0;
        for (var i = 0; i < values.Length; i++)
        {
            if (EqualityComparer<TEnum>.Default.Equals(values[i], value))
            {
                matches++;
            }
        }

        if (matches != 1)
        {
            throw new ArgumentException(
                "Enum predicates require an unaliased named value.",
                nameof(value));
        }

        var memberName = System.Enum.GetName(value);
        if (memberName is null)
        {
            throw new ArgumentException("Enum predicates require a named value.", nameof(value));
        }

        return Enum(typeof(TEnum).Name, memberName);
    }

    public static PredicateLiteral Symbol(string value)
    {
        RequireName(value, nameof(value));
        return new PredicateLiteral(PredicateLiteralKind.Symbol, value);
    }

    [JsonIgnore]
    public bool BooleanValue => Kind == PredicateLiteralKind.Boolean
        ? CanonicalValue == "true"
        : throw WrongKind(PredicateLiteralKind.Boolean);

    [JsonIgnore]
    public BigInteger IntegerValue => Kind == PredicateLiteralKind.Integer
        ? parsedInteger
        : throw WrongKind(PredicateLiteralKind.Integer);

    [JsonIgnore]
    public PredicateDecimal DecimalValue => Kind == PredicateLiteralKind.Decimal
        ? parsedDecimal
        : throw WrongKind(PredicateLiteralKind.Decimal);

    [JsonIgnore]
    public string StringValue => Kind is PredicateLiteralKind.String or PredicateLiteralKind.Symbol
        ? CanonicalValue
        : throw WrongKind(PredicateLiteralKind.String);

    [JsonIgnore]
    public string EnumMemberName => Kind == PredicateLiteralKind.Enum
        ? CanonicalValue
        : throw WrongKind(PredicateLiteralKind.Enum);

    /// <summary>Gets an unambiguous token suitable for hashes and caches.</summary>
    public string CanonicalToken => BuildCanonicalToken(Kind, TypeName ?? string.Empty, CanonicalValue);

    /// <inheritdoc />
    public override string ToString() => Kind switch
    {
        PredicateLiteralKind.Null => "null",
        PredicateLiteralKind.Boolean => CanonicalValue,
        PredicateLiteralKind.Integer => CanonicalValue,
        PredicateLiteralKind.Decimal => CanonicalValue,
        PredicateLiteralKind.String => Quote(CanonicalValue),
        PredicateLiteralKind.Enum => $"{TypeName}.{CanonicalValue}",
        PredicateLiteralKind.Symbol => $"symbol({Quote(CanonicalValue)})",
        _ => throw new InvalidOperationException($"Unknown literal kind '{Kind}'."),
    };

    internal static int DigitCount(int nonNegativeValue) => nonNegativeValue switch
    {
        < 10 => 1,
        < 100 => 2,
        < 1000 => 3,
        < 10000 => 4,
        < 100000 => 5,
        < 1000000 => 6,
        < 10000000 => 7,
        < 100000000 => 8,
        < 1000000000 => 9,
        _ => 10,
    };

    internal static void WriteSegment(Span<char> destination, ref int offset, string value)
    {
        _ = value.Length.TryFormat(destination.Slice(offset), out var written, provider: CultureInfo.InvariantCulture);
        offset += written;
        destination[offset++] = ':';
        value.AsSpan().CopyTo(destination.Slice(offset));
        offset += value.Length;
    }

    internal static string Segment(string value)
    {
        var lenDigits = DigitCount(value.Length);
        return string.Create(lenDigits + 1 + value.Length, value, static (span, state) =>
        {
            var offset = 0;
            WriteSegment(span, ref offset, state);
        });
    }

    internal static string Quote(string value)
    {
        var extra = 0;
        for (var i = 0; i < value.Length; i++)
        {
            if (value[i] is '\\' or '"' or '\n' or '\r' or '\t')
            {
                extra++;
            }
        }

        if (extra == 0)
        {
            return string.Create(value.Length + 2, value, static (span, state) =>
            {
                span[0] = '"';
                state.AsSpan().CopyTo(span.Slice(1));
                span[^1] = '"';
            });
        }

        var builder = new System.Text.StringBuilder(value.Length + extra + 2);
        builder.Append('"');
        foreach (var character in value)
        {
            switch (character)
            {
                case '\\': builder.Append("\\\\"); break;
                case '"': builder.Append("\\\""); break;
                case '\n': builder.Append("\\n"); break;
                case '\r': builder.Append("\\r"); break;
                case '\t': builder.Append("\\t"); break;
                default: builder.Append(character); break;
            }
        }

        return builder.Append('"').ToString();
    }

    private static PredicateLiteral[] CreateSmallIntegers()
    {
        var table = new PredicateLiteral[SmallIntegerMax - SmallIntegerMin + 1];
        for (var value = SmallIntegerMin; value <= SmallIntegerMax; value++)
        {
            var big = new BigInteger(value);
            table[value - SmallIntegerMin] = new PredicateLiteral(
                PredicateLiteralKind.Integer,
                value.ToString(CultureInfo.InvariantCulture),
                parsedInteger: big);
        }

        return table;
    }

    private static string BuildCanonicalToken(PredicateLiteralKind kind, string typeName, string canonicalValue)
    {
        var kindInt = (int)kind;
        var totalLength = 8 + DigitCount(kindInt) + 1
            + DigitCount(typeName.Length) + 1 + typeName.Length + 1
            + DigitCount(canonicalValue.Length) + 1 + canonicalValue.Length;
        return string.Create(totalLength, (kindInt, typeName, canonicalValue), static (span, state) =>
        {
            "literal:".AsSpan().CopyTo(span);
            var offset = 8;
            _ = state.kindInt.TryFormat(span.Slice(offset), out var written, provider: CultureInfo.InvariantCulture);
            offset += written;
            span[offset++] = ':';
            WriteSegment(span, ref offset, state.typeName);
            span[offset++] = ':';
            WriteSegment(span, ref offset, state.canonicalValue);
        });
    }

    private static void RequireName(string value, string parameterName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ArgumentException("Predicate names cannot be empty.", parameterName);
        }
    }

    private InvalidOperationException WrongKind(PredicateLiteralKind expected) =>
        new($"Literal kind '{Kind}' does not expose a {expected} value.");
}
