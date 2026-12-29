// =============================================================================
// <copyright file="CanonicalGraphJson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>Writes the RFC 8785 canonical bytes of a JSON document and reads the header of a service declaration.</summary>
/// <remarks>
/// <para>
/// The canonical bytes are the identity of a format 4 declaration: its digest is the lowercase SHA-256 of these bytes.
/// The legacy formats 1 and 2 do not use this codec. They keep the serializer and the digests that they have.
/// </para>
/// <para>
/// The same source runs in the runtime and in the netstandard2.0 generator. A number is rounded to its IEEE 754 double
/// and written in its shortest form with integer arithmetic only, so the result does not depend on the number
/// formatter of the host that runs it. The codec reads no clock and no other ambient input.
/// </para>
/// </remarks>
internal static class CanonicalGraphJson
{
    /// <summary>The format version of a portable declaration, whose identity is its canonical bytes.</summary>
    internal const int PortableFormatVersion = 4;

    /// <summary>The deepest nesting that the codec and the header probe read. It is the depth limit of the declaration reader.</summary>
    internal const int MaximumDepth = 64;

    /// <summary>The longest plain integer that is written without rounding. Each such integer is an exact double.</summary>
    private const int ExactIntegerDigits = 15;

    /// <summary>
    /// The number of leading digits that decide the rounding of a decimal. A halfway point between two doubles has
    /// at most 767 significant digits, so one more non-zero digit after these stands for all digits that follow.
    /// </summary>
    private const int DecidingDigits = 800;

    /// <summary>The largest exponent that is read digit by digit. A larger one is far outside the range of a double.</summary>
    private const long ExponentLimit = 1_000_000;

    private static readonly JsonReaderOptions ReaderOptions = new()
    {
        MaxDepth = MaximumDepth,
        CommentHandling = JsonCommentHandling.Disallow,
        AllowTrailingCommas = false,
    };

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly BigInteger Ten = new(10);
    private static readonly BigInteger TwoToThe53 = BigInteger.One << 53;
    private static readonly byte[] TrueLiteral = [(byte)'t', (byte)'r', (byte)'u', (byte)'e'];
    private static readonly byte[] FalseLiteral = [(byte)'f', (byte)'a', (byte)'l', (byte)'s', (byte)'e'];
    private static readonly byte[] NullLiteral = [(byte)'n', (byte)'u', (byte)'l', (byte)'l'];

    /// <summary>The reason why a document has no canonical form.</summary>
    internal enum FaultKind
    {
        /// <summary>The document has a canonical form.</summary>
        None,

        /// <summary>The text is not one JSON value, or it is nested deeper than <see cref="MaximumDepth"/>.</summary>
        Malformed,

        /// <summary>One object has two members with the same name.</summary>
        DuplicateName,

        /// <summary>A name or a string is not valid Unicode text, for example a surrogate without its pair.</summary>
        InvalidText,

        /// <summary>A number is outside the range of an IEEE 754 double.</summary>
        NumberOutOfRange,
    }

    /// <summary>Writes the RFC 8785 canonical form of one JSON document.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document.</param>
    /// <param name="canonical">The canonical bytes, or an empty array when the document has none.</param>
    /// <param name="fault">The reason and the place of the failure, when the result is false.</param>
    /// <returns>True when the document has a canonical form.</returns>
    /// <remarks>
    /// Object members are sorted by the UTF-16 code units of their names. Numbers use the ECMAScript number form.
    /// Strings keep their characters and escape only the quotation mark, the backslash and the control characters.
    /// A document with a duplicate member name is refused, because a reader could select either value.
    /// </remarks>
    internal static bool TryCanonicalize(ReadOnlySpan<byte> utf8Json, out byte[] canonical, out Fault fault)
    {
        var writer = new Writer(utf8Json.Length);
        var reader = new Utf8JsonReader(utf8Json, ReaderOptions);
        FaultKind kind;
        try
        {
            kind = reader.Read() ? WriteValue(ref reader, writer) : writer.Fail(FaultKind.Malformed, 0);
            if (kind == FaultKind.None && reader.Read())
            {
                kind = writer.Fail(FaultKind.Malformed, reader.TokenStartIndex);
            }
        }
        catch (JsonException error)
        {
            canonical = [];
            fault = new(FaultKind.Malformed, OneBased(error.LineNumber), OneBased(error.BytePositionInLine));
            return false;
        }

        if (kind != FaultKind.None)
        {
            var position = Locate(utf8Json, writer.FaultOffset);
            canonical = [];
            fault = new(kind, position.Line, position.Column);
            return false;
        }

        canonical = writer.ToArray();
        fault = default;
        return true;
    }

    /// <summary>Tells whether the bytes are already the canonical form of their document.</summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document, as they were submitted.</param>
    /// <returns>True when the canonical form has the same bytes.</returns>
    internal static bool IsCanonical(ReadOnlySpan<byte> utf8Json) =>
        TryCanonicalize(utf8Json, out var canonical, out _) && utf8Json.SequenceEqual(canonical);

    /// <summary>Computes the digest of canonical bytes: their SHA-256 in lowercase hexadecimal.</summary>
    /// <param name="canonical">The canonical bytes. This method does not canonicalize them again.</param>
    /// <returns>The 64 characters of the digest.</returns>
    internal static string ComputeDigest(byte[] canonical) => PortablePlatform.Sha256Hex(canonical);

    /// <summary>Converts a byte offset into a line and a byte column, both counted from 1.</summary>
    private static Position Locate(ReadOnlySpan<byte> utf8Json, long offset)
    {
        var end = (int)Math.Min(Math.Max(offset, 0), utf8Json.Length);
        var line = 1;
        var lineStart = 0;
        for (var index = 0; index < end; index++)
        {
            if (utf8Json[index] != (byte)'\n')
            {
                continue;
            }

            line++;
            lineStart = index + 1;
        }

        return new(line, end - lineStart + 1);
    }

    private static int OneBased(long? value) => value is >= 0 and < int.MaxValue ? (int)value + 1 : 0;

    /// <summary>Writes the value at the current token. On a fault the writer holds the offset of the token that caused it.</summary>
    private static FaultKind WriteValue(ref Utf8JsonReader reader, Writer writer)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.StartObject:
                return WriteObject(ref reader, writer);
            case JsonTokenType.StartArray:
                return WriteArray(ref reader, writer);
            case JsonTokenType.String:
                var offset = reader.TokenStartIndex;
                if (!TryReadText(ref reader, out var text))
                {
                    return writer.Fail(FaultKind.InvalidText, offset);
                }

                writer.AppendString(text);
                return FaultKind.None;
            case JsonTokenType.Number:
                return TryWriteNumber(reader.ValueSpan, writer)
                    ? FaultKind.None
                    : writer.Fail(FaultKind.NumberOutOfRange, reader.TokenStartIndex);
            case JsonTokenType.True:
                writer.Append(TrueLiteral);
                return FaultKind.None;
            case JsonTokenType.False:
                writer.Append(FalseLiteral);
                return FaultKind.None;
            case JsonTokenType.Null:
                writer.Append(NullLiteral);
                return FaultKind.None;
            default:
                return writer.Fail(FaultKind.Malformed, reader.TokenStartIndex);
        }
    }

    private static FaultKind WriteArray(ref Utf8JsonReader reader, Writer writer)
    {
        writer.Append((byte)'[');
        var first = true;
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            if (!first)
            {
                writer.Append((byte)',');
            }

            first = false;
            var kind = WriteValue(ref reader, writer);
            if (kind != FaultKind.None)
            {
                return kind;
            }
        }

        writer.Append((byte)']');
        return FaultKind.None;
    }

    /// <summary>
    /// Writes one object. The member values are written first, in document order, and are then put in name order.
    /// Members that already are in strict name order need no sort and cannot hold a duplicate.
    /// </summary>
    private static FaultKind WriteObject(ref Utf8JsonReader reader, Writer writer)
    {
        var start = writer.Length;
        List<Member>? members = null;
        string? previous = null;
        var ordered = true;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            var nameOffset = reader.TokenStartIndex;
            if (!TryReadText(ref reader, out var name))
            {
                return writer.Fail(FaultKind.InvalidText, nameOffset);
            }

            reader.Read();
            var valueStart = writer.Length;
            var kind = WriteValue(ref reader, writer);
            if (kind != FaultKind.None)
            {
                return kind;
            }

            ordered &= previous is null || string.CompareOrdinal(previous, name) < 0;
            previous = name;
            (members ??= []).Add(new(name, valueStart - start, writer.Length - valueStart, nameOffset));
        }

        if (members is null)
        {
            writer.Append((byte)'{');
            writer.Append((byte)'}');
            return FaultKind.None;
        }

        if (!ordered)
        {
            members.Sort(static (left, right) =>
            {
                var order = string.CompareOrdinal(left.Name, right.Name);
                return order != 0 ? order : left.Offset.CompareTo(right.Offset);
            });
            for (var index = 1; index < members.Count; index++)
            {
                if (string.Equals(members[index - 1].Name, members[index].Name, StringComparison.Ordinal))
                {
                    return writer.Fail(FaultKind.DuplicateName, members[index].Offset);
                }
            }
        }

        writer.Assemble(start, members);
        return FaultKind.None;
    }

    /// <summary>Reads a name or a string. The reader refuses invalid UTF-8 and a surrogate without its pair.</summary>
    private static bool TryReadText(ref Utf8JsonReader reader, out string text)
    {
        try
        {
            text = reader.GetString() ?? string.Empty;
            return true;
        }
        catch (InvalidOperationException)
        {
            text = string.Empty;
            return false;
        }
    }

    /// <summary>
    /// Writes a number token in the ECMAScript form of its double. A plain integer of at most 15 digits is exact
    /// and is copied. Minus zero is written as zero.
    /// </summary>
    private static bool TryWriteNumber(ReadOnlySpan<byte> token, Writer writer)
    {
        var negative = token[0] == (byte)'-';
        var body = negative ? token.Slice(1) : token;
        if (body.Length <= ExactIntegerDigits && IsDigits(body))
        {
            if (negative && !(body.Length == 1 && body[0] == (byte)'0'))
            {
                writer.Append((byte)'-');
            }

            writer.Append(body);
            return true;
        }

        if (!TryRound(body, out var mantissa, out var exponent))
        {
            return false;
        }

        if (mantissa == 0)
        {
            writer.Append((byte)'0');
            return true;
        }

        if (negative)
        {
            writer.Append((byte)'-');
        }

        WriteShortest(mantissa, exponent, writer);
        return true;
    }

    private static bool IsDigits(ReadOnlySpan<byte> text)
    {
        foreach (var value in text)
        {
            if (value is < (byte)'0' or > (byte)'9')
            {
                return false;
            }
        }

        return text.Length != 0;
    }

    /// <summary>
    /// Rounds an unsigned JSON number to the nearest double, with ties to the even mantissa, as IEEE 754 requires.
    /// </summary>
    /// <param name="body">The number token without its sign. The reader has checked its grammar.</param>
    /// <param name="mantissa">The integer mantissa of the double, below 2^53. Zero means that the number rounds to zero.</param>
    /// <param name="exponent">The power of two that scales the mantissa. It is never below -1074.</param>
    /// <returns>False when the number rounds to infinity.</returns>
    /// <remarks>
    /// The value is the exact fraction <c>digits * 10^scale</c>. The fraction is shifted so that its integer quotient
    /// has 55 or 56 bits. The bits below the mantissa and the division remainder then decide the rounding exactly.
    /// A subnormal result keeps fewer bits, because its last bit is fixed at 2^-1074.
    /// </remarks>
    private static bool TryRound(ReadOnlySpan<byte> body, out ulong mantissa, out int exponent)
    {
        mantissa = 0;
        exponent = 0;
        var index = 0;
        while (index < body.Length && body[index] is >= (byte)'0' and <= (byte)'9')
        {
            index++;
        }

        var integerLength = index;
        var fractionStart = index;
        var fractionLength = 0;
        if (index < body.Length && body[index] == (byte)'.')
        {
            fractionStart = ++index;
            while (index < body.Length && body[index] is >= (byte)'0' and <= (byte)'9')
            {
                index++;
            }

            fractionLength = index - fractionStart;
        }

        long scale = 0;
        if (index < body.Length)
        {
            index++;
            var negativeScale = body[index] == (byte)'-';
            if (body[index] is (byte)'-' or (byte)'+')
            {
                index++;
            }

            var scaleLimit = (long)integerLength + fractionLength + ExponentLimit;
            for (; index < body.Length; index++)
            {
                scale = Math.Min((scale * 10) + (body[index] - (byte)'0'), scaleLimit);
            }

            scale = negativeScale ? -scale : scale;
        }

        var total = integerLength + fractionLength;
        var first = 0;
        while (first < total && DigitAt(body, integerLength, fractionStart, first) == (byte)'0')
        {
            first++;
        }

        if (first == total)
        {
            return true;
        }

        var last = total - 1;
        while (DigitAt(body, integerLength, fractionStart, last) == (byte)'0')
        {
            last--;
        }

        var significant = last - first + 1;
        scale += total - 1 - last - fractionLength;
        var magnitude = significant + scale;
        if (magnitude > 309)
        {
            return false;
        }

        if (magnitude < -324)
        {
            return true;
        }

        var kept = Math.Min(significant, DecidingDigits);
        var text = new char[kept < significant ? kept + 1 : kept];
        for (var offset = 0; offset < kept; offset++)
        {
            text[offset] = (char)DigitAt(body, integerLength, fractionStart, first + offset);
        }

        if (kept < significant)
        {
            text[kept] = '1';
            scale += significant - kept - 1;
        }

        var numerator = BigInteger.Parse(new string(text), NumberStyles.None, CultureInfo.InvariantCulture);
        var denominator = BigInteger.One;
        if (scale >= 0)
        {
            numerator *= BigInteger.Pow(Ten, (int)scale);
        }
        else
        {
            denominator = BigInteger.Pow(Ten, (int)-scale);
        }

        var shift = 55 - (BitLength(numerator) - BitLength(denominator));
        if (shift >= 0)
        {
            numerator <<= shift;
        }
        else
        {
            denominator <<= -shift;
        }

        var quotient = BigInteger.DivRem(numerator, denominator, out var remainder);
        var drop = Math.Max(BitLength(quotient) - 53, shift - 1074);
        var rounded = quotient >> drop;
        var below = quotient - (rounded << drop);
        var half = below.CompareTo(BigInteger.One << (drop - 1));
        if (half > 0 || (half == 0 && (!remainder.IsZero || !rounded.IsEven)))
        {
            rounded += BigInteger.One;
        }

        var power = drop - shift;
        if (rounded == TwoToThe53)
        {
            rounded >>= 1;
            power++;
        }

        if (power > 971)
        {
            return false;
        }

        mantissa = (ulong)rounded;
        exponent = power;
        return true;
    }

    private static byte DigitAt(ReadOnlySpan<byte> body, int integerLength, int fractionStart, int index) =>
        index < integerLength ? body[index] : body[fractionStart + index - integerLength];

    /// <summary>Counts the bits of a positive integer. Zero has no bits.</summary>
    private static int BitLength(BigInteger value)
    {
        var bytes = value.ToByteArray();
        var top = bytes.Length - 1;
        while (top > 0 && bytes[top] == 0)
        {
            top--;
        }

        var bits = top * 8;
        for (var high = bytes[top]; high != 0; high >>= 1)
        {
            bits++;
        }

        return bits;
    }

    /// <summary>
    /// Writes the shortest decimal that rounds back to the double <c>mantissa * 2^exponent</c>, in the ECMAScript
    /// number form that RFC 8785 requires.
    /// </summary>
    /// <remarks>
    /// This is the free-format algorithm of Burger and Dybvig with exact integers. The value is the fraction
    /// <c>scaled / unit</c>, and <c>above</c> and <c>below</c> are half the distances to the next doubles. A digit
    /// string is complete when it is inside that interval. The ends of the interval belong to it when the mantissa
    /// is even, because a tie rounds to the even mantissa. When the mantissa is the smallest of its exponent, the
    /// lower double is at half the distance. Of two complete strings of one length, the nearer one is written.
    /// </remarks>
    private static void WriteShortest(ulong mantissa, int exponent, Writer writer)
    {
        var even = (mantissa & 1) == 0;
        var narrow = mantissa == (1UL << 52) && exponent > -1074;
        var guard = narrow ? 2 : 1;
        BigInteger scaled = mantissa;
        scaled <<= guard;
        var unit = BigInteger.One << guard;
        var above = narrow ? new BigInteger(2) : BigInteger.One;
        var below = BigInteger.One;
        if (exponent >= 0)
        {
            scaled <<= exponent;
            above <<= exponent;
            below <<= exponent;
        }
        else
        {
            unit <<= -exponent;
        }

        var bits = 0;
        for (var rest = mantissa; rest != 0; rest >>= 1)
        {
            bits++;
        }

        var point = ((bits + exponent - 1) * 1233) >> 12;
        if (point >= 0)
        {
            unit *= BigInteger.Pow(Ten, point);
        }
        else
        {
            var lift = BigInteger.Pow(Ten, -point);
            scaled *= lift;
            above *= lift;
            below *= lift;
        }

        while (even ? scaled + above >= unit : scaled + above > unit)
        {
            unit *= Ten;
            point++;
        }

        while (even ? (scaled + above) * Ten < unit : (scaled + above) * Ten <= unit)
        {
            scaled *= Ten;
            above *= Ten;
            below *= Ten;
            point--;
        }

        Span<byte> digits = stackalloc byte[24];
        var count = 0;
        while (true)
        {
            above *= Ten;
            below *= Ten;
            var digit = (int)BigInteger.DivRem(scaled * Ten, unit, out var rest);
            scaled = rest;
            var reachesLower = even ? scaled <= below : scaled < below;
            var reachesUpper = even ? scaled + above >= unit : scaled + above > unit;
            if (!reachesLower && !reachesUpper)
            {
                digits[count++] = (byte)('0' + digit);
                continue;
            }

            digit = AdjustTerminalDigit(digit, reachesLower, reachesUpper, scaled, unit);
            digits[count++] = (byte)('0' + digit);
            break;
        }

        WriteEcmaScriptNumber(digits.Slice(0, count), point, writer);
    }

    private static int AdjustTerminalDigit(int digit, bool reachesLower, bool reachesUpper, BigInteger scaled, BigInteger unit)
    {
        if (reachesLower && reachesUpper)
        {
            var nearer = (scaled << 1).CompareTo(unit);
            return nearer > 0 || (nearer == 0 && (digit & 1) == 1) ? digit + 1 : digit;
        }

        return reachesUpper ? digit + 1 : digit;
    }

    /// <summary>
    /// Places the decimal point as ECMAScript does. The digits stand for <c>0.digits * 10^point</c>. A value from
    /// 1e-6 up to, but not including, 1e21 is written in full. Any other value has one digit before the point and
    /// an exponent with a sign.
    /// </summary>
    private static void WriteEcmaScriptNumber(ReadOnlySpan<byte> digits, int point, Writer writer)
    {
        if (digits.Length <= point && point <= 21)
        {
            writer.Append(digits);
            writer.AppendZeros(point - digits.Length);
        }
        else if (point is > 0 and <= 21)
        {
            writer.Append(digits.Slice(0, point));
            writer.Append((byte)'.');
            writer.Append(digits.Slice(point));
        }
        else if (point is > -6 and <= 0)
        {
            writer.Append((byte)'0');
            writer.Append((byte)'.');
            writer.AppendZeros(-point);
            writer.Append(digits);
        }
        else
        {
            writer.Append(digits[0]);
            if (digits.Length > 1)
            {
                writer.Append((byte)'.');
                writer.Append(digits.Slice(1));
            }

            var power = point - 1;
            writer.Append((byte)'e');
            writer.Append(power < 0 ? (byte)'-' : (byte)'+');
            writer.AppendInteger(Math.Abs(power));
        }
    }

    /// <summary>A place in the source text: a line and a byte column, both counted from 1.</summary>
    internal readonly struct Position
    {
        /// <summary>Initializes a place in the source text.</summary>
        internal Position(int line, int column)
        {
            this.Line = line;
            this.Column = column;
        }

        /// <summary>The line, counted from 1.</summary>
        internal int Line { get; }

        /// <summary>The byte column in the line, counted from 1.</summary>
        internal int Column { get; }
    }

    /// <summary>The reason why a document has no canonical form, and the place where the codec found it.</summary>
    internal readonly struct Fault
    {
        /// <summary>Initializes a fault at a place in the source text.</summary>
        internal Fault(FaultKind kind, int line, int column)
        {
            this.Kind = kind;
            this.Line = line;
            this.Column = column;
        }

        /// <summary>The reason.</summary>
        internal FaultKind Kind { get; }

        /// <summary>The line, counted from 1, or 0 when it is unknown.</summary>
        internal int Line { get; }

        /// <summary>The byte column in the line, counted from 1, or 0 when it is unknown.</summary>
        internal int Column { get; }
    }

    /// <summary>One member of an object: its name, the place of its written value, and the offset of its name in the source.</summary>
    private readonly struct Member
    {
        internal Member(string name, int start, int length, long offset)
        {
            this.Name = name;
            this.Start = start;
            this.Length = length;
            this.Offset = offset;
        }

        internal string Name { get; }

        internal int Start { get; }

        internal int Length { get; }

        internal long Offset { get; }
    }

    /// <summary>The result of the header probe of a service declaration. It is a closed set of five cases.</summary>
    /// <remarks>
    /// A host reads the header before it reads the declaration. It can then name a format version or a feature that
    /// it does not support, instead of the general error for a document that it cannot read. Only <see cref="Probe"/>
    /// creates a case, and <see cref="Match"/> requires an answer for each one.
    /// </remarks>
    internal abstract class Header
    {
        /// <summary>The name of the header member that holds the format version.</summary>
        internal const string FormatVersionMember = "formatVersion";

        /// <summary>The name of the header member that lists the features that a reader must support.</summary>
        internal const string FeaturesMember = "features";

        private static readonly Header LegacyFormat1 = new LegacyCase(1);
        private static readonly Header LegacyFormat2 = new LegacyCase(2);
        private static readonly Header NoHeader = new UndeterminedCase();

        /// <summary>The features that this host supports in a portable declaration. v4.2.0 defines none.</summary>
        private static readonly ImmutableHashSet<string> SupportedFeatures = ImmutableHashSet.Create<string>(StringComparer.Ordinal);

        private Header()
        {
        }

        /// <summary>Reads the format version and the feature list from the top level of a declaration.</summary>
        /// <param name="utf8Json">The UTF-8 bytes of the declaration.</param>
        /// <returns>One of the five cases.</returns>
        /// <remarks>
        /// The probe stops at a format version of 1 or 2, because a legacy declaration has no feature list. It reads
        /// the other members without creating them. It gives the undetermined case when the text is not a JSON
        /// object, when the format version is absent, repeated or not a 32-bit integer, or when the feature list is
        /// repeated or not an array of strings. The declaration reader then reports that document.
        /// </remarks>
        internal static Header Probe(ReadOnlySpan<byte> utf8Json)
        {
            try
            {
                return Read(utf8Json);
            }
            catch (JsonException)
            {
                return NoHeader;
            }
        }

        /// <summary>Selects the answer for the case that the probe found.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <param name="legacy">Format 1 or 2. The argument is the format version.</param>
        /// <param name="portable">
        /// Format 4 with supported features only, or with a feature list that the contract refuses, because a name is
        /// empty or repeated. The declaration reader reports the second case. The argument is the feature list, in
        /// document order.
        /// </param>
        /// <param name="unsupportedFormat">A format version that this host does not read, and its place.</param>
        /// <param name="unsupportedFeature">The first feature that this host does not support, its index in the list, and its place.</param>
        /// <param name="undetermined">The header was not readable.</param>
        /// <returns>The answer of the selected function.</returns>
        internal abstract T Match<T>(
            Func<int, T> legacy,
            Func<ImmutableArray<string>, T> portable,
            Func<int, Position, T> unsupportedFormat,
            Func<string, int, Position, T> unsupportedFeature,
            Func<T> undetermined);

        private static Header Read(ReadOnlySpan<byte> utf8Json)
        {
            var reader = new Utf8JsonReader(utf8Json, ReaderOptions);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return NoHeader;
            }

            int? version = null;
            long versionOffset = 0;
            ImmutableArray<string>.Builder? features = null;
            List<long>? featureOffsets = null;
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                if (reader.ValueTextEquals(FormatVersionMember))
                {
                    if (version is not null || !reader.Read() || !TryReadVersion(ref reader, out var found))
                    {
                        return NoHeader;
                    }

                    if (found == 1)
                    {
                        return LegacyFormat1;
                    }

                    if (found == 2)
                    {
                        return LegacyFormat2;
                    }

                    version = found;
                    versionOffset = reader.TokenStartIndex;
                }
                else if (reader.ValueTextEquals(FeaturesMember))
                {
                    if (features is not null || !TryReadFeaturesArray(ref reader, out features, out featureOffsets))
                    {
                        return NoHeader;
                    }
                }
                else
                {
                    reader.Skip();
                }
            }

            if (version is not { } format || reader.Read())
            {
                return NoHeader;
            }

            if (format != PortableFormatVersion)
            {
                return new UnsupportedFormatCase(format, Locate(utf8Json, versionOffset));
            }

            var listed = features?.ToImmutable() ?? [];
            if (!IsFeatureList(listed))
            {
                return new PortableCase(listed);
            }

            for (var index = 0; index < listed.Length; index++)
            {
                if (!SupportedFeatures.Contains(listed[index]))
                {
                    return new UnsupportedFeatureCase(listed[index], index, Locate(utf8Json, featureOffsets![index]));
                }
            }

            return new PortableCase(listed);
        }

        private static bool TryReadFeaturesArray(
            ref Utf8JsonReader reader,
            out ImmutableArray<string>.Builder? features,
            out List<long>? featureOffsets)
        {
            features = null;
            featureOffsets = null;
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
            {
                return false;
            }

            features = ImmutableArray.CreateBuilder<string>();
            featureOffsets = [];
            while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
            {
                var offset = reader.TokenStartIndex;
                if (reader.TokenType != JsonTokenType.String || !TryReadText(ref reader, out var feature))
                {
                    return false;
                }

                features.Add(feature);
                featureOffsets.Add(offset);
            }

            return true;
        }

        /// <summary>
        /// Tells whether a feature list has the form that the contract gives it: each name is not empty, and no name
        /// occurs twice. The probe names an unsupported feature only in a list of that form. The declaration reader
        /// reports a list of another form with its own diagnostic, as it reports any other member that the contract
        /// refuses.
        /// </summary>
        private static bool IsFeatureList(ImmutableArray<string> features)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var feature in features)
            {
                if (feature.Length == 0 || !seen.Add(feature))
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>Reads an integer token that fits the 32-bit format version of the contract.</summary>
        private static bool TryReadVersion(ref Utf8JsonReader reader, out int version)
        {
            version = 0;
            if (reader.TokenType != JsonTokenType.Number)
            {
                return false;
            }

            var token = reader.ValueSpan;
            var negative = token[0] == (byte)'-';
            var body = negative ? token.Slice(1) : token;
            if (body.Length > 10 || !IsDigits(body))
            {
                return false;
            }

            long value = 0;
            foreach (var digit in body)
            {
                value = (value * 10) + (digit - (byte)'0');
            }

            value = negative ? -value : value;
            if (value is < int.MinValue or > int.MaxValue)
            {
                return false;
            }

            version = (int)value;
            return true;
        }

        private sealed class LegacyCase(int formatVersion) : Header
        {
            internal override T Match<T>(
                Func<int, T> legacy,
                Func<ImmutableArray<string>, T> portable,
                Func<int, Position, T> unsupportedFormat,
                Func<string, int, Position, T> unsupportedFeature,
                Func<T> undetermined) => legacy(formatVersion);
        }

        private sealed class PortableCase(ImmutableArray<string> features) : Header
        {
            internal override T Match<T>(
                Func<int, T> legacy,
                Func<ImmutableArray<string>, T> portable,
                Func<int, Position, T> unsupportedFormat,
                Func<string, int, Position, T> unsupportedFeature,
                Func<T> undetermined) => portable(features);
        }

        private sealed class UnsupportedFormatCase(int formatVersion, Position position) : Header
        {
            internal override T Match<T>(
                Func<int, T> legacy,
                Func<ImmutableArray<string>, T> portable,
                Func<int, Position, T> unsupportedFormat,
                Func<string, int, Position, T> unsupportedFeature,
                Func<T> undetermined) => unsupportedFormat(formatVersion, position);
        }

        private sealed class UnsupportedFeatureCase(string feature, int index, Position position) : Header
        {
            internal override T Match<T>(
                Func<int, T> legacy,
                Func<ImmutableArray<string>, T> portable,
                Func<int, Position, T> unsupportedFormat,
                Func<string, int, Position, T> unsupportedFeature,
                Func<T> undetermined) => unsupportedFeature(feature, index, position);
        }

        private sealed class UndeterminedCase : Header
        {
            internal override T Match<T>(
                Func<int, T> legacy,
                Func<ImmutableArray<string>, T> portable,
                Func<int, Position, T> unsupportedFormat,
                Func<string, int, Position, T> unsupportedFeature,
                Func<T> undetermined) => undetermined();
        }
    }

    /// <summary>The output buffer of one pass, and the offset of the token that stopped it.</summary>
    private sealed class Writer
    {
        private byte[] bytes;

        internal Writer(int capacity) => this.bytes = new byte[Math.Max(capacity, 16)];

        internal int Length { get; private set; }

        internal long FaultOffset { get; private set; }

        internal FaultKind Fail(FaultKind kind, long offset)
        {
            this.FaultOffset = offset;
            return kind;
        }

        internal byte[] ToArray() => this.bytes.AsSpan(0, this.Length).ToArray();

        internal void Append(byte value)
        {
            this.Reserve(1);
            this.bytes[this.Length++] = value;
        }

        internal void Append(ReadOnlySpan<byte> values)
        {
            this.Reserve(values.Length);
            values.CopyTo(this.bytes.AsSpan(this.Length));
            this.Length += values.Length;
        }

        internal void AppendZeros(int count)
        {
            this.Reserve(count);
            this.bytes.AsSpan(this.Length, count).Fill((byte)'0');
            this.Length += count;
        }

        internal void AppendInteger(int value)
        {
            Span<byte> digits = stackalloc byte[10];
            var index = digits.Length;
            do
            {
                digits[--index] = (byte)('0' + (value % 10));
                value /= 10;
            }
            while (value != 0);
            this.Append(digits.Slice(index));
        }

        /// <summary>
        /// Writes a string between quotation marks. Only the quotation mark, the backslash and the control
        /// characters below U+0020 are escaped, with the short form where JSON has one and lowercase hexadecimal
        /// otherwise. Every other character is written as its UTF-8 bytes.
        /// </summary>
        internal void AppendString(string text)
        {
            var utf8 = StrictUtf8.GetBytes(text);
            this.Append((byte)'"');
            var run = 0;
            for (var index = 0; index < utf8.Length; index++)
            {
                var value = utf8[index];
                if (value >= 0x20 && value != (byte)'"' && value != (byte)'\\')
                {
                    continue;
                }

                this.Append(utf8.AsSpan(run, index - run));
                run = index + 1;
                this.Append((byte)'\\');
                switch (value)
                {
                    case (byte)'"':
                    case (byte)'\\':
                        this.Append(value);
                        break;
                    case 0x08:
                        this.Append((byte)'b');
                        break;
                    case 0x09:
                        this.Append((byte)'t');
                        break;
                    case 0x0A:
                        this.Append((byte)'n');
                        break;
                    case 0x0C:
                        this.Append((byte)'f');
                        break;
                    case 0x0D:
                        this.Append((byte)'r');
                        break;
                    default:
                        this.Append((byte)'u');
                        this.Append((byte)'0');
                        this.Append((byte)'0');
                        this.Append(HexDigit(value >> 4));
                        this.Append(HexDigit(value & 0xF));
                        break;
                }
            }

            this.Append(utf8.AsSpan(run, utf8.Length - run));
            this.Append((byte)'"');
        }

        /// <summary>
        /// Replaces the member values that were written from <paramref name="start"/> with the complete object, in
        /// the order of <paramref name="members"/>.
        /// </summary>
        internal void Assemble(int start, List<Member> members)
        {
            var length = this.Length - start;
#if !BIFROST_ANALYZER
            using var values = Bifrost.Buffers.PooledArrayLease<byte>.Rent(length);
            this.bytes.AsSpan(start, length).CopyTo(values.Span);
            this.AppendMembers(start, values.Span, members);
#else
            var values = new byte[length];
            this.bytes.AsSpan(start, length).CopyTo(values);
            this.AppendMembers(start, values.AsSpan(), members);
#endif
        }

        private void AppendMembers(int start, ReadOnlySpan<byte> values, List<Member> members)
        {
            this.Length = start;
            this.Append((byte)'{');
            for (var index = 0; index < members.Count; index++)
            {
                if (index != 0)
                {
                    this.Append((byte)',');
                }

                var member = members[index];
                this.AppendString(member.Name);
                this.Append((byte)':');
                this.Append(values.Slice(member.Start, member.Length));
            }

            this.Append((byte)'}');
        }

        private static byte HexDigit(int value) => (byte)(value < 10 ? '0' + value : 'a' + value - 10);

        private void Reserve(int count)
        {
            var required = this.Length + count;
            if (required > this.bytes.Length)
            {
                Array.Resize(ref this.bytes, Math.Max(required, this.bytes.Length * 2));
            }
        }
    }
}
