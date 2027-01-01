// -----------------------------------------------------------------------
// <copyright file="PortableValue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;

namespace Bifrost.Execution.Portable;

/// <summary>Why a portable expression gives no value.</summary>
internal enum PortableFaultKind
{
    /// <summary>An operand has a type that the operator does not accept.</summary>
    Type,

    /// <summary>A result is outside the range of its form.</summary>
    Overflow,

    /// <summary>A required member, or an array element, is absent.</summary>
    Missing,

    /// <summary>A stored value is not in the one form that the contract gives it.</summary>
    Form,

    /// <summary>The transition evaluated more nodes or wrote more bytes than its limit (DR-4).</summary>
    Limit,
}

/// <summary>
/// A deterministic failure of one expression. The same input gives the same failure on each retry, so a host
/// must store it as a fact and must not run the job again (DR-5).
/// </summary>
/// <param name="kind">The reason.</param>
/// <param name="message">The description for an operator.</param>
internal sealed class PortableEvaluationException(PortableFaultKind kind, string message) : InvalidOperationException(message)
{
    /// <summary>Gets the reason.</summary>
    public PortableFaultKind Kind { get; } = kind;
}

/// <summary>The kinds of value that an expression works on.</summary>
internal enum PortableValueKind : byte
{
    /// <summary>The value null. An absent nullable member reads as this value.</summary>
    Null,

    /// <summary>True or false.</summary>
    Boolean,

    /// <summary>An exact integer of any size.</summary>
    Integer,

    /// <summary>An exact decimal with at most 18 integer digits and 10 fraction digits.</summary>
    Decimal,

    /// <summary>A string.</summary>
    Text,

    /// <summary>A duration in whole milliseconds that is not negative.</summary>
    Duration,

    /// <summary>A UTC instant in whole milliseconds.</summary>
    Instant,

    /// <summary>An object or an array that an input holds.</summary>
    Json,

    /// <summary>An object or an array that the expression made. Its JSON text is a part of the work buffer.</summary>
    Composite,

    /// <summary>A virtual array of completed fork arms held directly on the frame without JSON serialization.</summary>
    JoinArms,

    /// <summary>A virtual completed fork arm element indexed into the frame's join arms array.</summary>
    JoinArm,
}

/// <summary>
/// One decoded value of an expression. A scalar is held in the value itself, so arithmetic on it makes no object.
/// An integer is exact at any size, and a decimal is a <see cref="decimal"/>: no value is a binary floating-point number.
/// </summary>
internal readonly struct PortableValue
{
    private readonly Int128 bits;
    private readonly decimal number;
    private readonly object? reference;
    private readonly JsonElement element;

    private PortableValue(PortableValueKind kind, Int128 bits, decimal number, object? reference, JsonElement element)
    {
        this.Kind = kind;
        this.bits = bits;
        this.number = number;
        this.reference = reference;
        this.element = element;
    }

    /// <summary>Gets the kind of the value.</summary>
    public PortableValueKind Kind { get; }

    /// <summary>Gets a value that tells whether the value is an integer or a decimal.</summary>
    public bool IsNumber => this.Kind is PortableValueKind.Integer or PortableValueKind.Decimal;

    /// <summary>Gets the Boolean value.</summary>
    public bool Truth => this.bits != 0;

    /// <summary>Gets a value that tells whether the integer is outside the range of <see cref="Int128"/>.</summary>
    public bool IsBig => this.Kind == PortableValueKind.Integer && this.reference is not null;

    /// <summary>Gets the integer when it is in the range of <see cref="Int128"/>.</summary>
    public Int128 Small => this.bits;

    /// <summary>Gets the integer at any size.</summary>
    public BigInteger Big => this.reference is BigInteger big ? big : (BigInteger)this.bits;

    /// <summary>Gets the decimal value.</summary>
    public decimal Number => this.number;

    /// <summary>Gets the milliseconds of a duration, or the milliseconds of an instant since the start of year 1.</summary>
    public long Milliseconds => (long)this.bits;

    /// <summary>Gets the string, or null when the string is still a JSON token of an input.</summary>
    public string? Characters => this.reference as string;

    /// <summary>Gets the JSON value of an input that this value reads.</summary>
    public JsonElement Element => this.element;

    /// <summary>Gets the start of a made value in the work buffer.</summary>
    public int Offset => (int)(this.bits >> 32);

    /// <summary>Gets the length of a made value in the work buffer.</summary>
    public int Length => (int)(uint)this.bits;

    /// <summary>Makes a Boolean value.</summary>
    /// <param name="value">The Boolean.</param>
    /// <returns>The value.</returns>
    public static PortableValue Boolean(bool value) => new(PortableValueKind.Boolean, value ? 1 : 0, 0, null, default);

    /// <summary>Makes an integer value.</summary>
    /// <param name="value">The integer.</param>
    /// <returns>The value.</returns>
    public static PortableValue Integer(Int128 value) => new(PortableValueKind.Integer, value, 0, null, default);

    /// <summary>Makes an integer value of any size. An integer in the range of <see cref="Int128"/> needs no object.</summary>
    /// <param name="value">The integer.</param>
    /// <returns>The value.</returns>
    public static PortableValue Integer(BigInteger value) =>
        value >= (BigInteger)Int128.MinValue && value <= (BigInteger)Int128.MaxValue
            ? Integer((Int128)value)
            : new(PortableValueKind.Integer, 0, 0, value, default);

    /// <summary>Makes a decimal value. The caller checks the range.</summary>
    /// <param name="value">The decimal.</param>
    /// <returns>The value.</returns>
    public static PortableValue Decimal(decimal value) => new(PortableValueKind.Decimal, 0, value, null, default);

    /// <summary>Makes a string value.</summary>
    /// <param name="value">The string.</param>
    /// <returns>The value.</returns>
    public static PortableValue Text(string value) => new(PortableValueKind.Text, 0, 0, value, default);

    /// <summary>Makes a string value that keeps the JSON string of an input, so reading it copies nothing.</summary>
    /// <param name="value">A JSON string.</param>
    /// <returns>The value.</returns>
    public static PortableValue Text(JsonElement value) => new(PortableValueKind.Text, 0, 0, null, value);

    /// <summary>Makes a duration value.</summary>
    /// <param name="milliseconds">The duration in milliseconds.</param>
    /// <returns>The value.</returns>
    /// <exception cref="PortableEvaluationException">The duration is negative or longer than the contract allows.</exception>
    public static PortableValue Duration(long milliseconds) => milliseconds is >= 0 and <= PortableText.MaximumDuration
        ? new(PortableValueKind.Duration, milliseconds, 0, null, default)
        : throw new PortableEvaluationException(PortableFaultKind.Overflow, "A duration is not negative and is at most PT99999999999.999S.");

    /// <summary>Makes an instant value.</summary>
    /// <param name="milliseconds">The milliseconds since the start of year 1.</param>
    /// <returns>The value.</returns>
    /// <exception cref="PortableEvaluationException">The instant is outside the years 0001 to 9999.</exception>
    public static PortableValue Instant(long milliseconds) => milliseconds is >= 0 and <= PortableText.MaximumInstant
        ? new(PortableValueKind.Instant, milliseconds, 0, null, default)
        : throw new PortableEvaluationException(PortableFaultKind.Overflow, "An instant is in the years 0001 to 9999.");

    /// <summary>Makes a value that reads an object or an array of an input.</summary>
    /// <param name="value">The JSON value.</param>
    /// <returns>The value.</returns>
    public static PortableValue Json(JsonElement value) => new(PortableValueKind.Json, 0, 0, null, value);

    /// <summary>Gets the 0-based arm index of a <see cref="PortableValueKind.JoinArm"/> value.</summary>
    public int ArmIndex => (int)this.bits;

    /// <summary>Makes a value that names JSON text in the work buffer.</summary>
    /// <param name="offset">The start of the text.</param>
    /// <param name="length">The length of the text.</param>
    /// <returns>The value.</returns>
    public static PortableValue Composite(int offset, int length) =>
        new(PortableValueKind.Composite, ((Int128)offset << 32) | (uint)length, 0, null, default);

    /// <summary>Makes a virtual array value representing the frame's join arm outcomes.</summary>
    /// <param name="count">The number of completed arms.</param>
    /// <returns>The virtual array value.</returns>
    public static PortableValue JoinArms(int count) => new(PortableValueKind.JoinArms, count, 0, null, default);

    /// <summary>Makes a virtual object value representing a single join arm outcome at <paramref name="index"/>.</summary>
    /// <param name="index">The 0-based arm index.</param>
    /// <returns>The virtual arm value.</returns>
    public static PortableValue JoinArm(int index) => new(PortableValueKind.JoinArm, index, 0, null, default);
}

/// <summary>
/// The text forms of the contract: JSON numbers, integer strings, decimal strings, durations and instants.
/// Each reader is exact. It refuses a value that is finer or larger than its form, and it never rounds.
/// </summary>
internal static class PortableText
{
    /// <summary>The longest duration of the contract in milliseconds: <c>PT99999999999.999S</c>.</summary>
    internal const long MaximumDuration = 99_999_999_999_999;

    /// <summary>The last instant of year 9999, in milliseconds since the start of year 1.</summary>
    internal const long MaximumInstant = 315_537_897_599_999;

    /// <summary>The largest integer that every JSON reader holds exactly: 2^53 - 1.</summary>
    internal const long MaximumSafeInteger = 9_007_199_254_740_991;

    /// <summary>The most digits of an integer that the evaluator reads.</summary>
    internal const int MaximumIntegerDigits = 4096;

    private const int MaximumIntegerPart = 18;
    private const int MaximumScale = 10;
    private const int SmallDigits = 38;

    /// <summary>The first decimal that is too large: 10^18.</summary>
    private static readonly decimal DecimalLimit = 1_000_000_000_000_000_000m;

    /// <summary>
    /// Reads a JSON number by its value. A number without a fraction after normalization is an integer, so
    /// <c>100</c>, <c>100.0</c> and <c>1e2</c> are the same integer. Any other number is a decimal.
    /// </summary>
    /// <param name="token">The number token.</param>
    /// <param name="value">The integer or the decimal.</param>
    /// <returns>False when the number is finer or larger than a decimal of the contract.</returns>
    public static bool TryReadNumber(ReadOnlySpan<byte> token, out PortableValue value)
    {
        value = default;
        int position = 0;
        bool negative = token.Length > 0 && token[0] == (byte)'-';
        if (negative)
        {
            position++;
        }

        int integerStart = position;
        position = SkipDigits(token, position);
        int integerEnd = position;
        int fractionStart = position;
        int fractionEnd = position;
        if (position < token.Length && token[position] == (byte)'.')
        {
            fractionStart = position + 1;
            fractionEnd = position = SkipDigits(token, fractionStart);
        }

        long exponent = 0;
        if (position < token.Length && (token[position] | 0x20) == (byte)'e')
        {
            position++;
            bool down = position < token.Length && token[position] == (byte)'-';
            if (down || (position < token.Length && token[position] == (byte)'+'))
            {
                position++;
            }

            int exponentStart = position;
            for (; position < token.Length && IsDigit(token[position]); position++)
            {
                exponent = Math.Min((exponent * 10) + (token[position] - (byte)'0'), MaximumIntegerDigits * 2);
            }

            if (position == exponentStart)
            {
                return false;
            }

            exponent = down ? -exponent : exponent;
        }

        if (position != token.Length || integerEnd == integerStart)
        {
            return false;
        }

        int count = (integerEnd - integerStart) + (fractionEnd - fractionStart);
        Span<byte> digits = count <= 128 ? stackalloc byte[128] : new byte[count];
        token[integerStart..integerEnd].CopyTo(digits);
        token[fractionStart..fractionEnd].CopyTo(digits[(integerEnd - integerStart)..]);
        long scale = (fractionEnd - fractionStart) - exponent;
        int first = 0;
        while (first < count && digits[first] == (byte)'0')
        {
            first++;
        }

        if (first == count)
        {
            value = PortableValue.Integer(Int128.Zero);
            return true;
        }

        int last = count;
        while (scale > 0 && digits[last - 1] == (byte)'0')
        {
            last--;
            scale--;
        }

        var significant = digits[first..last];
        if (scale <= 0)
        {
            return TryMakeInteger(significant, -scale, negative, out value);
        }

        if (scale > MaximumScale || significant.Length - scale > MaximumIntegerPart)
        {
            return false;
        }

        UInt128 mantissa = 0;
        foreach (byte digit in significant)
        {
            mantissa = (mantissa * 10) + (uint)(digit - (byte)'0');
        }

        value = PortableValue.Decimal(new decimal(
            (int)(uint)mantissa, (int)(uint)(mantissa >> 32), (int)(uint)(mantissa >> 64), negative, (byte)scale));
        return true;
    }

    /// <summary>Reads an integer string in its one form: <c>0</c>, or an optional minus and digits without a leading zero.</summary>
    /// <param name="text">The characters of the string.</param>
    /// <param name="value">The integer.</param>
    /// <returns>False when the string is not in the form.</returns>
    public static bool TryReadInteger(ReadOnlySpan<byte> text, out PortableValue value)
    {
        value = default;
        bool negative = text.Length > 0 && text[0] == (byte)'-';
        var digits = negative ? text[1..] : text;
        if (digits.Length == 0 || SkipDigits(digits, 0) != digits.Length)
        {
            return false;
        }

        return digits[0] == (byte)'0'
            ? digits.Length == 1 && !negative && TryMakeInteger(digits, 0, false, out value)
            : TryMakeInteger(digits, 0, negative, out value);
    }

    /// <summary>
    /// Reads a decimal string in its one form: no exponent, no trailing fraction zero, at most 18 integer digits
    /// and at most 10 fraction digits. The string <c>1.50</c> is not in the form.
    /// </summary>
    /// <param name="text">The characters of the string.</param>
    /// <param name="value">The decimal.</param>
    /// <returns>False when the string is not in the form.</returns>
    public static bool TryReadDecimal(ReadOnlySpan<byte> text, out PortableValue value)
    {
        value = default;
        bool negative = text.Length > 0 && text[0] == (byte)'-';
        var body = negative ? text[1..] : text;
        int integerEnd = SkipDigits(body, 0);
        bool fraction = integerEnd < body.Length;
        if (integerEnd == 0 || integerEnd > MaximumIntegerPart || (body[0] == (byte)'0' && integerEnd != 1))
        {
            return false;
        }

        if (!fraction)
        {
            return (!negative || body[0] != (byte)'0') && TryReadNumber(text, out value) && Promote(ref value);
        }

        int scale = body.Length - integerEnd - 1;
        return body[integerEnd] == (byte)'.'
            && scale is >= 1 and <= MaximumScale
            && SkipDigits(body, integerEnd + 1) == body.Length
            && body[^1] != (byte)'0'
            && TryReadNumber(text, out value);
    }

    /// <summary>Reads a duration in its one form: <c>PT</c>, whole seconds, an optional fraction of one to three digits, and <c>S</c>.</summary>
    /// <param name="text">The characters of the string.</param>
    /// <param name="milliseconds">The duration in milliseconds.</param>
    /// <returns>False when the string is not in the form.</returns>
    public static bool TryReadDuration(ReadOnlySpan<byte> text, out long milliseconds)
    {
        milliseconds = 0;
        if (text.Length < 4 || text[0] != (byte)'P' || text[1] != (byte)'T' || text[^1] != (byte)'S')
        {
            return false;
        }

        var body = text[2..^1];
        int secondsEnd = SkipDigits(body, 0);
        if (secondsEnd is 0 or > 11 || (body[0] == (byte)'0' && secondsEnd != 1))
        {
            return false;
        }

        long seconds = 0;
        foreach (byte digit in body[..secondsEnd])
        {
            seconds = (seconds * 10) + (digit - (byte)'0');
        }

        long part = 0;
        if (secondsEnd != body.Length)
        {
            var fraction = body[(secondsEnd + 1)..];
            if (body[secondsEnd] != (byte)'.' || fraction.Length is 0 or > 3
                || SkipDigits(fraction, 0) != fraction.Length || fraction[^1] == (byte)'0')
            {
                return false;
            }

            for (int index = 0; index < 3; index++)
            {
                part = (part * 10) + (index < fraction.Length ? fraction[index] - (byte)'0' : 0);
            }
        }

        milliseconds = (seconds * 1000) + part;
        return true;
    }

    /// <summary>
    /// Reads an instant in its one form: a real date of the years 0001 to 9999, a time without a leap second,
    /// exactly three fraction digits and <c>Z</c>.
    /// </summary>
    /// <param name="text">The characters of the string.</param>
    /// <param name="milliseconds">The milliseconds since the start of year 1.</param>
    /// <returns>False when the string is not in the form.</returns>
    public static bool TryReadInstant(ReadOnlySpan<byte> text, out long milliseconds)
    {
        milliseconds = 0;
        if (text.Length != 24 || text[4] != (byte)'-' || text[7] != (byte)'-' || text[10] != (byte)'T'
            || text[13] != (byte)':' || text[16] != (byte)':' || text[19] != (byte)'.' || text[23] != (byte)'Z')
        {
            return false;
        }

        if (!TryReadField(text.Slice(0, 4), out int year) || !TryReadField(text.Slice(5, 2), out int month)
            || !TryReadField(text.Slice(8, 2), out int day) || !TryReadField(text.Slice(11, 2), out int hour)
            || !TryReadField(text.Slice(14, 2), out int minute) || !TryReadField(text.Slice(17, 2), out int second)
            || !TryReadField(text.Slice(20, 3), out int fraction))
        {
            return false;
        }

        if (year < 1 || month is < 1 or > 12 || day < 1 || day > DateTime.DaysInMonth(year, month)
            || hour > 23 || minute > 59 || second > 59)
        {
            return false;
        }

        milliseconds = new DateTime(year, month, day, hour, minute, second, fraction, DateTimeKind.Utc).Ticks / TimeSpan.TicksPerMillisecond;
        return true;
    }

    /// <summary>Writes an integer in base 10.</summary>
    /// <param name="value">An integer value.</param>
    /// <param name="destination">The place for the digits. 40 bytes hold every integer in the range of <see cref="Int128"/>.</param>
    /// <returns>The number of bytes, or -1 when the integer is outside that range and needs <see cref="BigDigits"/>.</returns>
    public static int WriteInteger(in PortableValue value, Span<byte> destination)
    {
        if (value.IsBig)
        {
            return -1;
        }

        value.Small.TryFormat(destination, out int written, default, CultureInfo.InvariantCulture);
        return written;
    }

    /// <summary>Gives the base-10 digits of an integer that is outside the range of <see cref="Int128"/>.</summary>
    /// <param name="value">An integer value.</param>
    /// <returns>The digits, with a minus for a negative integer.</returns>
    public static string BigDigits(in PortableValue value) => value.Big.ToString(CultureInfo.InvariantCulture);

    /// <summary>Writes a decimal in its one form: no exponent and no trailing fraction zero.</summary>
    /// <param name="value">The decimal.</param>
    /// <param name="destination">The place for the text. 40 bytes hold every decimal.</param>
    /// <returns>The number of bytes.</returns>
    public static int WriteDecimal(decimal value, Span<byte> destination)
    {
        if (value == 0)
        {
            destination[0] = (byte)'0';
            return 1;
        }

        value.TryFormat(destination, out int written, default, CultureInfo.InvariantCulture);
        if (destination[..written].Contains((byte)'.'))
        {
            while (destination[written - 1] == (byte)'0')
            {
                written--;
            }

            if (destination[written - 1] == (byte)'.')
            {
                written--;
            }
        }

        return written;
    }

    /// <summary>Writes a duration in its one form.</summary>
    /// <param name="milliseconds">The duration in milliseconds.</param>
    /// <param name="destination">The place for the text. 24 bytes hold every duration.</param>
    /// <returns>The number of bytes.</returns>
    public static int WriteDuration(long milliseconds, Span<byte> destination)
    {
        destination[0] = (byte)'P';
        destination[1] = (byte)'T';
        (milliseconds / 1000).TryFormat(destination[2..], out int written, default, CultureInfo.InvariantCulture);
        written += 2;
        int part = (int)(milliseconds % 1000);
        if (part != 0)
        {
            destination[written++] = (byte)'.';
            destination[written++] = (byte)('0' + (part / 100));
            destination[written++] = (byte)('0' + (part / 10 % 10));
            destination[written++] = (byte)('0' + (part % 10));
            while (destination[written - 1] == (byte)'0')
            {
                written--;
            }
        }

        destination[written++] = (byte)'S';
        return written;
    }

    /// <summary>Writes an instant in its one form.</summary>
    /// <param name="milliseconds">The milliseconds since the start of year 1.</param>
    /// <param name="destination">The place for the text, of at least 24 bytes.</param>
    /// <returns>The number of bytes, which is 24.</returns>
    public static int WriteInstant(long milliseconds, Span<byte> destination)
    {
        new DateTime(milliseconds * TimeSpan.TicksPerMillisecond, DateTimeKind.Utc)
            .TryFormat(destination, out int written, "yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        return written;
    }

    /// <summary>Gives the instant of a date and time when it has no part finer than a millisecond.</summary>
    /// <param name="value">The date and time.</param>
    /// <param name="milliseconds">The milliseconds since the start of year 1.</param>
    /// <returns>False when the value is finer than a millisecond. A finer value is refused, not rounded.</returns>
    public static bool TryFromDateTime(DateTimeOffset value, out long milliseconds)
    {
        long ticks = value.UtcTicks;
        milliseconds = ticks / TimeSpan.TicksPerMillisecond;
        return ticks % TimeSpan.TicksPerMillisecond == 0;
    }

    /// <summary>
    /// Writes a string as a JSON string. It escapes the quotation mark, the reverse solidus and the control
    /// characters, and writes every other character as UTF-8.
    /// </summary>
    /// <param name="text">The characters.</param>
    /// <param name="destination">The place for the JSON string. It holds at least six bytes for each character, and two more.</param>
    /// <returns>The number of bytes.</returns>
    /// <exception cref="PortableEvaluationException">The string has half of a surrogate pair.</exception>
    public static int Quote(ReadOnlySpan<char> text, Span<byte> destination)
    {
        int written = 0;
        destination[written++] = (byte)'"';
        for (int index = 0; index < text.Length; index++)
        {
            char character = text[index];
            if (character is '"' or '\\')
            {
                destination[written++] = (byte)'\\';
                destination[written++] = (byte)character;
            }
            else if (character < ' ')
            {
                WriteControlEscape(character, destination, ref written);
            }
            else if (character < 0x80)
            {
                destination[written++] = (byte)character;
            }
            else
            {
                if (Rune.DecodeFromUtf16(text[index..], out var rune, out int consumed) != System.Buffers.OperationStatus.Done)
                {
                    throw new PortableEvaluationException(PortableFaultKind.Form, "A string is not well-formed UTF-16.");
                }

                written += rune.EncodeToUtf8(destination[written..]);
                index += consumed - 1;
            }
        }

        destination[written++] = (byte)'"';
        return written;
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private static void WriteControlEscape(char character, Span<byte> destination, ref int written)
    {
        destination[written++] = (byte)'\\';
        int named = "\b\t\n\f\r".IndexOf(character, StringComparison.Ordinal);
        if (named >= 0)
        {
            destination[written++] = (byte)"btnfr"[named];
            return;
        }

        destination[written++] = (byte)'u';
        destination[written++] = (byte)'0';
        destination[written++] = (byte)'0';
        destination[written++] = (byte)"0123456789abcdef"[character >> 4];
        destination[written++] = (byte)"0123456789abcdef"[character & 15];
    }

    /// <summary>Gives the JSON text of a member name, with its colon when a value follows.</summary>
    /// <param name="name">The member name.</param>
    /// <param name="colon">True to add a colon.</param>
    /// <returns>The UTF-8 bytes.</returns>
    public static byte[] QuoteName(string name, bool colon)
    {
        var buffer = new byte[(name.Length * 6) + 3];
        int written = Quote(name, buffer);
        if (colon)
        {
            buffer[written++] = (byte)':';
        }

        return buffer.AsSpan(0, written).ToArray();
    }

    /// <summary>Converts an integer into a decimal when it has at most 18 digits.</summary>
    /// <param name="value">An integer value. It becomes the decimal.</param>
    /// <returns>False when the integer is too large for a decimal of the contract.</returns>
    public static bool Promote(ref PortableValue value)
    {
        if (value.Kind == PortableValueKind.Decimal)
        {
            return true;
        }

        if (value.IsBig || value.Small <= -(Int128)DecimalLimit || value.Small >= (Int128)DecimalLimit)
        {
            return false;
        }

        value = PortableValue.Decimal((decimal)(long)value.Small);
        return true;
    }

    /// <summary>Tells whether a decimal is in the range of the contract.</summary>
    /// <param name="value">The decimal.</param>
    /// <returns>True when its integer part has at most 18 digits.</returns>
    public static bool InRange(decimal value) => value > -DecimalLimit && value < DecimalLimit;

    private static bool IsDigit(byte value) => value is >= (byte)'0' and <= (byte)'9';

    private static int SkipDigits(ReadOnlySpan<byte> text, int position)
    {
        while (position < text.Length && IsDigit(text[position]))
        {
            position++;
        }

        return position;
    }

    private static bool TryReadField(ReadOnlySpan<byte> digits, out int value)
    {
        value = 0;
        foreach (byte digit in digits)
        {
            if (!IsDigit(digit))
            {
                return false;
            }

            value = (value * 10) + (digit - (byte)'0');
        }

        return true;
    }

    /// <summary>Makes an integer from its digits and a number of zeros that follow them.</summary>
    private static bool TryMakeInteger(ReadOnlySpan<byte> digits, long zeros, bool negative, out PortableValue value)
    {
        value = default;
        if (digits.Length + zeros > MaximumIntegerDigits)
        {
            return false;
        }

        if (digits.Length + zeros <= SmallDigits)
        {
            Int128 small = 0;
            foreach (byte digit in digits)
            {
                small = (small * 10) + (digit - (byte)'0');
            }

            for (long index = 0; index < zeros; index++)
            {
                small *= 10;
            }

            value = PortableValue.Integer(negative ? -small : small);
            return true;
        }

        var big = BigInteger.Parse(Encoding.ASCII.GetString(digits), NumberStyles.None, CultureInfo.InvariantCulture) * BigInteger.Pow(10, (int)zeros);
        value = PortableValue.Integer(negative ? -big : big);
        return true;
    }
}
