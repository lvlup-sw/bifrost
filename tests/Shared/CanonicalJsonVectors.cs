// =============================================================================
// <copyright file="CanonicalJsonVectors.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;

namespace Bifrost.Tests.Shared;

/// <summary>One canonical JSON case: a document and its canonical bytes, or no bytes when a codec must refuse it.</summary>
/// <param name="Name">The stable name of the case.</param>
/// <param name="Input">The UTF-8 bytes of the document.</param>
/// <param name="Canonical">The expected canonical bytes, or null when the document has no canonical form.</param>
internal sealed record CanonicalJsonVector(string Name, byte[] Input, byte[]? Canonical);

/// <summary>
/// Canonical JSON vectors that the runtime tests and the generator tests both compile. Each project gives its own
/// copy of the codec as a function, so one set of vectors proves both copies.
/// </summary>
/// <remarks>
/// <see cref="Published"/> holds only data that RFC 8785 prints: the example of sections 3.2.2 to 3.2.4, the sorting
/// example of section 3.2.3 and the number table of appendix B. <see cref="Rules"/> holds further cases for the
/// rules of the RFC and of the design, which the RFC does not print. <see cref="Reference"/> is a second, small
/// implementation with switches that break one rule each. A broken switch must fail a published vector, which
/// proves that the vectors can fail.
/// </remarks>
internal static class CanonicalJsonVectors
{
    private const string ExampleInput = """
        {
          "numbers": [333333333.33333329, 1E30, 4.50, 2e-3, 0.000000000000000000000000001],
          "string": "\u20ac$\u000F\u000aA'\u0042\u0022\u005c\\\"\/",
          "literals": [null, true, false]
        }
        """;

    private const string ExampleCanonicalHex =
        "7b 22 6c 69 74 65 72 61 6c 73 22 3a 5b 6e 75 6c 6c 2c 74 72 " +
        "75 65 2c 66 61 6c 73 65 5d 2c 22 6e 75 6d 62 65 72 73 22 3a " +
        "5b 33 33 33 33 33 33 33 33 33 2e 33 33 33 33 33 33 33 2c 31 " +
        "65 2b 33 30 2c 34 2e 35 2c 30 2e 30 30 32 2c 31 65 2d 32 37 " +
        "5d 2c 22 73 74 72 69 6e 67 22 3a 22 e2 82 ac 24 5c 75 30 30 " +
        "30 66 5c 6e 41 27 42 5c 22 5c 5c 5c 5c 5c 22 2f 22 7d";

    private const string SortingInput = """
        {
          "\u20ac": "Euro Sign",
          "\r": "Carriage Return",
          "\ufb33": "Hebrew Letter Dalet With Dagesh",
          "1": "One",
          "\ud83d\ude00": "Emoji: Grinning Face",
          "\u0080": "Control",
          "\u00f6": "Latin Small Letter O With Diaeresis"
        }
        """;

    private const string SortingCanonical =
        "{\"\\r\":\"Carriage Return\",\"1\":\"One\",\"\u0080\":\"Control\"," +
        "\"\u00f6\":\"Latin Small Letter O With Diaeresis\",\"\u20ac\":\"Euro Sign\"," +
        "\"\ud83d\ude00\":\"Emoji: Grinning Face\",\"\ufb33\":\"Hebrew Letter Dalet With Dagesh\"}";

    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>Gets the vectors that RFC 8785 prints.</summary>
    internal static IReadOnlyList<CanonicalJsonVector> Published { get; } =
    [
        new("rfc8785-3.2.2-example", Utf8.GetBytes(ExampleInput), Convert.FromHexString(ExampleCanonicalHex.Replace(" ", string.Empty, StringComparison.Ordinal))),
        new("rfc8785-3.2.3-sorting", Utf8.GetBytes(SortingInput), Utf8.GetBytes(SortingCanonical)),
        Ieee("zero", 0x0000000000000000, "0"),
        Ieee("minus-zero", 0x8000000000000000, "0"),
        Ieee("min-positive", 0x0000000000000001, "5e-324"),
        Ieee("min-negative", 0x8000000000000001, "-5e-324"),
        Ieee("max-positive", 0x7fefffffffffffff, "1.7976931348623157e+308"),
        Ieee("max-negative", 0xffefffffffffffff, "-1.7976931348623157e+308"),
        Ieee("max-positive-integer", 0x4340000000000000, "9007199254740992"),
        Ieee("max-negative-integer", 0xc340000000000000, "-9007199254740992"),
        Ieee("two-to-the-68", 0x4430000000000000, "295147905179352830000"),
        Ieee("44b52d02c7e14af5", 0x44b52d02c7e14af5, "9.999999999999997e+22"),
        Ieee("44b52d02c7e14af6", 0x44b52d02c7e14af6, "1e+23"),
        Ieee("44b52d02c7e14af7", 0x44b52d02c7e14af7, "1.0000000000000001e+23"),
        Ieee("444b1ae4d6e2ef4e", 0x444b1ae4d6e2ef4e, "999999999999999700000"),
        Ieee("444b1ae4d6e2ef4f", 0x444b1ae4d6e2ef4f, "999999999999999900000"),
        Ieee("444b1ae4d6e2ef50", 0x444b1ae4d6e2ef50, "1e+21"),
        Ieee("3eb0c6f7a0b5ed8c", 0x3eb0c6f7a0b5ed8c, "9.999999999999997e-7"),
        Ieee("3eb0c6f7a0b5ed8d", 0x3eb0c6f7a0b5ed8d, "0.000001"),
        Ieee("41b3de4355555553", 0x41b3de4355555553, "333333333.3333332"),
        Ieee("41b3de4355555554", 0x41b3de4355555554, "333333333.33333325"),
        Ieee("41b3de4355555555", 0x41b3de4355555555, "333333333.3333333"),
        Ieee("41b3de4355555556", 0x41b3de4355555556, "333333333.3333334"),
        Ieee("41b3de4355555557", 0x41b3de4355555557, "333333333.33333343"),
        Ieee("becbf647612f3696", 0xbecbf647612f3696, "-0.0000033333333333333333"),
        Ieee("round-to-even", 0x43143ff3c1cb0959, "1424953923781206.2"),
    ];

    /// <summary>Gets further cases for the rules of RFC 8785 and of the design. The RFC does not print them.</summary>
    internal static IReadOnlyList<CanonicalJsonVector> Rules { get; } =
    [
        Text("whitespace-is-removed", " {\t\"b\" : [ 1 , 2 ] ,\r\n \"a\" : { } , \"c\" : [ ] } ", "{\"a\":{},\"b\":[1,2],\"c\":[]}"),
        Text("nested-members-are-sorted", "{\"b\":{\"z\":1,\"y\":{\"k\":true,\"j\":null}},\"a\":[{\"d\":1,\"c\":2}]}", "{\"a\":[{\"c\":2,\"d\":1}],\"b\":{\"y\":{\"j\":null,\"k\":true},\"z\":1}}"),
        Text("array-order-is-kept", "[3,1,2,[\"b\",\"a\"]]", "[3,1,2,[\"b\",\"a\"]]"),
        Text("a-prefix-sorts-first", "{\"ab\":1,\"a\":2,\"\":3,\"aa\":4}", "{\"\":3,\"a\":2,\"aa\":4,\"ab\":1}"),
        Text("names-are-compared-after-unescaping", "{\"\\u0062\":1,\"a\":2}", "{\"a\":2,\"b\":1}"),
        Text("top-level-string", "\"a\"", "\"a\""),
        Text("top-level-literal", " null ", "null"),
        Text("control-characters-use-the-short-or-lowercase-form", "\"\\u0000\\u0008\\u0009\\u000A\\u000B\\u000C\\u000D\\u001F\\u007F\"", "\"\\u0000\\b\\t\\n\\u000b\\f\\r\\u001f\u007f\""),
        Text("other-characters-are-not-escaped", "\"\\u002F\\u003C\\u00e9\\u2028\\ud83d\\ude00\"", "\"/<\u00e9\u2028\ud83d\ude00\""),
        Text("minus-zero-is-zero", "[-0,-0.0,0e0,-0E-5]", "[0,0,0,0]"),
        Text("integers-keep-their-digits", "[1,-1,10,999999999999999,-999999999999999,9007199254740991]", "[1,-1,10,999999999999999,-999999999999999,9007199254740991]"),
        Text("exponents-and-fractions-are-normalized", "[1E+2,0.1e1,25e-1,123e-20,1.5e300,1E-6,1e-7,4.35,0.000001234]", "[100,1,2.5,1.23e-18,1.5e+300,0.000001,1e-7,4.35,0.000001234]"),
        Text("the-exponent-form-starts-at-1e21", "[100000000000000000000,1000000000000000000000,123456789012345680000,0.00001,0.000001,0.0000001]", "[100000000000000000000,1e+21,123456789012345680000,0.00001,0.000001,1e-7]"),
        Text("an-integer-above-2-to-the-53-is-rounded-to-even", "[9007199254740993,9007199254740995,123456789012345678]", "[9007199254740992,9007199254740996,123456789012345680]"),
        Text("a-digit-far-behind-a-tie-decides-it", "[9007199254740993." + new string('0', 900) + "1,9007199254740993." + new string('0', 900) + "]", "[9007199254740994,9007199254740992]"),
        Text("the-smallest-numbers-round-to-the-nearest", "[2.5e-324,4.9e-324,2.4703282292062328e-324,2.4703282292062327e-324,2e-324,1e-400,0." + new string('0', 5000) + "1]", "[5e-324,5e-324,5e-324,0,0,0,0]"),
        Text("the-largest-number-that-is-not-infinite", "1.7976931348623158e308", "1.7976931348623157e+308"),
        Text("a-long-exponent-of-zero", "0e99999999999999999999", "0"),
        Refused("number-above-the-range", "1.7976931348623159e308"),
        Refused("number-far-above-the-range", "[1e400]"),
        Refused("number-with-a-very-long-exponent", "1e99999999999999999999"),
        Refused("duplicate-name", "{\"a\":1,\"a\":2}"),
        Refused("duplicate-name-after-unescaping", "{\"a\":1,\"b\":2,\"\\u0061\":3}"),
        Refused("duplicate-name-in-a-nested-object", "{\"x\":[{\"k\":1,\"j\":2,\"k\":3}]}"),
        Refused("lone-high-surrogate", "\"\\ud800\""),
        Refused("lone-low-surrogate-in-a-name", "{\"\\udc00\":1}"),
        Refused("surrogates-in-the-wrong-order", "\"\\udc00\\ud800\""),
        Refused("empty-text", string.Empty),
        Refused("unclosed-object", "{"),
        Refused("trailing-comma", "[1,]"),
        Refused("text-after-the-value", "{\"a\":1}x"),
        Refused("two-values", "1 2"),
        Refused("comment", "/* c */ 1"),
        Refused("leading-zero", "01"),
        Refused("not-a-number-literal", "NaN"),
        new("byte-order-mark", [0xEF, 0xBB, 0xBF, (byte)'1'], null),
        new("invalid-utf-8-in-a-string", [(byte)'"', 0xC3, 0x28, (byte)'"'], null),
        new("invalid-utf-8-in-a-name", [(byte)'{', (byte)'"', 0xFF, (byte)'"', (byte)':', (byte)'1', (byte)'}'], null),
        Text("depth-64-is-read", new string('[', 64) + new string(']', 64), new string('[', 64) + new string(']', 64)),
        Refused("depth-65-is-refused", new string('[', 65) + new string(']', 65)),
    ];

    /// <summary>Finds a vector by its name.</summary>
    /// <param name="name">The name of a vector in <see cref="Published"/> or <see cref="Rules"/>.</param>
    /// <returns>The vector.</returns>
    internal static CanonicalJsonVector Find(string name) => Published.Concat(Rules).Single(vector => vector.Name == name);

    /// <summary>Runs one vector through a codec.</summary>
    /// <param name="vector">The vector.</param>
    /// <param name="canonicalize">The codec. It gives null when it refuses a document.</param>
    /// <returns>Null when the codec gives the expected result, or a description of the difference.</returns>
    /// <remarks>An accepted document must also keep its bytes when its canonical form goes through the codec again.</remarks>
    internal static string? Check(CanonicalJsonVector vector, Func<byte[], byte[]?> canonicalize)
    {
        var actual = canonicalize(vector.Input);
        if (vector.Canonical is not { } expected)
        {
            return actual is null ? null : $"{vector.Name}: the document must be refused, but the codec gave {Show(actual)}";
        }

        if (actual is null || !actual.AsSpan().SequenceEqual(expected))
        {
            return $"{vector.Name}: expected {Show(expected)}, but the codec gave {(actual is null ? "a refusal" : Show(actual))}";
        }

        var again = canonicalize(expected);
        return again is not null && again.AsSpan().SequenceEqual(expected)
            ? null
            : $"{vector.Name}: the canonical form changed when it went through the codec again";
    }

    /// <summary>Compares a codec with the number parser and the shortest number formatter of the test runtime.</summary>
    /// <param name="seed">The seed of the generated numbers. A failure message states it.</param>
    /// <param name="count">The number of generated numbers.</param>
    /// <param name="canonicalize">The codec. It gives null when it refuses a document.</param>
    /// <returns>Null when each number agrees, or a description of the first difference.</returns>
    /// <remarks>
    /// The numbers are random bit patterns in their shortest and in longer forms, random decimal strings, and the
    /// exact halfway points between two doubles with and without one more digit. The bit patterns include powers
    /// of two and subnormal numbers. The runtime of the tests rounds and formats correctly, so it is an
    /// independent check of the integer arithmetic of the codec.
    /// </remarks>
    internal static string? CheckNumbers(int seed, int count, Func<byte[], byte[]?> canonicalize)
    {
        var random = new Random(seed);
        for (var index = 0; index < count; index++)
        {
            var text = NextNumber(random, index);
            var value = double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture);
            var expected = double.IsInfinity(value) ? null : EcmaScript(value);
            var actual = canonicalize(Encoding.ASCII.GetBytes(text)) is { } bytes ? Encoding.ASCII.GetString(bytes) : null;
            if (actual != expected)
            {
                return $"seed {seed}, number {index}: '{text}' must give {expected ?? "a refusal"}, but the codec gave {actual ?? "a refusal"}";
            }
        }

        return null;
    }

    /// <summary>
    /// Canonicalizes with a second implementation that uses the JSON document model and the number formatter of
    /// the test runtime. Each switch that is set breaks one rule of RFC 8785.
    /// </summary>
    /// <param name="utf8Json">The UTF-8 bytes of the document.</param>
    /// <param name="sortByCodePoint">Sorts names by code point, as UTF-8 bytes sort, and not by UTF-16 code unit.</param>
    /// <param name="keepNumberText">Copies each number as the document writes it.</param>
    /// <param name="upperCaseEscapes">Writes the hexadecimal digits of an escape in upper case.</param>
    /// <returns>The bytes, or null when the document model refuses the text.</returns>
    internal static byte[]? Reference(byte[] utf8Json, bool sortByCodePoint = false, bool keepNumberText = false, bool upperCaseEscapes = false)
    {
        try
        {
            using var document = JsonDocument.Parse(utf8Json, new JsonDocumentOptions { AllowDuplicateProperties = false });
            var text = new StringBuilder();
            return WriteReference(document.RootElement, text, sortByCodePoint, keepNumberText, upperCaseEscapes) ? Utf8.GetBytes(text.ToString()) : null;
        }
        catch (Exception error) when (error is JsonException or InvalidOperationException or ArgumentException)
        {
            return null;
        }
    }

    private static bool WriteReference(JsonElement element, StringBuilder text, bool sortByCodePoint, bool keepNumberText, bool upperCaseEscapes)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                var members = element.EnumerateObject().Select(member => (member.Name, member.Value)).ToList();
                members.Sort((left, right) => sortByCodePoint
                    ? Utf8.GetBytes(left.Name).AsSpan().SequenceCompareTo(Utf8.GetBytes(right.Name))
                    : string.CompareOrdinal(left.Name, right.Name));
                text.Append('{');
                for (var index = 0; index < members.Count; index++)
                {
                    text.Append(index == 0 ? string.Empty : ",");
                    WriteReferenceString(members[index].Name, text, upperCaseEscapes);
                    text.Append(':');
                    if (!WriteReference(members[index].Value, text, sortByCodePoint, keepNumberText, upperCaseEscapes))
                    {
                        return false;
                    }
                }

                text.Append('}');
                return true;
            case JsonValueKind.Array:
                text.Append('[');
                var first = true;
                foreach (var item in element.EnumerateArray())
                {
                    text.Append(first ? string.Empty : ",");
                    first = false;
                    if (!WriteReference(item, text, sortByCodePoint, keepNumberText, upperCaseEscapes))
                    {
                        return false;
                    }
                }

                text.Append(']');
                return true;
            case JsonValueKind.String:
                WriteReferenceString(element.GetString()!, text, upperCaseEscapes);
                return true;
            case JsonValueKind.Number:
                var value = double.Parse(element.GetRawText(), NumberStyles.Float, CultureInfo.InvariantCulture);
                if (keepNumberText || double.IsInfinity(value))
                {
                    text.Append(element.GetRawText());
                    return keepNumberText;
                }

                text.Append(EcmaScript(value));
                return true;
            default:
                text.Append(element.GetRawText());
                return true;
        }
    }

    private static void WriteReferenceString(string value, StringBuilder text, bool upperCaseEscapes)
    {
        text.Append('"');
        foreach (var character in value)
        {
            text.Append(character switch
            {
                '"' => "\\\"",
                '\\' => "\\\\",
                '\b' => "\\b",
                '\t' => "\\t",
                '\n' => "\\n",
                '\f' => "\\f",
                '\r' => "\\r",
                < ' ' => "\\u" + ((int)character).ToString(upperCaseEscapes ? "X4" : "x4", CultureInfo.InvariantCulture),
                _ => character.ToString(),
            });
        }

        text.Append('"');
    }

    /// <summary>
    /// Writes a finite double as ECMAScript does: the shortest decimal that parses back to the same double, with
    /// the decimal point where ECMAScript puts it.
    /// </summary>
    /// <remarks>
    /// The digits come from a search and not from the round-trip format of the runtime. For each count of digits,
    /// from 1 to 17, the runtime writes the nearest decimal, and that decimal or one of its two neighbours is the
    /// answer when it parses back to the same double. A neighbour is needed at a power of two, where the lower
    /// double is nearer than the upper one. The round-trip format of the .NET 10 runtime is one digit short for
    /// some of these values, so it cannot be the expected value here.
    /// </remarks>
    private static string EcmaScript(double value)
    {
        if (value == 0)
        {
            return "0";
        }

        var magnitude = Math.Abs(value);
        var sign = value < 0 ? "-" : string.Empty;
        for (var precision = 1; precision <= 17; precision++)
        {
            var nearest = magnitude.ToString("E" + (precision - 1).ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);
            var mark = nearest.IndexOf('E', StringComparison.Ordinal);
            var whole = long.Parse(nearest[..mark].Replace(".", string.Empty, StringComparison.Ordinal), CultureInfo.InvariantCulture);
            var power = int.Parse(nearest[(mark + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture) - (precision - 1);
            foreach (var candidate in new[] { whole, whole + 1, whole - 1 })
            {
                var digits = candidate.ToString(CultureInfo.InvariantCulture);
                var text = digits + "E" + power.ToString(CultureInfo.InvariantCulture);
                if (candidate > 0 && double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture) == magnitude)
                {
                    return sign + Place(digits.TrimEnd('0'), digits.Length + power);
                }
            }
        }

        throw new InvalidOperationException("No decimal of 17 digits parses back to " + value.ToString("G17", CultureInfo.InvariantCulture));
    }

    /// <summary>Places the decimal point as ECMAScript does. The digits stand for <c>0.digits * 10^point</c>.</summary>
    private static string Place(string digits, int point)
    {
        if (digits.Length <= point && point <= 21)
        {
            return digits + new string('0', point - digits.Length);
        }

        if (point is > 0 and <= 21)
        {
            return digits[..point] + "." + digits[point..];
        }

        if (point is > -6 and <= 0)
        {
            return "0." + new string('0', -point) + digits;
        }

        var exponent = point - 1;
        return digits[..1] + (digits.Length > 1 ? "." + digits[1..] : string.Empty)
            + (exponent < 0 ? "e-" : "e+") + Math.Abs(exponent).ToString(CultureInfo.InvariantCulture);
    }

    private static string NextNumber(Random random, int index)
    {
        switch (index % 5)
        {
            case 0:
                return NextFinite(random).ToString("R", CultureInfo.InvariantCulture);
            case 1:
                return NextFinite(random).ToString("G17", CultureInfo.InvariantCulture);
            case 2:
                return NextFinite(random).ToString("E30", CultureInfo.InvariantCulture);
            case 3:
                var digits = new StringBuilder(random.Next(2) == 0 ? "-" : string.Empty);
                digits.Append(random.Next(5) == 0 ? "0" : random.Next(1, 10).ToString(CultureInfo.InvariantCulture) + NextDigits(random, random.Next(0, 20)));
                var fraction = random.Next(0, 26);
                digits.Append(fraction == 0 ? string.Empty : "." + NextDigits(random, fraction));
                return digits.Append('e').Append(random.Next(-345, 331).ToString(CultureInfo.InvariantCulture)).ToString();
            default:
                var halfway = Halfway(NextFinite(random));
                return random.Next(2) == 0 ? halfway : halfway + (halfway.Contains('.', StringComparison.Ordinal) ? "1" : ".00000000000000000001");
        }
    }

    private static string NextDigits(Random random, int count)
    {
        var digits = new char[count];
        for (var index = 0; index < count; index++)
        {
            digits[index] = (char)('0' + random.Next(10));
        }

        return new string(digits);
    }

    /// <summary>
    /// Gives a random finite double. One in eight is a power of two, where the lower double is nearer than the
    /// upper one, and one in eight is subnormal.
    /// </summary>
    private static double NextFinite(Random random)
    {
        while (true)
        {
            var bits = random.NextInt64() ^ ((long)random.Next(2) << 63);
            bits = random.Next(8) switch
            {
                0 => bits & ~0xFFFFFFFFFFFFFL,
                1 => bits & unchecked((long)0x800FFFFFFFFFFFFF),
                _ => bits,
            };
            var value = BitConverter.Int64BitsToDouble(bits);
            if (double.IsFinite(value))
            {
                return value;
            }
        }
    }

    /// <summary>Writes the exact decimal of the point halfway between a double and the next double away from zero.</summary>
    private static string Halfway(double value)
    {
        var bits = BitConverter.DoubleToInt64Bits(value);
        var biased = (int)((bits >> 52) & 0x7FF);
        var fraction = bits & 0xFFFFFFFFFFFFFL;
        var mantissa = biased == 0 ? fraction : fraction | (1L << 52);
        var exponent = (biased == 0 ? -1074 : biased - 1075) - 1;
        var odd = (new BigInteger(mantissa) << 1) + BigInteger.One;
        var sign = bits < 0 ? "-" : string.Empty;
        if (exponent >= 0)
        {
            return sign + (odd << exponent).ToString(CultureInfo.InvariantCulture);
        }

        var places = -exponent;
        var scaled = (odd * BigInteger.Pow(5, places)).ToString(CultureInfo.InvariantCulture).PadLeft(places + 1, '0');
        return sign + scaled[..^places] + "." + scaled[^places..];
    }

    private static CanonicalJsonVector Ieee(string name, ulong bits, string canonical) => new(
        "rfc8785-appendix-b-" + name,
        Encoding.ASCII.GetBytes(BitConverter.Int64BitsToDouble(unchecked((long)bits)).ToString("G17", CultureInfo.InvariantCulture)),
        Encoding.ASCII.GetBytes(canonical));

    private static CanonicalJsonVector Text(string name, string input, string canonical) => new(name, Utf8.GetBytes(input), Utf8.GetBytes(canonical));

    private static CanonicalJsonVector Refused(string name, string input) => new(name, Utf8.GetBytes(input), null);

    private static string Show(byte[] bytes) => bytes.Length > 200 ? Convert.ToHexString(bytes.AsSpan(0, 200)) + "..." : "'" + Encoding.UTF8.GetString(bytes) + "' (" + Convert.ToHexString(bytes) + ")";
}
