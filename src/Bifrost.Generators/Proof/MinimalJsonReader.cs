// -----------------------------------------------------------------------
// <copyright file="MinimalJsonReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;

namespace Bifrost.Generators.Proof;

// =============================================================================
// DR-12 (#100) — vendored, dependency-free JSON reader for the import front-end.
//
// Bifrost.Generators is an isolated netstandard2.0 analyzer with ZERO analyzer
// package dependencies: it cannot use System.Text.Json (net-current) nor take a
// Newtonsoft.Json package reference. This is a small, self-contained
// recursive-descent JSON parser producing a generic node tree
// (<see cref="JsonValue"/>), plus a binder (<see cref="WireWorkflowReader"/>)
// that maps that tree onto the hand-authored wire-DTO twins in WireDtos.cs.
//
// It is intentionally minimal: it parses the JSON grammar (RFC 8259 objects,
// arrays, strings with escapes, numbers, booleans, null) and binds the
// WorkflowDefinitionV1 shape. Semantic validation (schema conformance, moniker
// resolution, DR-14 rejection) is the bridge's job, not the reader's — malformed
// syntax surfaces as a <see cref="JsonParseException"/> the bridge turns into a
// stable build diagnostic (never a generator crash).
// =============================================================================

/// <summary>The kind of a parsed JSON node.</summary>
internal enum JsonKind
{
    /// <summary>A JSON object (<c>{ ... }</c>).</summary>
    Object,

    /// <summary>A JSON array (<c>[ ... ]</c>).</summary>
    Array,

    /// <summary>A JSON string.</summary>
    String,

    /// <summary>A JSON number.</summary>
    Number,

    /// <summary>A JSON boolean.</summary>
    Boolean,

    /// <summary>A JSON <c>null</c>.</summary>
    Null,
}

/// <summary>
/// Thrown when the input is not well-formed JSON. The import bridge catches this
/// and reports a stable build diagnostic rather than letting the generator crash.
/// </summary>
[Serializable]
internal sealed class JsonParseException : Exception
{
    /// <summary>Initializes a new instance of the <see cref="JsonParseException"/> class.</summary>
    /// <param name="message">The parse-failure message.</param>
    public JsonParseException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// A parsed JSON node. Immutable; produced by <see cref="MinimalJsonReader.Parse"/>.
/// </summary>
internal sealed class JsonValue
{
    private static readonly IReadOnlyDictionary<string, JsonValue> EmptyMembers =
        new Dictionary<string, JsonValue>(0);

    private static readonly IReadOnlyList<JsonValue> EmptyItems = new List<JsonValue>(0);

    private static readonly JsonValue NullSingleton = new JsonValue(JsonKind.Null);
    private static readonly JsonValue TrueSingleton = new JsonValue(JsonKind.Boolean, boolean: true);
    private static readonly JsonValue FalseSingleton = new JsonValue(JsonKind.Boolean, boolean: false);
    private static readonly JsonValue EmptyObjectSingleton = new JsonValue(JsonKind.Object);
    private static readonly JsonValue EmptyArraySingleton = new JsonValue(JsonKind.Array);

    private readonly Dictionary<string, JsonValue>? _members;
    private readonly List<JsonValue>? _items;
    private readonly string? _text;
    private readonly bool _boolean;

    private JsonValue(
        JsonKind kind,
        Dictionary<string, JsonValue>? members = null,
        List<JsonValue>? items = null,
        string? text = null,
        bool boolean = false)
    {
        this.Kind = kind;
        this._members = members;
        this._items = items;
        this._text = text;
        this._boolean = boolean;
    }

    /// <summary>Gets the kind of this node.</summary>
    public JsonKind Kind { get; }

    /// <summary>Gets the object members (empty when this node is not an object).</summary>
    public IReadOnlyDictionary<string, JsonValue> Members => this._members ?? EmptyMembers;

    /// <summary>Gets the array items (empty when this node is not an array).</summary>
    public IReadOnlyList<JsonValue> Items => this._items ?? EmptyItems;

    /// <summary>Creates an object node.</summary>
    /// <param name="members">The object members.</param>
    /// <returns>An object <see cref="JsonValue"/>.</returns>
    public static JsonValue NewObject(Dictionary<string, JsonValue> members) =>
        new JsonValue(JsonKind.Object, members: members);

    /// <summary>Creates an array node.</summary>
    /// <param name="items">The array items.</param>
    /// <returns>An array <see cref="JsonValue"/>.</returns>
    public static JsonValue NewArray(List<JsonValue> items) =>
        new JsonValue(JsonKind.Array, items: items);

    /// <summary>Creates a string node.</summary>
    /// <param name="value">The string value.</param>
    /// <returns>A string <see cref="JsonValue"/>.</returns>
    public static JsonValue NewString(string value) =>
        new JsonValue(JsonKind.String, text: value);

    /// <summary>Creates a number node from its raw lexeme.</summary>
    /// <param name="raw">The raw number lexeme.</param>
    /// <returns>A number <see cref="JsonValue"/>.</returns>
    public static JsonValue NewNumber(string raw) =>
        new JsonValue(JsonKind.Number, text: raw);

    /// <summary>Creates a boolean node.</summary>
    /// <param name="value">The boolean value.</param>
    /// <returns>A boolean <see cref="JsonValue"/>.</returns>
    public static JsonValue NewBoolean(bool value) =>
        value ? TrueSingleton : FalseSingleton;

    /// <summary>Creates a null node.</summary>
    /// <returns>A null <see cref="JsonValue"/>.</returns>
    public static JsonValue NewNull() => NullSingleton;

    /// <summary>Gets the shared empty object node.</summary>
    /// <returns>An empty object <see cref="JsonValue"/>.</returns>
    public static JsonValue EmptyObject() => EmptyObjectSingleton;

    /// <summary>Gets the shared empty array node.</summary>
    /// <returns>An empty array <see cref="JsonValue"/>.</returns>
    public static JsonValue EmptyArray() => EmptyArraySingleton;

    /// <summary>Attempts to get a member of an object node.</summary>
    /// <param name="name">The member name.</param>
    /// <param name="value">The member value, when present.</param>
    /// <returns><see langword="true"/> when the member exists.</returns>
    public bool TryGetMember(string name, out JsonValue value)
    {
        if (this._members is not null && this._members.TryGetValue(name, out var found))
        {
            value = found;
            return true;
        }

        value = NullSingleton;
        return false;
    }

    /// <summary>Gets the string payload, or <see langword="null"/> when this node is not a string.</summary>
    /// <returns>The string value or <see langword="null"/>.</returns>
    public string? AsStringOrNull() => this.Kind == JsonKind.String ? this._text : null;

    /// <summary>Gets the boolean payload, or <see langword="null"/> when this node is not a boolean.</summary>
    /// <returns>The boolean value or <see langword="null"/>.</returns>
    public bool? AsBoolOrNull() => this.Kind == JsonKind.Boolean ? this._boolean : (bool?)null;

    // An integer lexeme outside int range fails CLOSED (returns null) rather than silently
    // wrapping via unchecked truncation (e.g. 4000000000 -> -294967296), which would corrupt a
    // maxAttempts / maxIterations / maxForks slot into a nonsensical value.
    //
    // Tolerate a fractional/exponential lexeme in an integer slot (e.g. "5.0"), but still fail
    // closed when the value is outside int range instead of wrapping.

    /// <summary>Gets the value as an <see cref="int"/>, or <see langword="null"/> when this node is not a number.</summary>
    /// <returns>The integer value or <see langword="null"/>.</returns>
    public int? AsIntOrNull()
    {
        if (this.Kind != JsonKind.Number || this._text is null)
        {
            return null;
        }

        if (int.TryParse(this._text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var i))
        {
            return i;
        }

        if (long.TryParse(this._text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l))
        {
            return l >= int.MinValue && l <= int.MaxValue ? (int)l : (int?)null;
        }

        if (double.TryParse(this._text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d))
        {
            return d >= int.MinValue && d <= int.MaxValue ? (int)d : (int?)null;
        }

        return null;
    }

    /// <summary>Gets the value as a <see cref="double"/>, or <see langword="null"/> when this node is not a number.</summary>
    /// <returns>The double value or <see langword="null"/>.</returns>
    public double? AsDoubleOrNull()
    {
        if (this.Kind != JsonKind.Number || this._text is null)
        {
            return null;
        }

        return double.TryParse(this._text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)
            ? d
            : (double?)null;
    }
}

/// <summary>
/// A minimal, dependency-free JSON parser (RFC 8259) producing a
/// <see cref="JsonValue"/> tree. No System.Text.Json, no Newtonsoft — the isolated
/// netstandard2.0 analyzer carries zero package dependencies.
/// </summary>
internal static class MinimalJsonReader
{
    /// <summary>
    /// The maximum object/array nesting depth the parser will descend before rejecting the input.
    /// The recursive-descent parser recurses once per nested container, so an unbounded input (e.g.
    /// thousands of <c>[</c>) would otherwise overflow the CLR stack with an UNCATCHABLE
    /// <see cref="StackOverflowException"/>, crashing the whole generator/IDE host — defeating the
    /// file's own "never a generator crash" contract. Exceeding this bound throws a CATCHABLE
    /// <see cref="JsonParseException"/> instead, which the import front-end turns into a stable build
    /// diagnostic. A well-formed workflow document nests only a handful of levels, so a bound this
    /// generous never rejects a legitimate import while still fitting comfortably within the stack.
    /// </summary>
    private const int MaxDepth = 128;

    /// <summary>Parses a JSON document into a <see cref="JsonValue"/> tree.</summary>
    /// <param name="text">The JSON text.</param>
    /// <returns>The parsed root node.</returns>
    /// <exception cref="ArgumentNullException">When <paramref name="text"/> is null.</exception>
    /// <exception cref="JsonParseException">When the text is not well-formed JSON or nests beyond <see cref="MaxDepth"/>.</exception>
    public static JsonValue Parse(string text)
    {
        if (text is null)
        {
            throw new ArgumentNullException(nameof(text));
        }

        var cursor = new Cursor(text);
        cursor.SkipWhitespace();
        var value = ParseValue(ref cursor, depth: 1);
        cursor.SkipWhitespace();
        if (!cursor.AtEnd)
        {
            throw cursor.Error("unexpected trailing content after the JSON value");
        }

        return value;
    }

    // Depth guard (never a generator crash): each nested object/array recurses through this
    // method once, so bounding the depth here bounds the recursion — turning a would-be
    // StackOverflowException (uncatchable) into a catchable JsonParseException.
    private static JsonValue ParseValue(ref Cursor cursor, int depth)
    {
        if (depth > MaxDepth)
        {
            throw cursor.Error($"maximum nesting depth of {MaxDepth} exceeded");
        }

        if (cursor.AtEnd)
        {
            throw cursor.Error("unexpected end of input");
        }

        var c = cursor.Peek();
        switch (c)
        {
            case '{':
                return ParseObject(ref cursor, depth);
            case '[':
                return ParseArray(ref cursor, depth);
            case '"':
                return JsonValue.NewString(ParseString(ref cursor));
            case 't':
            case 'f':
                return ParseBoolean(ref cursor);
            case 'n':
                cursor.Expect("null");
                return JsonValue.NewNull();
            default:
                if (c == '-' || (c >= '0' && c <= '9'))
                {
                    return ParseNumber(ref cursor);
                }

                throw cursor.Error($"unexpected character '{c}'");
        }
    }

    // consume '{'
    //
    // last-writer-wins on duplicate keys
    private static JsonValue ParseObject(ref Cursor cursor, int depth)
    {
        cursor.Advance();
        cursor.SkipWhitespace();
        if (cursor.TryConsume('}'))
        {
            return JsonValue.EmptyObject();
        }

        var members = new Dictionary<string, JsonValue>(8, StringComparer.Ordinal);
        while (true)
        {
            cursor.SkipWhitespace();
            if (cursor.AtEnd || cursor.Peek() != '"')
            {
                throw cursor.Error("expected a string property name");
            }

            var name = ParseString(ref cursor);
            cursor.SkipWhitespace();
            if (!cursor.TryConsume(':'))
            {
                throw cursor.Error("expected ':' after property name");
            }

            cursor.SkipWhitespace();
            members[name] = ParseValue(ref cursor, depth + 1);
            cursor.SkipWhitespace();

            if (cursor.TryConsume(','))
            {
                continue;
            }

            if (cursor.TryConsume('}'))
            {
                break;
            }

            throw cursor.Error("expected ',' or '}' in object");
        }

        return JsonValue.NewObject(members);
    }

    // consume '['
    private static JsonValue ParseArray(ref Cursor cursor, int depth)
    {
        cursor.Advance();
        cursor.SkipWhitespace();
        if (cursor.TryConsume(']'))
        {
            return JsonValue.EmptyArray();
        }

        var items = new List<JsonValue>(4);
        while (true)
        {
            cursor.SkipWhitespace();
            items.Add(ParseValue(ref cursor, depth + 1));
            cursor.SkipWhitespace();

            if (cursor.TryConsume(','))
            {
                continue;
            }

            if (cursor.TryConsume(']'))
            {
                break;
            }

            throw cursor.Error("expected ',' or ']' in array");
        }

        return JsonValue.NewArray(items);
    }

    private static JsonValue ParseBoolean(ref Cursor cursor)
    {
        if (cursor.Peek() == 't')
        {
            cursor.Expect("true");
            return JsonValue.NewBoolean(true);
        }

        cursor.Expect("false");
        return JsonValue.NewBoolean(false);
    }

    private static JsonValue ParseNumber(ref Cursor cursor)
    {
        var start = cursor.Position;

        cursor.TryConsume('-');

        if (!ConsumeDigits(ref cursor))
        {
            throw cursor.Error("expected a digit in number");
        }

        if (cursor.TryConsume('.'))
        {
            if (!ConsumeDigits(ref cursor))
            {
                throw cursor.Error("expected a digit after '.' in number");
            }
        }

        if (!cursor.AtEnd && (cursor.Peek() == 'e' || cursor.Peek() == 'E'))
        {
            cursor.Advance();
            if (!cursor.AtEnd && (cursor.Peek() == '+' || cursor.Peek() == '-'))
            {
                cursor.Advance();
            }

            if (!ConsumeDigits(ref cursor))
            {
                throw cursor.Error("expected a digit in number exponent");
            }
        }

        return JsonValue.NewNumber(cursor.Slice(start));
    }

    private static bool ConsumeDigits(ref Cursor cursor)
    {
        var any = false;
        while (!cursor.AtEnd)
        {
            var c = cursor.Peek();
            if (c < '0' || c > '9')
            {
                break;
            }

            cursor.Advance();
            any = true;
        }

        return any;
    }

    // consume opening quote
    private static string ParseString(ref Cursor cursor)
    {
        cursor.Advance();
        var start = cursor.Position;
        StringBuilder? sb = null;
        while (true)
        {
            if (cursor.AtEnd)
            {
                throw cursor.Error("unterminated string");
            }

            var c = cursor.Next();
            if (c == '"')
            {
                return sb is null
                    ? cursor.SliceRange(start, cursor.Position - 1 - start)
                    : sb.ToString();
            }

            if (c == '\\')
            {
                sb ??= CreatePrefixedBuilder(ref cursor, start);
                sb.Append(ParseEscape(ref cursor));
                continue;
            }

            if (c < ' ')
            {
                throw cursor.Error("unescaped control character in string");
            }

            sb?.Append(c);
        }
    }

    private static StringBuilder CreatePrefixedBuilder(ref Cursor cursor, int start)
    {
        var prefixLength = cursor.Position - 1 - start;
        var builder = new StringBuilder(prefixLength + 16);
        if (prefixLength > 0)
        {
            cursor.AppendSlice(builder, start, prefixLength);
        }

        return builder;
    }

    private static char ParseEscape(ref Cursor cursor)
    {
        if (cursor.AtEnd)
        {
            throw cursor.Error("unterminated escape sequence");
        }

        var c = cursor.Next();
        switch (c)
        {
            case '"':
                return '"';
            case '\\':
                return '\\';
            case '/':
                return '/';
            case 'b':
                return '\b';
            case 'f':
                return '\f';
            case 'n':
                return '\n';
            case 'r':
                return '\r';
            case 't':
                return '\t';
            case 'u':
                return ParseUnicodeEscape(ref cursor);
            default:
                throw cursor.Error($"invalid escape '\\{c}'");
        }
    }

    private static char ParseUnicodeEscape(ref Cursor cursor)
    {
        var code = 0;
        for (var i = 0; i < 4; i++)
        {
            if (cursor.AtEnd)
            {
                throw cursor.Error("truncated \\u escape");
            }

            var c = cursor.Next();
            int digit;
            if (c >= '0' && c <= '9')
            {
                digit = c - '0';
            }
            else if (c >= 'a' && c <= 'f')
            {
                digit = (c - 'a') + 10;
            }
            else if (c >= 'A' && c <= 'F')
            {
                digit = (c - 'A') + 10;
            }
            else
            {
                throw cursor.Error($"invalid hex digit '{c}' in \\u escape");
            }

            code = (code << 4) + digit;
        }

        return (char)code;
    }

    /// <summary>A forward-only string cursor for the parser.</summary>
    private struct Cursor
    {
        private readonly string _text;
        private int _pos;

        public Cursor(string text)
        {
            this._text = text;
            this._pos = 0;
        }

        public bool AtEnd => this._pos >= this._text.Length;

        public int Position => this._pos;

        public char Peek() => this._text[this._pos];

        public char Next() => this._text[this._pos++];

        public void Advance() => this._pos++;

        public string Slice(int start) => this._text.Substring(start, this._pos - start);

        public string SliceRange(int start, int length) =>
            length == 0 ? string.Empty : this._text.Substring(start, length);

        public void AppendSlice(StringBuilder sb, int start, int length) =>
            sb.Append(this._text, start, length);

        public void SkipWhitespace()
        {
            while (this._pos < this._text.Length)
            {
                var c = this._text[this._pos];
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r')
                {
                    this._pos++;
                }
                else
                {
                    break;
                }
            }
        }

        public bool TryConsume(char c)
        {
            if (this._pos < this._text.Length && this._text[this._pos] == c)
            {
                this._pos++;
                return true;
            }

            return false;
        }

        public void Expect(string literal)
        {
            if (this._pos + literal.Length > this._text.Length
                || string.CompareOrdinal(this._text, this._pos, literal, 0, literal.Length) != 0)
            {
                throw this.Error($"expected '{literal}'");
            }

            this._pos += literal.Length;
        }

        public JsonParseException Error(string message) =>
            new JsonParseException($"{message} (at offset {this._pos})");
    }
}
