// -----------------------------------------------------------------------
// <copyright file="PortableInputCheck.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Text;
using System.Text.Json;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Portable;

/// <summary>Why an application input is refused at ingestion.</summary>
internal enum PortableInputFaultKind
{
    /// <summary>The input is larger than its limit.</summary>
    Size,

    /// <summary>The input is not one JSON value in valid UTF-8, or it is nested too deep.</summary>
    Syntax,

    /// <summary>An object has a member name twice.</summary>
    Duplicate,

    /// <summary>A string or a member name has the character U+0000, which PostgreSQL text cannot store.</summary>
    Nul,

    /// <summary>A number has an exponent. The contract has one form for each number, and it has no exponent.</summary>
    Exponent,

    /// <summary>The input does not fit its pinned schema.</summary>
    Schema,
}

/// <summary>The first fault of an application input.</summary>
/// <param name="kind">The reason.</param>
/// <param name="pointer">The JSON pointer of the value at fault.</param>
internal sealed class PortableInputFault(PortableInputFaultKind kind, string pointer)
{
    /// <summary>Gets the reason.</summary>
    public PortableInputFaultKind Kind { get; } = kind;

    /// <summary>Gets the JSON pointer of the value at fault.</summary>
    public string Pointer { get; } = pointer;

    /// <inheritdoc />
    public override string ToString() => $"{this.Kind} {this.Pointer}";
}

/// <summary>
/// The check of an application input at ingestion: a start input, a job result, a signal payload or a schema adapter
/// payload (DR-15, "Result checks"). It reads the UTF-8 bytes once. In that one pass it checks the size, refuses a
/// repeated member name, the character U+0000 and a number with an exponent, and checks the value against its pinned
/// schema: types, nullability, required and closed members, enum values, lengths, item counts, integer bounds and the
/// string forms of decimals, integers, durations and instants.
/// </summary>
/// <remarks>
/// A length of a string counts Unicode scalar values, as JSON Schema does. An integer that is a JSON number is in the
/// range of plus or minus 2^53 - 1, and a number with a zero fraction, such as <c>1.0</c>, is an integer, as JSON Schema
/// and Zod read it. Without a schema, the check still refuses each of the four faults that need none.
/// </remarks>
internal static class PortableInputCheck
{
    private const int MaximumDepth = 64;

    private static readonly JsonReaderOptions Options = new() { MaxDepth = MaximumDepth };

    /// <summary>Checks an input.</summary>
    /// <param name="utf8">The UTF-8 bytes of the input.</param>
    /// <param name="shape">The pinned schema, or null when the input has no schema.</param>
    /// <param name="maximumBytes">The largest input in bytes.</param>
    /// <returns>The first fault in document order, or null when the input is accepted.</returns>
    public static PortableInputFault? Check(ReadOnlySpan<byte> utf8, PortableShape? shape, long maximumBytes = PortableLimits.MaximumInputBytes)
    {
        if (utf8.Length > maximumBytes)
        {
            return new PortableInputFault(PortableInputFaultKind.Size, string.Empty);
        }

        var pass = new Pass();
        try
        {
            return pass.Run(utf8, shape);
        }
        catch (JsonException)
        {
            return new PortableInputFault(PortableInputFaultKind.Syntax, pass.Pointer());
        }
        catch (InvalidOperationException)
        {
            return new PortableInputFault(PortableInputFaultKind.Syntax, pass.Pointer());
        }
    }

    private static int ScalarCount(string text)
    {
        int count = 0;
        for (int index = 0; index < text.Length; index++)
        {
            if (!char.IsHighSurrogate(text[index]) || index + 1 >= text.Length || !char.IsLowSurrogate(text[index + 1]))
            {
                count++;
            }
            else
            {
                count++;
                index++;
            }
        }

        return count;
    }

    private static bool InForm(ReadOnlySpan<byte> text, PortableStringFormat format) => format switch
    {
        PortableStringFormat.Decimal => PortableText.TryReadDecimal(text, out _),
        PortableStringFormat.Integer => PortableText.TryReadInteger(text, out _),
        PortableStringFormat.Duration => PortableText.TryReadDuration(text, out _),
        PortableStringFormat.Instant => PortableText.TryReadInstant(text, out _),
        _ => true,
    };

    /// <summary>One open object or array of the pass.</summary>
    private sealed class Level
    {
        public PortableShape? Shape { get; set; }

        public bool IsObject { get; set; }

        public HashSet<string> Names { get; } = new(StringComparer.Ordinal);

        public string? Member { get; set; }

        public int Count { get; set; }
    }

    /// <summary>The state of one pass: the open levels and the place of the current value.</summary>
    private sealed class Pass
    {
        private readonly List<Level> levels = [];
        private int depth;

        public string Pointer()
        {
            var builder = new StringBuilder();
            for (int index = 0; index < this.depth; index++)
            {
                var level = this.levels[index];
                builder.Append('/');
                if (level.IsObject)
                {
                    builder.Append((level.Member ?? string.Empty).Replace("~", "~0", StringComparison.Ordinal).Replace("/", "~1", StringComparison.Ordinal));
                }
                else
                {
                    builder.Append(Math.Max(0, level.Count - 1).ToString(CultureInfo.InvariantCulture));
                }
            }

            return builder.ToString();
        }

        public PortableInputFault? Run(ReadOnlySpan<byte> utf8, PortableShape? root)
        {
            var reader = new Utf8JsonReader(utf8, Options);
            while (reader.Read())
            {
                PortableShape? shape;
                switch (reader.TokenType)
                {
                    case JsonTokenType.PropertyName:
                        var level = this.levels[this.depth - 1];
                        var name = reader.GetString()!;
                        level.Member = name;
                        if (name.Contains('\0', StringComparison.Ordinal))
                        {
                            return this.Fault(PortableInputFaultKind.Nul);
                        }

                        if (!level.Names.Add(name))
                        {
                            return this.Fault(PortableInputFaultKind.Duplicate);
                        }

                        if (level.Shape is { Type: PortableShapeType.Object, Closed: true } closed && closed.Member(name) is null)
                        {
                            return this.Fault(PortableInputFaultKind.Schema);
                        }

                        continue;
                    case JsonTokenType.EndObject:
                        var ended = this.levels[--this.depth];
                        if (!HasAllRequiredMembers(ended))
                        {
                            return this.Fault(PortableInputFaultKind.Schema);
                        }

                        continue;
                    case JsonTokenType.EndArray:
                        var array = this.levels[--this.depth];
                        if (array.Shape?.MinimumLength is { } fewest && array.Count < fewest)
                        {
                            return this.Fault(PortableInputFaultKind.Schema);
                        }

                        continue;
                }

                shape = this.depth == 0 ? root : this.Next();
                if (this.depth > 0 && !this.levels[this.depth - 1].IsObject && this.levels[this.depth - 1].Shape?.MaximumLength is { } most
                    && this.levels[this.depth - 1].Count > most)
                {
                    return this.Fault(PortableInputFaultKind.Schema);
                }

                if (this.Value(ref reader, shape) is { } fault)
                {
                    return this.Fault(fault);
                }
            }

            return null;
        }

        private static bool HasAllRequiredMembers(Level ended)
        {
            if (ended.Shape?.Required is not { } required)
            {
                return true;
            }

            foreach (var member in required)
            {
                if (!ended.Names.Contains(member))
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>Gives the schema of the value that starts now, and counts it in its array.</summary>
        private PortableShape? Next()
        {
            var parent = this.levels[this.depth - 1];
            if (parent.IsObject)
            {
                return parent.Shape?.Member(parent.Member!);
            }

            parent.Count++;
            return parent.Shape?.Items;
        }

        private PortableInputFault Fault(PortableInputFaultKind kind) => new(kind, this.Pointer());

        private void Open(PortableShape? shape, bool isObject)
        {
            if (this.depth == this.levels.Count)
            {
                this.levels.Add(new Level());
            }

            var level = this.levels[this.depth++];
            level.Shape = shape;
            level.IsObject = isObject;
            level.Names.Clear();
            level.Member = null;
            level.Count = 0;
        }

        /// <summary>Checks one value token against its schema, and opens an object or an array.</summary>
        private PortableInputFaultKind? Value(ref Utf8JsonReader reader, PortableShape? shape)
        {
            var type = shape?.Type ?? PortableShapeType.Any;
            switch (reader.TokenType)
            {
                case JsonTokenType.Null:
                    return type == PortableShapeType.Any || shape!.Nullable ? null : PortableInputFaultKind.Schema;
                case JsonTokenType.True or JsonTokenType.False:
                    return type is PortableShapeType.Any or PortableShapeType.Boolean ? null : PortableInputFaultKind.Schema;
                case JsonTokenType.Number:
                    return Number(reader.ValueSpan, shape, type);
                case JsonTokenType.String:
                    return Text(ref reader, shape, type);
                case JsonTokenType.StartObject:
                    if (type is not (PortableShapeType.Any or PortableShapeType.Object))
                    {
                        return PortableInputFaultKind.Schema;
                    }

                    this.Open(shape, isObject: true);
                    return null;
                default:
                    if (type is not (PortableShapeType.Any or PortableShapeType.Array))
                    {
                        return PortableInputFaultKind.Schema;
                    }

                    this.Open(shape, isObject: false);
                    return null;
            }
        }

        private static PortableInputFaultKind? Number(ReadOnlySpan<byte> token, PortableShape? shape, PortableShapeType type)
        {
            if (token.IndexOfAny((byte)'e', (byte)'E') >= 0)
            {
                return PortableInputFaultKind.Exponent;
            }

            if (type is not (PortableShapeType.Any or PortableShapeType.Number or PortableShapeType.Integer))
            {
                return PortableInputFaultKind.Schema;
            }

            if (!PortableText.TryReadNumber(token, out var value))
            {
                return PortableInputFaultKind.Schema;
            }

            if (type != PortableShapeType.Integer)
            {
                return null;
            }

            if (value.Kind != PortableValueKind.Integer || value.IsBig
                || value.Small < -PortableText.MaximumSafeInteger || value.Small > PortableText.MaximumSafeInteger)
            {
                return PortableInputFaultKind.Schema;
            }

            long number = (long)value.Small;
            return (shape!.Minimum is { } least && number < least) || (shape.Maximum is { } most && number > most)
                ? PortableInputFaultKind.Schema
                : null;
        }

        private static PortableInputFaultKind? Text(ref Utf8JsonReader reader, PortableShape? shape, PortableShapeType type)
        {
            string? decoded = null;
            if (reader.ValueIsEscaped)
            {
                decoded = reader.GetString()!;
                if (decoded.Contains('\0', StringComparison.Ordinal))
                {
                    return PortableInputFaultKind.Nul;
                }
            }
            else if (!System.Text.Unicode.Utf8.IsValid(reader.ValueSpan))
            {
                return PortableInputFaultKind.Syntax;
            }

            if (type == PortableShapeType.Any)
            {
                return null;
            }

            if (type != PortableShapeType.String)
            {
                return PortableInputFaultKind.Schema;
            }

            if (shape!.Format != PortableStringFormat.None
                && !InForm(decoded is null ? reader.ValueSpan : Encoding.UTF8.GetBytes(decoded), shape.Format))
            {
                return PortableInputFaultKind.Schema;
            }

            if (shape.Values is null && shape.MinimumLength is null && shape.MaximumLength is null)
            {
                return null;
            }

            decoded ??= reader.GetString()!;
            if (shape.Values is { } values && !values.Contains(decoded))
            {
                return PortableInputFaultKind.Schema;
            }

            int length = ScalarCount(decoded);
            return (shape.MinimumLength is { } fewest && length < fewest) || (shape.MaximumLength is { } most && length > most)
                ? PortableInputFaultKind.Schema
                : null;
        }
    }
}
