// =============================================================================
// <copyright file="JsonReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace Bifrost.Analyzers.Configuration;

/// <summary>
/// A strict reader for the small JSON files the analyzer consumes. The analyzer runs in
/// the compiler on netstandard2.0 and must load without dependencies, so it reads JSON
/// itself instead of shipping a serializer beside it, which could fail to load (CS8032).
/// </summary>
/// <remarks>
/// Objects become <see cref="Dictionary{TKey, TValue}"/> with ordinal keys, arrays become
/// <see cref="List{T}"/>, strings stay strings, numbers become <see cref="double"/>, and
/// literals become <see cref="bool"/> or <see langword="null"/>. A duplicate key, a
/// trailing comma or trailing content is a <see cref="FormatException"/>.
/// </remarks>
internal sealed class JsonReader
{
    private readonly string text;
    private int position;

    private JsonReader(string text)
    {
        this.text = text;
    }

    /// <summary>Parses one JSON document.</summary>
    /// <param name="text">The document text.</param>
    /// <returns>The value of the document.</returns>
    /// <exception cref="FormatException">The text is not one well-formed JSON value.</exception>
    public static object? Parse(string text)
    {
        var reader = new JsonReader(text);
        var value = reader.ReadValue();
        reader.SkipWhitespace();
        if (reader.position != text.Length)
        {
            throw reader.Error("unexpected content after the document");
        }

        return value;
    }

    private object? ReadValue()
    {
        this.SkipWhitespace();
        if (this.position >= this.text.Length)
        {
            throw this.Error("unexpected end of document");
        }

        var current = this.text[this.position];
        switch (current)
        {
            case '{':
                return this.ReadObject();
            case '[':
                return this.ReadArray();
            case '"':
                return this.ReadString();
            case 't':
                this.Expect("true");
                return true;
            case 'f':
                this.Expect("false");
                return false;
            case 'n':
                this.Expect("null");
                return null;
            default:
                return this.ReadNumber();
        }
    }

    private Dictionary<string, object?> ReadObject()
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        this.position++;
        this.SkipWhitespace();
        if (this.TryConsume('}'))
        {
            return result;
        }

        while (true)
        {
            this.SkipWhitespace();
            if (this.position >= this.text.Length || this.text[this.position] != '"')
            {
                throw this.Error("expected a property name");
            }

            var key = this.ReadString();
            if (result.ContainsKey(key))
            {
                throw this.Error("duplicate property '" + key + "'");
            }

            this.SkipWhitespace();
            if (!this.TryConsume(':'))
            {
                throw this.Error("expected ':'");
            }

            result.Add(key, this.ReadValue());
            this.SkipWhitespace();
            if (this.TryConsume('}'))
            {
                return result;
            }

            if (!this.TryConsume(','))
            {
                throw this.Error("expected ',' or '}'");
            }
        }
    }

    private List<object?> ReadArray()
    {
        var result = new List<object?>();
        this.position++;
        this.SkipWhitespace();
        if (this.TryConsume(']'))
        {
            return result;
        }

        while (true)
        {
            result.Add(this.ReadValue());
            this.SkipWhitespace();
            if (this.TryConsume(']'))
            {
                return result;
            }

            if (!this.TryConsume(','))
            {
                throw this.Error("expected ',' or ']'");
            }
        }
    }

    private string ReadString()
    {
        this.position++;
        var builder = new StringBuilder();
        while (this.position < this.text.Length)
        {
            var current = this.text[this.position++];
            if (current == '"')
            {
                return builder.ToString();
            }

            if (current != '\\')
            {
                if (current < ' ')
                {
                    throw this.Error("control character in a string");
                }

                builder.Append(current);
                continue;
            }

            if (this.position >= this.text.Length)
            {
                break;
            }

            var escape = this.text[this.position++];
            switch (escape)
            {
                case '"':
                case '\\':
                case '/':
                    builder.Append(escape);
                    break;
                case 'b':
                    builder.Append('\b');
                    break;
                case 'f':
                    builder.Append('\f');
                    break;
                case 'n':
                    builder.Append('\n');
                    break;
                case 'r':
                    builder.Append('\r');
                    break;
                case 't':
                    builder.Append('\t');
                    break;
                case 'u':
                    builder.Append(this.ReadUnicodeEscape());
                    break;
                default:
                    throw this.Error("invalid escape '\\" + escape + "'");
            }
        }

        throw this.Error("unterminated string");
    }

    private char ReadUnicodeEscape()
    {
        if (this.position + 4 > this.text.Length
            || !int.TryParse(this.text.Substring(this.position, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var code))
        {
            throw this.Error("invalid unicode escape");
        }

        this.position += 4;
        return (char)code;
    }

    private double ReadNumber()
    {
        var start = this.position;
        while (this.position < this.text.Length && "+-0123456789.eE".IndexOf(this.text[this.position]) >= 0)
        {
            this.position++;
        }

        var number = this.text.Substring(start, this.position - start);
        if (number.Length == 0 || !double.TryParse(number, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed))
        {
            throw this.Error("unexpected character");
        }

        return parsed;
    }

    private void Expect(string literal)
    {
        if (string.CompareOrdinal(this.text, this.position, literal, 0, literal.Length) != 0)
        {
            throw this.Error("expected '" + literal + "'");
        }

        this.position += literal.Length;
    }

    private bool TryConsume(char expected)
    {
        if (this.position < this.text.Length && this.text[this.position] == expected)
        {
            this.position++;
            return true;
        }

        return false;
    }

    private void SkipWhitespace()
    {
        while (this.position < this.text.Length && char.IsWhiteSpace(this.text[this.position]))
        {
            this.position++;
        }
    }

    private FormatException Error(string message) =>
        new(message + " at offset " + this.position.ToString(CultureInfo.InvariantCulture));
}
