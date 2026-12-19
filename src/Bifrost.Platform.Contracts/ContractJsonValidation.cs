// =============================================================================
// <copyright file="ContractJsonValidation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace Bifrost.Contracts;

/// <summary>Shared AOT-safe guards called by generated JSON callbacks.</summary>
internal static class ContractJsonValidation
{
    internal static void RequireNotNull<T>(T? value, string propertyName)
        where T : class
    {
        if (value is null)
        {
            throw new JsonException($"Required contract property '{propertyName}' cannot be null.");
        }
    }

    // ECMAScript \s differs from .NET's whitespace set at NEL and BOM.
    internal static void RequireNonWhitespace(
        string? value,
        string propertyName,
        bool required)
    {
        if (value is null)
        {
            if (required)
            {
                throw new JsonException(
                    $"Required contract property '{propertyName}' cannot be null.");
            }

            return;
        }

        foreach (var character in value)
        {
            if (character != '\uFEFF' && (character == '\u0085' || !char.IsWhiteSpace(character)))
            {
                return;
            }
        }

        throw new JsonException(
            $"Contract property '{propertyName}' must contain at least one non-whitespace character.");
    }

    internal static void RequireEnumTypeName(
        bool isEnum,
        string? value,
        string propertyName)
    {
        if (isEnum && string.IsNullOrWhiteSpace(value))
        {
            throw new JsonException(
                $"Contract property '{propertyName}' is required and cannot be blank for an enum property.");
        }

        if (!isEnum && value is not null)
        {
            throw new JsonException(
                $"Contract property '{propertyName}' must be absent for a non-enum property.");
        }
    }

    internal static void RequireNoNullElements<T>(
        IReadOnlyList<T>? values,
        string propertyName)
        where T : class
    {
        if (values is null)
        {
            throw new JsonException($"Required contract property '{propertyName}' cannot be null.");
        }

        for (var index = 0; index < values.Count; index++)
        {
            if (values[index] is null)
            {
                throw new JsonException(
                    $"Contract property '{propertyName}' cannot contain null at index {index}.");
            }
        }
    }

    /// <summary>
    /// Each item of a string list must contain a non-whitespace character, as the
    /// <c>\S</c> pattern of its item schema requires. An absent optional list passes.
    /// </summary>
    internal static void RequireNonWhitespaceElements(
        IReadOnlyList<string>? values,
        string propertyName)
    {
        if (values is null)
        {
            return;
        }

        for (var index = 0; index < values.Count; index++)
        {
            RequireNonWhitespace(values[index], $"{propertyName}[{index}]", required: true);
        }
    }

    /// <summary>
    /// Each item of a string list must be present and at least
    /// <paramref name="minLength"/> characters long, as the <c>minLength</c> of
    /// its item schema requires. An absent optional list passes.
    /// </summary>
    internal static void RequireElementMinLength(
        IReadOnlyList<string>? values,
        int minLength,
        string propertyName)
    {
        if (values is null)
        {
            return;
        }

        for (var index = 0; index < values.Count; index++)
        {
            if (values[index] is null)
            {
                throw new JsonException(
                    $"Contract property '{propertyName}' cannot contain null at index {index}.");
            }

            if (values[index].Length < minLength)
            {
                throw new JsonException(
                    $"Contract property '{propertyName}[{index}]' violates its declared constraint.");
            }
        }
    }

    /// <summary>
    /// The items of a string list must differ, as <c>uniqueItems</c> of its
    /// schema requires. Strings compare by ordinal value. An absent optional
    /// list passes.
    /// </summary>
    internal static void RequireUniqueElements(
        IReadOnlyList<string>? values,
        string propertyName)
    {
        if (values is null)
        {
            return;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var index = 0; index < values.Count; index++)
        {
            if (values[index] is not null && !seen.Add(values[index]))
            {
                throw new JsonException(
                    $"Contract property '{propertyName}[{index}]' repeats an earlier item.");
            }
        }
    }
}
