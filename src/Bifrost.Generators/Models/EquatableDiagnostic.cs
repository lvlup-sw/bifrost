// -----------------------------------------------------------------------
// <copyright file="EquatableDiagnostic.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Strategos.Generators.Models;

/// <summary>
/// Value-equatable structural wrapper around an <see cref="ImmutableArray{T}"/> for incremental generator caching.
/// </summary>
/// <typeparam name="T">The element type.</typeparam>
internal readonly struct EquatableArray<T> : IEquatable<EquatableArray<T>>
{
    private readonly ImmutableArray<T> _items;

    /// <summary>
    /// Initializes a new instance of the <see cref="EquatableArray{T}"/> struct.
    /// </summary>
    /// <param name="items">The backing immutable array.</param>
    public EquatableArray(ImmutableArray<T> items)
    {
        _items = items.IsDefault ? ImmutableArray<T>.Empty : items;
    }

    /// <summary>
    /// Gets an empty <see cref="EquatableArray{T}"/>.
    /// </summary>
    public static EquatableArray<T> Empty => new(ImmutableArray<T>.Empty);

    /// <summary>
    /// Gets a value indicating whether the array has zero elements.
    /// </summary>
    public bool IsEmpty => _items.IsDefaultOrEmpty;

    /// <summary>
    /// Gets the number of elements in the array.
    /// </summary>
    public int Length => _items.IsDefault ? 0 : _items.Length;

    /// <summary>
    /// Returns the underlying <see cref="ImmutableArray{T}"/>, normalized to non-default empty when uninitialized.
    /// </summary>
    /// <returns>The non-default <see cref="ImmutableArray{T}"/>.</returns>
    public ImmutableArray<T> AsImmutableArray() => _items.IsDefault ? ImmutableArray<T>.Empty : _items;

    /// <summary>
    /// Creates an <see cref="EquatableArray{T}"/> from a read-only list.
    /// </summary>
    /// <param name="source">The source list.</param>
    /// <returns>A value-equatable array copy.</returns>
    public static EquatableArray<T> FromList(IReadOnlyList<T>? source)
    {
        if (source is null || source.Count == 0)
        {
            return Empty;
        }

        var builder = ImmutableArray.CreateBuilder<T>(source.Count);
        for (var i = 0; i < source.Count; i++)
        {
            builder.Add(source[i]);
        }

        return new EquatableArray<T>(builder.MoveToImmutable());
    }

    /// <inheritdoc />
    public bool Equals(EquatableArray<T> other) =>
        ModelSequenceEquality.ImmutableArrayEquals(AsImmutableArray(), other.AsImmutableArray());

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is EquatableArray<T> other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() =>
        ModelSequenceEquality.ImmutableArrayHashCode(AsImmutableArray());
}

/// <summary>
/// SyntaxTree-free, value-equatable source or external location descriptor that preserves
/// file path, tree ordinal, character span, and line/column span across incremental runs.
/// </summary>
internal readonly struct EquatableLocation : IEquatable<EquatableLocation>
{
    /// <summary>
    /// Initializes a new instance of the <see cref="EquatableLocation"/> struct.
    /// </summary>
    /// <param name="kind">The Roslyn location kind.</param>
    /// <param name="filePath">The source or external file path.</param>
    /// <param name="treeOrdinal">The 0-based syntax tree index in the compilation, or -1 when external.</param>
    /// <param name="sourceSpan">The character span.</param>
    /// <param name="lineSpan">The line and column span.</param>
    public EquatableLocation(
        LocationKind kind,
        string filePath,
        int treeOrdinal,
        TextSpan sourceSpan,
        LinePositionSpan lineSpan)
    {
        Kind = kind;
        FilePath = filePath ?? string.Empty;
        TreeOrdinal = treeOrdinal;
        SourceSpan = sourceSpan;
        LineSpan = lineSpan;
    }

    /// <summary>
    /// Gets an empty <see cref="EquatableLocation"/> representing <see cref="Location.None"/>.
    /// </summary>
    public static EquatableLocation None => default;

    /// <summary>
    /// Gets the Roslyn location kind.
    /// </summary>
    public LocationKind Kind { get; }

    /// <summary>
    /// Gets the file path (empty when unpathed).
    /// </summary>
    public string FilePath { get; }

    /// <summary>
    /// Gets the 0-based syntax tree index within the originating compilation, or -1 when not source-backed.
    /// </summary>
    public int TreeOrdinal { get; }

    /// <summary>
    /// Gets the character span.
    /// </summary>
    public TextSpan SourceSpan { get; }

    /// <summary>
    /// Gets the 0-based line and column span.
    /// </summary>
    public LinePositionSpan LineSpan { get; }

    /// <summary>
    /// Captures a <see cref="Location"/> into a <see cref="SyntaxTree"/>-free value descriptor.
    /// </summary>
    /// <param name="location">The Roslyn location to capture.</param>
    /// <param name="compilation">The originating compilation used to record syntax tree ordinal.</param>
    /// <returns>The captured value descriptor.</returns>
    public static EquatableLocation FromLocation(Location? location, Compilation? compilation)
    {
        if (location is null || location.Kind == LocationKind.None)
        {
            return None;
        }

        var lineSpan = location.GetLineSpan();
        if (location.SourceTree is { } tree)
        {
            var ordinal = FindTreeOrdinal(compilation, tree);
            return new EquatableLocation(
                LocationKind.SourceFile,
                tree.FilePath ?? string.Empty,
                ordinal,
                location.SourceSpan,
                lineSpan.Span);
        }

        return new EquatableLocation(
            location.Kind,
            lineSpan.Path ?? string.Empty,
            -1,
            location.SourceSpan,
            lineSpan.Span);
    }

    /// <summary>
    /// Materializes a Roslyn <see cref="Location"/> bound to <paramref name="compilation"/>'s live syntax trees.
    /// </summary>
    /// <param name="compilation">The active compilation for resolving source locations.</param>
    /// <returns>A live <see cref="Location"/> instance.</returns>
    public Location ToLocation(Compilation? compilation)
    {
        if (Kind == LocationKind.None)
        {
            return Location.None;
        }

        var path = FilePath ?? string.Empty;
        if (Kind == LocationKind.SourceFile && compilation is not null)
        {
            var matched = ResolveSyntaxTree(compilation, path, TreeOrdinal, SourceSpan, LineSpan);
            if (matched is not null)
            {
                return Location.Create(matched, SourceSpan);
            }
        }

        if (Kind is LocationKind.SourceFile or LocationKind.ExternalFile)
        {
            return Location.Create(path, SourceSpan, LineSpan);
        }

        return Location.None;
    }

    /// <inheritdoc />
    public bool Equals(EquatableLocation other) =>
        Kind == other.Kind
        && TreeOrdinal == other.TreeOrdinal
        && SourceSpan == other.SourceSpan
        && LineSpan == other.LineSpan
        && string.Equals(FilePath ?? string.Empty, other.FilePath ?? string.Empty, StringComparison.Ordinal);

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is EquatableLocation other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        unchecked
        {
            var hash = (int)Kind;
            hash = (hash * 31) + TreeOrdinal;
            hash = (hash * 31) + SourceSpan.GetHashCode();
            hash = (hash * 31) + LineSpan.GetHashCode();
            hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(FilePath ?? string.Empty);
            return hash;
        }
    }

    private static int FindTreeOrdinal(Compilation? compilation, SyntaxTree target)
    {
        if (compilation is null)
        {
            return -1;
        }

        var index = 0;
        foreach (var tree in compilation.SyntaxTrees)
        {
            if (ReferenceEquals(tree, target))
            {
                return index;
            }

            index++;
        }

        return -1;
    }

    private static SyntaxTree? ResolveSyntaxTree(
        Compilation compilation,
        string filePath,
        int treeOrdinal,
        TextSpan sourceSpan,
        LinePositionSpan lineSpan)
    {
        SyntaxTree? ordinalFallback = null;
        SyntaxTree? lineSpanMatch = null;
        SyntaxTree? pathAndSpanFallback = null;
        var index = 0;
        foreach (var tree in compilation.SyntaxTrees)
        {
            var samePath = string.Equals(tree.FilePath ?? string.Empty, filePath, StringComparison.Ordinal);
            if (samePath && sourceSpan.End <= tree.Length)
            {
                var matchesLineSpan = tree.GetLineSpan(sourceSpan).Span == lineSpan;
                if (index == treeOrdinal)
                {
                    if (matchesLineSpan)
                    {
                        return tree;
                    }

                    ordinalFallback = tree;
                }

                if (matchesLineSpan && lineSpanMatch is null)
                {
                    lineSpanMatch = tree;
                }

                pathAndSpanFallback ??= tree;
            }

            index++;
        }

        return lineSpanMatch ?? ordinalFallback ?? pathAndSpanFallback;
    }
}

/// <summary>
/// Incremental diagnostic emission payload whose <see cref="Compilation"/> reference is <see langword="null"/>
/// whenever <see cref="Diagnostics"/> is empty so valid compilations cache without retaining compilation state.
/// </summary>
/// <param name="Diagnostics">The value-equatable diagnostics to report.</param>
/// <param name="Compilation">The active compilation when <paramref name="Diagnostics"/> is non-empty; otherwise <see langword="null"/>.</param>
internal readonly record struct ActiveDiagnosticsPayload(
    EquatableArray<EquatableDiagnostic> Diagnostics,
    Compilation? Compilation);

/// <summary>
/// SyntaxTree-free and symbol-free value representation of a generator <see cref="Diagnostic"/>
/// safe to store in Roslyn incremental pipeline state tables.
/// </summary>
internal readonly struct EquatableDiagnostic : IEquatable<EquatableDiagnostic>
{
    private readonly DiagnosticDescriptor _descriptor;
    private readonly string _message;
    private readonly DiagnosticSeverity _severity;
    private readonly int _warningLevel;
    private readonly EquatableLocation _location;
    private readonly ImmutableDictionary<string, string?> _properties;

    /// <summary>
    /// Initializes a new instance of the <see cref="EquatableDiagnostic"/> struct.
    /// </summary>
    /// <param name="descriptor">The static diagnostic descriptor.</param>
    /// <param name="message">The formatted diagnostic message.</param>
    /// <param name="severity">The effective severity.</param>
    /// <param name="warningLevel">The warning level.</param>
    /// <param name="location">The value-equatable location descriptor.</param>
    /// <param name="properties">The diagnostic property bag.</param>
    public EquatableDiagnostic(
        DiagnosticDescriptor descriptor,
        string message,
        DiagnosticSeverity severity,
        int warningLevel,
        EquatableLocation location,
        ImmutableDictionary<string, string?> properties)
    {
        _descriptor = descriptor;
        _message = message ?? string.Empty;
        _severity = severity;
        _warningLevel = warningLevel;
        _location = location;
        _properties = properties ?? ImmutableDictionary<string, string?>.Empty;
    }

    /// <summary>
    /// Captures a Roslyn <see cref="Diagnostic"/> into an <see cref="EquatableDiagnostic"/>.
    /// </summary>
    /// <param name="diagnostic">The diagnostic to capture.</param>
    /// <param name="compilation">The originating compilation used to record syntax tree identity by value.</param>
    /// <returns>A value-equatable diagnostic snapshot.</returns>
    public static EquatableDiagnostic FromDiagnostic(Diagnostic diagnostic, Compilation? compilation) =>
        new(
            diagnostic.Descriptor,
            diagnostic.GetMessage(),
            diagnostic.Severity,
            diagnostic.WarningLevel,
            EquatableLocation.FromLocation(diagnostic.Location, compilation),
            diagnostic.Properties);

    /// <summary>
    /// Captures a list of Roslyn <see cref="Diagnostic"/>s into an <see cref="EquatableArray{T}"/>.
    /// </summary>
    /// <param name="diagnostics">The diagnostics to capture.</param>
    /// <param name="compilation">The originating compilation.</param>
    /// <returns>An equatable array of value-captured diagnostics.</returns>
    public static EquatableArray<EquatableDiagnostic> FromDiagnostics(
        IReadOnlyList<Diagnostic>? diagnostics,
        Compilation? compilation)
    {
        if (diagnostics is null || diagnostics.Count == 0)
        {
            return EquatableArray<EquatableDiagnostic>.Empty;
        }

        var builder = ImmutableArray.CreateBuilder<EquatableDiagnostic>(diagnostics.Count);
        for (var i = 0; i < diagnostics.Count; i++)
        {
            builder.Add(FromDiagnostic(diagnostics[i], compilation));
        }

        return new EquatableArray<EquatableDiagnostic>(builder.MoveToImmutable());
    }

    /// <summary>
    /// Materializes a live Roslyn <see cref="Diagnostic"/> bound to <paramref name="compilation"/>.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <returns>The reconstructed <see cref="Diagnostic"/>.</returns>
    public Diagnostic ToDiagnostic(Compilation? compilation) =>
        Diagnostic.Create(
            _descriptor.Id,
            _descriptor.Category,
            _message,
            _severity,
            _descriptor.DefaultSeverity,
            _descriptor.IsEnabledByDefault,
            _warningLevel,
            _descriptor.Title,
            _descriptor.Description,
            _descriptor.HelpLinkUri,
            _location.ToLocation(compilation),
            additionalLocations: null,
            customTags: _descriptor.CustomTags,
            properties: _properties);

    /// <inheritdoc />
    public bool Equals(EquatableDiagnostic other) =>
        _severity == other._severity
        && _warningLevel == other._warningLevel
        && _location.Equals(other._location)
        && string.Equals(_descriptor.Id, other._descriptor.Id, StringComparison.Ordinal)
        && string.Equals(_descriptor.Category, other._descriptor.Category, StringComparison.Ordinal)
        && _descriptor.DefaultSeverity == other._descriptor.DefaultSeverity
        && string.Equals(_message, other._message, StringComparison.Ordinal)
        && PropertiesEqual(_properties, other._properties);

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is EquatableDiagnostic other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(_descriptor?.Id ?? string.Empty);
            hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(_message ?? string.Empty);
            hash = (hash * 31) + (int)_severity;
            hash = (hash * 31) + _warningLevel;
            hash = (hash * 31) + _location.GetHashCode();
            hash = (hash * 31) + (_properties?.Count ?? 0);
            return hash;
        }
    }

    private static bool PropertiesEqual(
        ImmutableDictionary<string, string?>? left,
        ImmutableDictionary<string, string?>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        var leftCount = left?.Count ?? 0;
        var rightCount = right?.Count ?? 0;
        if (leftCount != rightCount)
        {
            return false;
        }

        if (leftCount == 0)
        {
            return true;
        }

        foreach (var kvp in left!)
        {
            if (!right!.TryGetValue(kvp.Key, out var value)
                || !string.Equals(kvp.Value, value, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }
}
