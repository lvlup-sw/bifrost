// =============================================================================
// <copyright file="BfiSymbolCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Per-compilation lazy O(1) well-known symbol cache shared across all BFI rules (DR-20, Section 7).
/// Each metadata name is resolved at most once per compilation on first demand, so projects with
/// inactive rules pay zero metadata-lookup cost.
/// </summary>
internal sealed class BfiSymbolCache
{
    private readonly Compilation compilation;
    private readonly ConcurrentDictionary<string, INamedTypeSymbol?> typeByMetadataName =
        new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<string, ImmutableArray<INamedTypeSymbol>> typesByMetadataName =
        new(StringComparer.Ordinal);

    /// <summary>Initializes a new instance of the <see cref="BfiSymbolCache"/> class.</summary>
    /// <param name="compilation">The active compilation.</param>
    public BfiSymbolCache(Compilation compilation)
    {
        this.compilation = compilation;
    }

    /// <summary>Gets <see cref="System.Threading.Tasks.Task"/>.</summary>
    public INamedTypeSymbol? Task => this.Get("System.Threading.Tasks.Task");

    /// <summary>Gets <see cref="System.Threading.Tasks.Task{TResult}"/>.</summary>
    public INamedTypeSymbol? TaskOfT => this.Get("System.Threading.Tasks.Task`1");

    /// <summary>Gets <c>System.Threading.Tasks.ValueTask</c>.</summary>
    public INamedTypeSymbol? ValueTask => this.Get("System.Threading.Tasks.ValueTask");

    /// <summary>Gets <c>System.Threading.Tasks.ValueTask&lt;T&gt;</c>.</summary>
    public INamedTypeSymbol? ValueTaskOfT => this.Get("System.Threading.Tasks.ValueTask`1");

    /// <summary>Gets <c>TaskAwaiter</c>.</summary>
    public INamedTypeSymbol? TaskAwaiter => this.Get("System.Runtime.CompilerServices.TaskAwaiter");

    /// <summary>Gets <c>TaskAwaiter&lt;T&gt;</c>.</summary>
    public INamedTypeSymbol? TaskAwaiterOfT => this.Get("System.Runtime.CompilerServices.TaskAwaiter`1");

    /// <summary>Gets <c>ConfiguredTaskAwaitable.ConfiguredTaskAwaiter</c>.</summary>
    public INamedTypeSymbol? ConfiguredTaskAwaiter => this.Get("System.Runtime.CompilerServices.ConfiguredTaskAwaitable+ConfiguredTaskAwaiter");

    /// <summary>Gets <c>ConfiguredTaskAwaitable&lt;T&gt;.ConfiguredTaskAwaiter</c>.</summary>
    public INamedTypeSymbol? ConfiguredTaskAwaiterOfT => this.Get("System.Runtime.CompilerServices.ConfiguredTaskAwaitable`1+ConfiguredTaskAwaiter");

    /// <summary>Gets <c>ValueTaskAwaiter</c>.</summary>
    public INamedTypeSymbol? ValueTaskAwaiter => this.Get("System.Runtime.CompilerServices.ValueTaskAwaiter");

    /// <summary>Gets <c>ValueTaskAwaiter&lt;T&gt;</c>.</summary>
    public INamedTypeSymbol? ValueTaskAwaiterOfT => this.Get("System.Runtime.CompilerServices.ValueTaskAwaiter`1");

    /// <summary>Gets <c>ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter</c>.</summary>
    public INamedTypeSymbol? ConfiguredValueTaskAwaiter => this.Get("System.Runtime.CompilerServices.ConfiguredValueTaskAwaitable+ConfiguredValueTaskAwaiter");

    /// <summary>Gets <c>ConfiguredValueTaskAwaitable&lt;T&gt;.ConfiguredValueTaskAwaiter</c>.</summary>
    public INamedTypeSymbol? ConfiguredValueTaskAwaiterOfT => this.Get("System.Runtime.CompilerServices.ConfiguredValueTaskAwaitable`1+ConfiguredValueTaskAwaiter");

    /// <summary>Gets <see cref="System.DateTimeOffset"/>.</summary>
    public INamedTypeSymbol? DateTimeOffset => this.Get("System.DateTimeOffset");

    /// <summary>Gets <see cref="System.TimeSpan"/>.</summary>
    public INamedTypeSymbol? TimeSpan => this.Get("System.TimeSpan");

    /// <summary>Gets <c>System.TimeProvider</c>.</summary>
    public INamedTypeSymbol? TimeProvider => this.Get("System.TimeProvider");

    /// <summary>Gets <see cref="System.Threading.Thread"/>.</summary>
    public INamedTypeSymbol? Thread => this.Get("System.Threading.Thread");

    /// <summary>Gets <see cref="System.Threading.Timer"/>.</summary>
    public INamedTypeSymbol? Timer => this.Get("System.Threading.Timer");

    /// <summary>Gets <c>System.Threading.PeriodicTimer</c>.</summary>
    public INamedTypeSymbol? PeriodicTimer => this.Get("System.Threading.PeriodicTimer");

    /// <summary>Gets <c>System.Linq.Enumerable</c>.</summary>
    public INamedTypeSymbol? Enumerable => this.Get("System.Linq.Enumerable");

    /// <summary>Gets <c>System.Diagnostics.Process</c>.</summary>
    public INamedTypeSymbol? Process => this.Get("System.Diagnostics.Process");

    /// <summary>Gets <c>ConcurrentDictionary&lt;TKey, TValue&gt;</c>.</summary>
    public INamedTypeSymbol? ConcurrentDictionary => this.Get("System.Collections.Concurrent.ConcurrentDictionary`2");

    /// <summary>Gets <c>Dictionary&lt;TKey, TValue&gt;</c>.</summary>
    public INamedTypeSymbol? Dictionary => this.Get("System.Collections.Generic.Dictionary`2");

    /// <summary>Gets <c>HashSet&lt;T&gt;</c>.</summary>
    public INamedTypeSymbol? HashSet => this.Get("System.Collections.Generic.HashSet`1");

    /// <summary>Gets <c>HttpClient</c>.</summary>
    public INamedTypeSymbol? HttpClient => this.Get("System.Net.Http.HttpClient");

    /// <summary>Gets <c>HttpRequestMessage</c>.</summary>
    public INamedTypeSymbol? HttpRequestMessage => this.Get("System.Net.Http.HttpRequestMessage");

    /// <summary>Gets <c>HttpRequestJsonExtensions</c>.</summary>
    public INamedTypeSymbol? HttpRequestJsonExtensions => this.Get("Microsoft.AspNetCore.Http.HttpRequestJsonExtensions");

    /// <summary>Gets <c>EndpointRouteBuilderExtensions</c>.</summary>
    public INamedTypeSymbol? EndpointRouteBuilderExtensions => this.Get("Microsoft.AspNetCore.Builder.EndpointRouteBuilderExtensions");

    /// <summary>Gets <c>JsonSerializer</c>.</summary>
    public INamedTypeSymbol? JsonSerializer => this.Get("System.Text.Json.JsonSerializer");

    /// <summary>Gets <c>HttpRequest</c>.</summary>
    public INamedTypeSymbol? HttpRequest => this.Get("Microsoft.AspNetCore.Http.HttpRequest");

    /// <summary>Gets <c>NpgsqlConnection</c>.</summary>
    public INamedTypeSymbol? NpgsqlConnection => this.Get("Npgsql.NpgsqlConnection");

    /// <summary>Gets <c>NpgsqlDataSource</c>.</summary>
    public INamedTypeSymbol? NpgsqlDataSource => this.Get("Npgsql.NpgsqlDataSource");

    /// <summary>Gets <c>ILogger</c>.</summary>
    public INamedTypeSymbol? Logger => this.Get("Microsoft.Extensions.Logging.ILogger");

    /// <summary>Gets <c>LoggerExtensions</c>.</summary>
    public INamedTypeSymbol? LoggerExtensions => this.Get("Microsoft.Extensions.Logging.LoggerExtensions");

    /// <summary>
    /// Cached lookup of one type by its metadata name, for a rule whose well-known types have no named property here.
    /// A rule keeps such names as constants in its own file. The result is <see langword="null"/> when no referenced
    /// assembly declares the type, and also when more than one does; a source-shared type that several assemblies
    /// compile is such a type, so find it with <see cref="GetTypesByMetadataName"/> or compare its
    /// <see cref="TypeNames.FullName"/>.
    /// </summary>
    /// <param name="metadataName">The fully qualified metadata name, such as <c>System.Buffers.ArrayPool`1</c>.</param>
    /// <returns>The type, or <see langword="null"/>.</returns>
    public INamedTypeSymbol? Type(string metadataName) => this.Get(metadataName);

    /// <summary>Cached lookup of <see cref="Compilation.GetTypesByMetadataName(string)"/>.</summary>
    /// <param name="metadataName">The fully qualified metadata name.</param>
    /// <returns>The matching types.</returns>
    public ImmutableArray<INamedTypeSymbol> GetTypesByMetadataName(string metadataName) =>
        this.typesByMetadataName.GetOrAdd(metadataName, name => this.compilation.GetTypesByMetadataName(name));

    /// <summary>Tells whether <paramref name="type"/> matches a cached original definition.</summary>
    /// <param name="type">The candidate type.</param>
    /// <param name="expected">The expected original definition.</param>
    /// <returns><see langword="true"/> when they match.</returns>
    public static bool IsOriginal(ITypeSymbol? type, INamedTypeSymbol? expected) =>
        type is INamedTypeSymbol named
        && expected is not null
        && SymbolEqualityComparer.Default.Equals(named.OriginalDefinition, expected);

    /// <summary>Recognizes Task and ValueTask, including their generic definitions.</summary>
    /// <param name="type">The static type of a value.</param>
    /// <returns>Whether the value is a framework task.</returns>
    public bool IsTask(ITypeSymbol? type) =>
        IsOriginal(type, this.Task)
        || IsOriginal(type, this.TaskOfT)
        || IsOriginal(type, this.ValueTask)
        || IsOriginal(type, this.ValueTaskOfT);

    private INamedTypeSymbol? Get(string metadataName) =>
        this.typeByMetadataName.GetOrAdd(metadataName, name => this.compilation.GetTypeByMetadataName(name));
}
