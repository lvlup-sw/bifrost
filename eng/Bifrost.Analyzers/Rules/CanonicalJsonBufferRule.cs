// =============================================================================
// <copyright file="CanonicalJsonBufferRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI022 (U-21): keeps JSON writers, canonical property order and detached documents in their canonical owners.
/// The rule has three clauses, each with its own owner list and its own replacement text.
/// </summary>
/// <remarks>
/// <para>
/// <b>Writer clause</b> (owners: list <c>writerOwners</c>, replacement: setting <c>writerEntryPoint</c>). It rejects
/// <c>new Utf8JsonWriter(...)</c>, and it rejects a thread-affine field that holds a writer. A field is thread-affine
/// when it is static and carries <c>[ThreadStatic]</c> (an auto-property with <c>[field: ThreadStatic]</c> counts),
/// or when its type is <c>ThreadLocal&lt;T&gt;</c>. It holds a writer when its type is <c>Utf8JsonWriter</c> or an
/// implementation of <c>IBufferWriter&lt;byte&gt;</c> (<c>ArrayBufferWriter&lt;byte&gt;</c> is one), an array or a
/// generic type over one, or a type of the same assembly with an instance field of one.
/// </para>
/// <para>
/// <b>Sort clause</b> (owners: <c>sortOwners</c>, replacement: <c>sortEntryPoint</c>). It rejects a library sort of
/// JSON object properties. A sort is a call of a method named <c>Sort</c>, <c>Order</c>, <c>OrderDescending</c>,
/// <c>OrderBy...</c>, <c>ToSorted...</c> or <c>ToImmutableSorted...</c>, the construction of a
/// <c>System.Collections</c> sorted collection from a sequence, a static factory of one, and an insert into one
/// (<c>Add</c>, <c>TryAdd</c>, an indexer write and their kin). The sorted sequence is one of object properties when:
/// its type mentions <c>JsonProperty</c> (so <c>List&lt;JsonProperty&gt;</c> and <c>JsonProperty[]</c> count wherever
/// they come from); or its expression calls <c>JsonElement.EnumerateObject()</c> and every projection on the way
/// keeps a property or its name; or it is a local, parameter or field that the same method fills from a property or
/// its name. A value keeps a name when it reads <c>JsonProperty.Name</c> or passes the whole <c>JsonProperty</c> on;
/// <c>property.Value</c> alone does not, so a sort of the values of an object is valid.
/// </para>
/// <para>
/// <b>Detach clause</b> (owners: <c>detachOwners</c>, replacement: <c>detachEntryPoint</c>). It rejects
/// <c>JsonElement.Clone()</c> on the <c>RootElement</c> of a document that the same method parsed: a direct chain
/// from a static factory of <c>JsonDocument</c>, a <c>JsonDocument</c> local that the method assigns from one, or a
/// <c>JsonElement</c> local that the method assigns from such a root.
/// </para>
/// <para>
/// Decisions where the plan is open, each the strictest reading that leaves the canonical owners usable:
/// </para>
/// <list type="bullet">
/// <item><description>The three clauses do not share owners. <c>CanonicalJsonDigest</c> may sort and may not create a
/// writer; <c>PooledJsonWriterScope</c> may cache a writer and may not sort. The shared <c>owners</c>,
/// <c>symbols</c> and <c>restrictions</c> keys are a configuration error for this rule, so no entry exempts a type
/// from every clause at once.</description></item>
/// <item><description><c>ThreadLocal&lt;T&gt;</c> and a holder class count as a thread-static writer, because both
/// are the same per-thread cache without the attribute on the writer itself.</description></item>
/// <item><description>A sorted collection keyed by property names counts as a sort, because it is the same
/// canonical order by another route.</description></item>
/// <item><description>Each static factory of <c>JsonDocument</c> counts as <c>JsonDocument.Parse</c>:
/// <c>ParseAsync</c>, <c>ParseValue</c> and <c>TryParseValue</c> allocate the same pooled document that the clone
/// then copies.</description></item>
/// <item><description>A clone of a nested element, and a clone of the root of a document that a parameter or a field
/// supplies, are valid: no detached parse can replace either.</description></item>
/// <item><description>The dataflow is local to one method body. A sequence that another method fills, and a sort
/// that is written by hand, are out of reach; the type test still catches every library sort of
/// <c>JsonProperty</c> values.</description></item>
/// <item><description>An owner is matched by its full metadata name and is not required to resolve, because the
/// owners are source-shared types that only some of the scoped projects compile. A misspelled owner exempts
/// nothing.</description></item>
/// </list>
/// <para>
/// Cost: the operation actions are registered only when the compilation can see <c>System.Text.Json</c>. Each
/// callback rejects an unrelated operation after a symbol or name comparison and allocates nothing; a method body
/// is walked only after a sort or a clone has already matched.
/// </para>
/// </remarks>
internal static class CanonicalJsonBufferRule
{
    /// <summary>The list of the types that may cache or create a <c>Utf8JsonWriter</c>.</summary>
    internal const string WriterOwners = "writerOwners";

    /// <summary>The list of the types that may sort JSON object properties.</summary>
    internal const string SortOwners = "sortOwners";

    /// <summary>The list of the types that may clone the root of a document they parsed.</summary>
    internal const string DetachOwners = "detachOwners";

    /// <summary>The list of the types that may construct <c>JsonSerializerOptions</c> directly.</summary>
    internal const string OptionsOwners = "optionsOwners";

    /// <summary>The list of canonical UTF-8 JSON types forbidden from allocating UTF-16 strings via <c>JsonElement.GetString()</c> or <c>Utf8JsonReader.GetString()</c> property comparisons.</summary>
    internal const string ZeroAllocTargets = "zeroAllocTargets";

    /// <summary>The list of Ring 1 types permitted to parse UTF-16 JSON strings with <c>JsonDocument.Parse(string)</c>.</summary>
    internal const string Utf16ParseOwners = "utf16ParseOwners";

    /// <summary>The setting with the replacement for a cached or direct writer.</summary>
    internal const string WriterEntryPoint = "writerEntryPoint";

    /// <summary>The setting with the replacement for a sort of object properties.</summary>
    internal const string SortEntryPoint = "sortEntryPoint";

    /// <summary>The setting with the replacement for a cloned document root.</summary>
    internal const string DetachEntryPoint = "detachEntryPoint";

    /// <summary>The setting with the replacement for a direct <c>new JsonSerializerOptions(...)</c>.</summary>
    internal const string OptionsEntryPoint = "optionsEntryPoint";

    /// <summary>The setting with the replacement for string-allocating JSON reads inside canonical UTF-8 owners.</summary>
    internal const string ZeroAllocEntryPoint = "zeroAllocEntryPoint";

    /// <summary>The setting with the replacement for UTF-16 JSON parsing outside authoring loaders.</summary>
    internal const string Utf16ParseEntryPoint = "utf16ParseEntryPoint";

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(
        WriterOwners, SortOwners, DetachOwners, OptionsOwners, ZeroAllocTargets, Utf16ParseOwners);

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray.Create(
        WriterEntryPoint, SortEntryPoint, DetachEntryPoint, OptionsEntryPoint, ZeroAllocEntryPoint, Utf16ParseEntryPoint);

    /// <summary>Registers BFI022 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        RejectSharedKeys(scope, problems);
        var types = new CanonicalJsonBufferTypes(symbols);
        var checker = new CanonicalJsonBufferChecker(scope, types, start.Compilation.Assembly, reporter);
        start.RegisterSymbolAction(checker.CheckField, SymbolKind.Field);
        start.RegisterSymbolAction(checker.CheckProperty, SymbolKind.Property);
        if (!types.HasJson)
        {
            return;
        }

        start.RegisterOperationAction(checker.CheckCreation, OperationKind.ObjectCreation);
        start.RegisterOperationAction(checker.CheckInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checker.CheckIndexerWrite, OperationKind.PropertyReference);
    }

    /// <summary>
    /// Reports the keys of the shared schema that this rule does not read. A non-empty <c>owners</c> list would look
    /// like an exemption from all three clauses and would exempt nothing.
    /// </summary>
    private static void RejectSharedKeys(RuleScope scope, List<string> problems)
    {
        if (!scope.Owners.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' takes its owners for each clause in the lists '" + WriterOwners + "', '" + SortOwners + "' and '" + DetachOwners + "'; 'owners' must be empty");
        }

        if (!scope.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not read 'symbols'; it must be empty");
        }

        if (!scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not read 'restrictions'; it must be empty");
        }
    }
}
