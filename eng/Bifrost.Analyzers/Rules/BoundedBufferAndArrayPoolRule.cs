// =============================================================================
// <copyright file="BoundedBufferAndArrayPoolRule.cs" company="Levelup Software">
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
/// BFI021 (U-21): keeps pooled and unbounded buffers in the shared buffer owners of <c>src/Shared/Buffers</c> and
/// <c>src/Shared/Numerics</c>, and the construction of in-memory caches in <c>src/Shared/Caching</c>. The span and buffer namespaces themselves (<c>System.Buffers</c>,
/// <c>SearchValues&lt;T&gt;</c>, <c>SequenceReader&lt;T&gt;</c>, <c>Span&lt;T&gt;</c>, <c>MemoryMarshal</c>,
/// <c>BitOperations</c>, <c>TensorPrimitives</c>, <c>System.IO.Pipelines</c>) stay free to use. The rule also carries
/// the wider body ban of BFI012 (U-15), which it reports under the id of that rule.
/// </summary>
/// <remarks>
/// <para>
/// The bans are fixed in code. The scope file names only the owners of each ban, in one list for each clause, by the
/// full metadata name of the type, because the owners are source-shared and so are a different symbol in each
/// assembly. Code nested inside an owner is the owner. The <c>owners</c> property of the shared schema is not read,
/// and a block that fills it is a configuration error, so that an owner of one clause never becomes an owner of all.
/// Each diagnostic names the drop-in of its own clause, not the general entry point of the scope.
/// </para>
/// <list type="number">
/// <item><description>
/// Array pool (<c>arrayPoolOwners</c>). A call or a method group of <c>Rent</c> or <c>Return</c> on
/// <c>ArrayPool&lt;T&gt;</c> or a type derived from it, a call of <c>ArrayPool&lt;T&gt;.Create</c>, and a read of
/// <c>ArrayPool&lt;T&gt;.Shared</c> that is not the receiver of such a call (a pool kept in a field or passed on).
/// </description></item>
/// <item><description>
/// Buffer writer clone (<c>bufferWriterOwners</c>). A class or struct that implements <c>IBufferWriter&lt;byte&gt;</c>,
/// or <c>IBufferWriter&lt;T&gt;</c> for its own type parameter, which <c>byte</c> can fill. A type whose base type
/// already implements the interface is not reported again, so a subclass of <c>PipeWriter</c> stays legal.
/// </description></item>
/// <item><description>
/// Growing stream read (<c>streamGrowthOwners</c>). A loop that calls <c>Read</c>, <c>ReadAsync</c>,
/// <c>ReadAtLeast</c>, <c>ReadAtLeastAsync</c> or <c>ReadByte</c> of a <c>Stream</c> and holds a growth allocation.
/// <see cref="BoundedBufferShapes"/> defines the growth allocation and how far the search goes. The outermost loop
/// that encloses the first read is reported, at its keyword.
/// </description></item>
/// <item><description>
/// Pipe newline framing (<c>pipeFramingOwners</c>). A loop that calls <c>ReadAsync</c>, <c>ReadAtLeastAsync</c> or
/// <c>TryRead</c> of a <c>PipeReader</c> and searches for the newline byte: a call named <c>IndexOf*</c>,
/// <c>LastIndexOf*</c>, <c>PositionOf*</c>, <c>TryReadTo*</c>, <c>TryAdvanceTo*</c>, <c>Contains*</c>, <c>Split*</c>,
/// <c>EndsWith*</c> or <c>IsNext</c> with a <c>(byte)'\n'</c>, <c>'\n'</c> or <c>"\n"u8</c> argument, or an equality
/// test, constant pattern or case label against that byte.
/// </description></item>
/// <item><description>
/// SHA-256 of converted text (<c>utf8HashOwners</c>). A static <c>SHA256.HashData</c>, <c>TryHashData</c> or
/// <c>HashDataAsync</c>, or a <c>ComputeHash</c> or <c>TryComputeHash</c> on a SHA-256 receiver, whose input holds
/// bytes of <c>Encoding.GetBytes</c> or <c>TryGetBytes</c>; and a <c>SHA256.Create</c> or an
/// <c>IncrementalHash.CreateHash(HashAlgorithmName.SHA256)</c> in a member that also calls such a conversion.
/// For byte-taking digest helpers, a fresh <c>Encoding.UTF8.GetBytes</c> array can be replaced with the text
/// overload when only the digest needs the bytes. Shared payloads, already-encoded bytes, span writes
/// and encoders with different fallback semantics stay legal.
/// </description></item>
/// <item><description>
/// Cosine similarity (<c>cosineOwners</c>). A call or a method group of <c>TensorPrimitives.CosineSimilarity</c>.
/// </description></item>
/// <item><description>
/// Bounded cache (<c>cacheOwners</c>). A <c>new</c> of a type whose namespace is <c>BitFaster.Caching</c> or lies
/// below it: a cache, a cache builder or a scheduler. The owner gives every cache a capacity, one concurrency
/// level and a maintenance policy. Calls on the <c>ICache&lt;K, V&gt;</c> that the owner returns stay
/// free to use.
/// </description></item>
/// <item><description>
/// Managed or distributed cache (<c>fusionCacheOwners</c>). A <c>new</c> of <c>MemoryCache</c> or <c>FusionCache</c>
/// (or a derived type), or a direct call or method group of <c>AddMemoryCache</c>, <c>AddFusionCache</c>, or
/// <c>WithSystemTextJsonSerializer</c> outside <c>Bifrost.Caching.Fusion.FusionCacheServiceCollectionExtensions</c>.
/// </description></item>
/// <item><description>
/// HTTP body (<c>httpBodyOwners</c>, reported as BFI012). In a project that <c>httpBodyProjects</c> lists, a read of
/// <c>HttpRequest.BodyReader</c> and a call or a method group of <c>HttpContent.ReadAsStream</c>,
/// <c>ReadAsStreamAsync</c>, <c>ReadAsByteArrayAsync</c>, <c>ReadAsStringAsync</c>,
/// <c>ReadFromJsonAsync</c> or <c>ReadFromJsonAsAsyncEnumerable</c>, or of <c>HttpClient.GetStringAsync</c>,
/// <c>GetByteArrayAsync</c>, <c>GetStreamAsync</c>, <c>GetFromJsonAsync</c>, <c>GetFromJsonAsAsyncEnumerable</c> or
/// <c>DeleteFromJsonAsync</c>.
/// </description></item>
/// </list>
/// <para>
/// Decisions where the plan left room. (a) The rule does not try to prove that a growing read is bounded: every
/// growth allocation in a stream read loop is reported outside the owners. (b) A hash input counts as text when a
/// conversion of the same member fills one of its variables; a helper that returns the bytes is not followed.
/// (c) An instance hash is reported at its creation when the member converts text at all, because the algorithm of
/// an <c>IncrementalHash</c> is known only there. (d) Every call of <c>TensorPrimitives.CosineSimilarity</c> is
/// reported, not only a wrapper method around it. (e) The synchronous <c>HttpContent.ReadAsStream</c> is banned with
/// its asynchronous twin. (f) A loop that reads through one helper and grows through another is not seen; the
/// array pool clause still reports its rental.
/// </para>
/// </remarks>
internal static class BoundedBufferAndArrayPoolRule
{
    /// <summary>The list of the types that may use <c>ArrayPool&lt;T&gt;</c>.</summary>
    internal const string ArrayPoolOwners = "arrayPoolOwners";

    /// <summary>The list of the types that may implement <c>IBufferWriter&lt;byte&gt;</c>.</summary>
    internal const string BufferWriterOwners = "bufferWriterOwners";

    /// <summary>The list of the types that may grow a buffer in a <c>Stream</c> read loop.</summary>
    internal const string StreamGrowthOwners = "streamGrowthOwners";

    /// <summary>The list of the types that may frame a <c>PipeReader</c> on a newline byte.</summary>
    internal const string PipeFramingOwners = "pipeFramingOwners";

    /// <summary>The list of the types that may hash converted text with SHA-256.</summary>
    internal const string Utf8HashOwners = "utf8HashOwners";

    /// <summary>The list of the types that may call <c>TensorPrimitives.CosineSimilarity</c>.</summary>
    internal const string CosineOwners = "cosineOwners";

    /// <summary>The list of the types that may construct a cache of the <c>BitFaster.Caching</c> package.</summary>
    internal const string CacheOwners = "cacheOwners";

    /// <summary>The list of the types that may construct or wire <c>MemoryCache</c> or <c>FusionCache</c>.</summary>
    internal const string FusionCacheOwners = "fusionCacheOwners";

    /// <summary>The list of the types that may read an HTTP body directly (the wider BFI012 ban).</summary>
    internal const string HttpBodyOwners = "httpBodyOwners";

    /// <summary>The list of the projects, each also in <c>projects</c>, in which the wider BFI012 ban is active.</summary>
    internal const string HttpBodyProjects = "httpBodyProjects";

    /// <summary>The list of the Ring 1 types that may own thread-local scratch or memoization fields.</summary>
    internal const string ThreadScratchOwners = "threadScratchOwners";

    /// <summary>The list of the Ring 1 types that may own process-lifetime static ConcurrentDictionary registries.</summary>
    internal const string StaticMapOwners = "staticMapOwners";

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(
        ArrayPoolOwners,
        BufferWriterOwners,
        StreamGrowthOwners,
        PipeFramingOwners,
        Utf8HashOwners,
        CosineOwners,
        CacheOwners,
        FusionCacheOwners,
        HttpBodyOwners,
        HttpBodyProjects,
        ThreadScratchOwners,
        StaticMapOwners);

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI021, and the wider body ban of BFI012, for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache; the rule compares names and resolves nothing through it.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = symbols;
        if (!scope.Owners.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not read 'owners'; name each owner in the list of its clause");
        }

        foreach (var project in scope.List(HttpBodyProjects))
        {
            if (!scope.Projects.Contains(project))
            {
                problems.Add("rule '" + scope.Id + "' lists '" + project + "' in '" + HttpBodyProjects + "' but not in 'projects'");
            }
        }

        var checks = new BoundedBufferChecks(scope, reporter, start.Compilation.AssemblyName ?? string.Empty);
        start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checks.CheckMethodReference, OperationKind.MethodReference);
        start.RegisterOperationAction(checks.CheckPropertyReference, OperationKind.PropertyReference);
        start.RegisterOperationAction(checks.CheckObjectCreation, OperationKind.ObjectCreation);
        start.RegisterSymbolAction(checks.CheckNamedType, SymbolKind.NamedType);
        start.RegisterSymbolAction(checks.CheckField, SymbolKind.Field);
        start.RegisterSymbolAction(checks.CheckProperty, SymbolKind.Property);
    }
}
