// =============================================================================
// <copyright file="CanonicalJsonBufferRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Fixtures for <c>CanonicalJsonBufferRule</c>: a failing case and a valid neighbour for each clause (the
/// thread-affine writer cache, the direct writer, the sort of object properties, the cloned document root), the
/// owners of each clause, the configuration, and the defects of the tree that the rule exists for.
/// </summary>
public sealed class CanonicalJsonBufferRuleTests
{
    private const string WriterEntryPoint = "PooledJsonWriterScope.Rent in a using declaration";
    private const string SortEntryPoint = "CanonicalJsonDigest.ComputeHex";
    private const string DetachEntryPoint = "DetachedJson.ParseElement";

    private const string Usings = """
        using System;
        using System.Buffers;
        using System.Collections.Generic;
        using System.Collections.Immutable;
        using System.IO;
        using System.Linq;
        using System.Text.Json;
        using System.Threading;
        using System.Threading.Tasks;

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, $$"""
        "lists": {
          "writerOwners": ["Fixture.PooledJsonWriterScope"],
          "sortOwners": ["Fixture.CanonicalJsonDigest"],
          "detachOwners": ["Fixture.DetachedJson"]
        },
        "settings": {
          "writerEntryPoint": "{{WriterEntryPoint}}",
          "sortEntryPoint": "{{SortEntryPoint}}",
          "detachEntryPoint": "{{DetachEntryPoint}}"
        }
        """);

    /// <summary>A thread-affine field that holds a JSON writer or a byte buffer writer fails at the field name.</summary>
    /// <param name="declaration">The field or auto-property declaration.</param>
    /// <param name="name">The declared name, which is where the diagnostic points.</param>
    /// <param name="symbol">The text of the reported symbol.</param>
    [Test]
    [Arguments("[ThreadStatic] private static Utf8JsonWriter? cachedWriter;", "cachedWriter", "'[ThreadStatic] System.Text.Json.Utf8JsonWriter'")]
    [Arguments("[ThreadStatic] private static ArrayBufferWriter<byte>? cachedBuffer;", "cachedBuffer", "'[ThreadStatic] System.Buffers.ArrayBufferWriter<byte>'")]
    [Arguments("[ThreadStatic] private static IBufferWriter<byte>? cachedTarget;", "cachedTarget", "'[ThreadStatic] System.Buffers.IBufferWriter<byte>'")]
    [Arguments("[ThreadStatic] private static CountingBufferWriter? countingBuffer;", "countingBuffer", "'[ThreadStatic] Fixture.CountingBufferWriter'")]
    [Arguments("[ThreadStatic] private static (ArrayBufferWriter<byte> Buffer, Utf8JsonWriter Writer)? cachedPair;", "cachedPair", "'[ThreadStatic] System.Buffers.ArrayBufferWriter<byte>'")]
    [Arguments("[ThreadStatic] private static Utf8JsonWriter?[]? cachedWriters;", "cachedWriters", "'[ThreadStatic] System.Text.Json.Utf8JsonWriter'")]
    [Arguments("[ThreadStatic] private static WriterHolder? cachedHolder;", "cachedHolder", "'[ThreadStatic] System.Text.Json.Utf8JsonWriter'")]
    [Arguments("[field: ThreadStatic] private static Utf8JsonWriter? CachedWriter { get; set; }", "CachedWriter", "'[ThreadStatic] System.Text.Json.Utf8JsonWriter'")]
    [Arguments("private static readonly ThreadLocal<Utf8JsonWriter?> LocalWriters = new();", "LocalWriters", "'ThreadLocal<T> of System.Text.Json.Utf8JsonWriter'")]
    [Arguments("private readonly ThreadLocal<ArrayBufferWriter<byte>> localBuffers = new(() => new ArrayBufferWriter<byte>());", "localBuffers", "'ThreadLocal<T> of System.Buffers.ArrayBufferWriter<byte>'")]
    public async Task AThreadAffineWriterFieldFails(string declaration, string name, string symbol)
    {
        var source = WithMember(declaration);

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022]);
        var reported = Read(result).Single();
        await Assert.That(reported.Line).IsEqualTo(LineOf(source, declaration));
        await Assert.That(reported.Text).IsEqualTo(name);
        await Assert.That(reported.Message).Contains(symbol + " is raw JSON buffer plumbing in Fixture.Probe." + name);
        await Assert.That(reported.Message).Contains("use " + WriterEntryPoint + " instead");
    }

    /// <summary>The neighbours of a thread-affine writer are valid: another type, another lifetime, or a plain holder.</summary>
    /// <param name="declaration">The field or auto-property declaration.</param>
    [Test]
    [Arguments("[ThreadStatic] private static byte[]? scratch;")]
    [Arguments("[ThreadStatic] private static System.Text.StringBuilder? text;")]
    [Arguments("[ThreadStatic] private static ArrayBufferWriter<char>? chars;")]
    [Arguments("[ThreadStatic] private static MemoryStream? stream;")]
    [Arguments("[ThreadStatic] private static PlainHolder? plain;")]
    [Arguments("[field: ThreadStatic] private static byte[]? Scratch { get; set; }")]
    [Arguments("private Utf8JsonWriter? writer;")]
    [Arguments("private static Utf8JsonWriter? Unscoped { get; set; }")]
    [Arguments("private readonly ArrayBufferWriter<byte> buffer = new();")]
    [Arguments("private static readonly ThreadLocal<int> Counter = new();")]
    [Arguments("private static readonly Dictionary<string, Utf8JsonWriter> Named = new();")]
    public async Task AFieldThatIsNotAThreadAffineWriterIsValid(string declaration)
    {
        var result = await AnalyzerHarness.RunAsync(WithMember(declaration), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A direct <c>new Utf8JsonWriter(...)</c> fails, in the explicit and in the target-typed form.</summary>
    /// <param name="body">The method body.</param>
    /// <param name="creation">The creation expression, which is where the diagnostic points.</param>
    [Test]
    [Arguments("using var created = new Utf8JsonWriter(new MemoryStream()); created.WriteNullValue(); return null;", "new Utf8JsonWriter(new MemoryStream())")]
    [Arguments("Utf8JsonWriter created = new(new ArrayBufferWriter<byte>()); created.Dispose(); return null;", "new(new ArrayBufferWriter<byte>())")]
    [Arguments("Func<Stream, Utf8JsonWriter> open = stream => new Utf8JsonWriter(stream, default); return open;", "new Utf8JsonWriter(stream, default)")]
    public async Task ADirectWriterFails(string body, string creation)
    {
        var reported = await SingleAsync(InMethod(body), creation);

        await Assert.That(reported.Text).IsEqualTo(creation);
        await Assert.That(reported.Message).Contains("'new Utf8JsonWriter(...)' is raw JSON buffer plumbing in Fixture.Probe.Run");
        await Assert.That(reported.Message).Contains("use " + WriterEntryPoint + " instead");
    }

    /// <summary>A writer that the method receives, and a buffer or a reader that it creates, are valid.</summary>
    /// <param name="body">The method body.</param>
    [Test]
    [Arguments("writer.Reset(new MemoryStream()); writer.WriteStartObject(); writer.WriteEndObject(); writer.Flush(); return null;")]
    [Arguments("var buffer = new ArrayBufferWriter<byte>(256); writer.Reset(buffer); return buffer.WrittenCount;")]
    [Arguments("var reader = new Utf8JsonReader(default(ReadOnlySpan<byte>)); return reader.TokenType;")]
    [Arguments("return new JsonWriterOptions { Indented = false };")]
    public async Task AWriterThatIsNotCreatedDirectlyIsValid(string body)
    {
        var result = await AnalyzerHarness.RunAsync(InMethod(body), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A library sort of object properties, or of their names, fails at the sort.</summary>
    /// <param name="body">The method body.</param>
    /// <param name="sort">The sort expression, which is where the diagnostic points.</param>
    /// <param name="symbol">The text of the reported symbol.</param>
    [Test]
    [Arguments(
        "return element.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal).ToList();",
        "element.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)",
        "'OrderBy over")]
    [Arguments(
        "return element.EnumerateObject().OrderByDescending(p => p.Name).ToArray();",
        "element.EnumerateObject().OrderByDescending(p => p.Name)",
        "'OrderByDescending over")]
    [Arguments(
        "return element.EnumerateObject().Select(p => { var key = p.Name; var name = key; return name; }).Order().ToList();",
        "element.EnumerateObject().Select(p => { var key = p.Name; var name = key; return name; }).Order()",
        "'Order over")]
    [Arguments(
        "return element.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToList();",
        "element.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal)",
        "'Order over")]
    [Arguments(
        "return element.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.String).Select(p => (p.Name, Text: p.Value.GetString())).OrderBy(pair => pair.Name).ToList();",
        "element.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.String).Select(p => (p.Name, Text: p.Value.GetString())).OrderBy(pair => pair.Name)",
        "'OrderBy over")]
    [Arguments(
        "var props = new List<JsonProperty>(); foreach (var p in element.EnumerateObject()) { props.Add(p); } props.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name)); return props;",
        "props.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name))",
        "'Sort over")]
    [Arguments(
        "var array = element.EnumerateObject().ToArray(); Array.Sort(array, static (a, b) => string.CompareOrdinal(a.Name, b.Name)); return array;",
        "Array.Sort(array, static (a, b) => string.CompareOrdinal(a.Name, b.Name))",
        "'Sort over")]
    [Arguments(
        "Span<JsonProperty> span = element.EnumerateObject().ToArray(); span.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name)); return span.Length;",
        "span.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name))",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var p in element.EnumerateObject()) { names.Add(p.Name); } names.Sort(StringComparer.Ordinal); return names;",
        "names.Sort(StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = element.EnumerateObject().Select(p => p.Name).ToArray(); Array.Sort(names, StringComparer.Ordinal); return names;",
        "Array.Sort(names, StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var name in element.EnumerateObject().Select(p => p.Name)) { names.Add(name); } names.Sort(StringComparer.Ordinal); return names;",
        "names.Sort(StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var p in element.EnumerateObject()) { var name = p.Name; names.Add(name); } names.Sort(); return names;",
        "names.Sort()",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var p in element.EnumerateObject()) { names.Add(p.Name.ToUpperInvariant()); } names.Sort(StringComparer.Ordinal); return names;",
        "names.Sort(StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var p in element.EnumerateObject()) { names.Add(string.Intern(p.Name)); } names.Sort(StringComparer.Ordinal); return names;",
        "names.Sort(StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = new List<string>(); foreach (var p in element.EnumerateObject()) { names.Add(json + p.Name); } names.Sort(StringComparer.Ordinal); return names;",
        "names.Sort(StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var names = new string[8]; var count = 0; foreach (var p in element.EnumerateObject()) { names[count++] = p.Name; } Array.Sort(names, 0, count, StringComparer.Ordinal); return names;",
        "Array.Sort(names, 0, count, StringComparer.Ordinal)",
        "'Sort over")]
    [Arguments(
        "var operations = new List<KeyValuePair<string, string>>(); foreach (var operation in element.EnumerateObject()) { operations.Add(new(operation.Name, operation.Value.GetString() ?? string.Empty)); } operations.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key)); return operations;",
        "operations.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key))",
        "'Sort over")]
    [Arguments(
        "var map = new Dictionary<string, JsonElement>(); foreach (var p in element.EnumerateObject()) { map[p.Name] = p.Value; } return map.OrderBy(pair => pair.Key, StringComparer.Ordinal).ToList();",
        "map.OrderBy(pair => pair.Key, StringComparer.Ordinal)",
        "'OrderBy over")]
    [Arguments(
        "var sorted = new SortedDictionary<string, JsonElement>(StringComparer.Ordinal); foreach (var p in element.EnumerateObject()) { sorted[p.Name] = p.Value; } return sorted;",
        "sorted[p.Name]",
        "'SortedDictionary indexer over")]
    [Arguments(
        "var sorted = new SortedList<string, JsonElement>(StringComparer.Ordinal); foreach (var p in element.EnumerateObject()) { sorted.Add(p.Name, p.Value); } return sorted;",
        "sorted.Add(p.Name, p.Value)",
        "'SortedList.Add over")]
    [Arguments(
        "return new SortedSet<string>(element.EnumerateObject().Select(p => p.Name), StringComparer.Ordinal);",
        "new SortedSet<string>(element.EnumerateObject().Select(p => p.Name), StringComparer.Ordinal)",
        "'new SortedSet over")]
    [Arguments(
        "return element.EnumerateObject().ToImmutableSortedDictionary(p => p.Name, p => p.Value);",
        "element.EnumerateObject().ToImmutableSortedDictionary(p => p.Name, p => p.Value)",
        "'ToImmutableSortedDictionary over")]
    [Arguments(
        "return ImmutableSortedSet.CreateRange(StringComparer.Ordinal, element.EnumerateObject().Select(p => p.Name));",
        "ImmutableSortedSet.CreateRange(StringComparer.Ordinal, element.EnumerateObject().Select(p => p.Name))",
        "'ImmutableSortedSet.CreateRange over")]
    public async Task ASortOfObjectPropertiesFails(string body, string sort, string symbol)
    {
        var reported = await SingleAsync(InMethod(body), sort);

        await Assert.That(reported.Text).IsEqualTo(sort);
        await Assert.That(reported.Message).Contains(symbol + " JsonElement.EnumerateObject() properties' is raw JSON buffer plumbing in Fixture.Probe.Run");
        await Assert.That(reported.Message).Contains("use " + SortEntryPoint + " instead");
    }

    /// <summary>A sort that the compiler writes for a query or for a collection initializer fails on its line.</summary>
    /// <param name="body">The method body.</param>
    /// <param name="symbol">The text of the reported symbol.</param>
    [Test]
    [Arguments("return (from p in element.EnumerateObject() orderby p.Name select p.Value).ToList();", "'OrderBy over")]
    [Arguments("var first = element.EnumerateObject().First(); return new SortedSet<string>(StringComparer.Ordinal) { first.Name };", "'SortedSet.Add over")]
    public async Task AnImplicitSortOfObjectPropertiesFails(string body, string symbol)
    {
        var reported = await SingleAsync(InMethod(body), body);

        await Assert.That(reported.Message).Contains(symbol + " JsonElement.EnumerateObject() properties'");
    }

    /// <summary>A sequence of <c>JsonProperty</c> fails by its type alone, whatever method produced it.</summary>
    [Test]
    public async Task ASortOfAPropertySequenceFromAnotherMethodFails()
    {
        const string source = Usings + """
            namespace Fixture;

            public sealed class Probe
            {
                private readonly List<JsonProperty> kept = new();

                public static void ByParameter(List<JsonProperty> properties) => properties.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name));

                public static IEnumerable<JsonProperty> ByReturn(IEnumerable<JsonProperty> properties) => properties.OrderBy(static p => p.Name);

                public void ByField() => this.kept.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name));
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Read(result).Select(reported => reported.Line).Order().ToList()).IsEquivalentTo(
        [
            LineOf(source, "ByParameter"),
            LineOf(source, "ByReturn"),
            LineOf(source, "ByField"),
        ]);
        await Assert.That(result.Ids.Distinct().ToList()).IsEquivalentTo([BfiCatalog.Bfi022]);
    }

    /// <summary>The neighbours of a property sort are valid: no sort, a sort of the values, or a sort of another sequence.</summary>
    /// <param name="body">The method body.</param>
    [Test]
    [Arguments("foreach (var p in element.EnumerateObject()) { writer.WritePropertyName(p.Name); p.Value.WriteTo(writer); } return null;")]
    [Arguments("return element.EnumerateObject().Select(p => p.Name).ToList();")]
    [Arguments("return element.EnumerateObject().Count();")]
    [Arguments("return element.EnumerateArray().OrderBy(item => item.GetInt32()).ToList();")]
    [Arguments("return element.EnumerateObject().Select(p => p.Value.GetInt32()).OrderBy(value => value).ToList();")]
    [Arguments("var values = new List<int>(); foreach (var p in element.EnumerateObject()) { values.Add(p.Value.GetInt32()); } values.Sort(); return values;")]
    [Arguments("var names = new List<string>(other); foreach (var p in element.EnumerateObject()) { if (!names.Contains(p.Name)) { throw new InvalidOperationException(p.Name); } } names.Sort(StringComparer.Ordinal); return names;")]
    [Arguments("other.Sort(StringComparer.Ordinal); return element.EnumerateObject().Count();")]
    [Arguments("var counts = new List<int>(); counts.Add(element.EnumerateObject().Count()); counts.Sort(); return counts;")]
    [Arguments("return element.EnumerateObject().Select(p => { var name = p.Name; name = p.Value.ToString(); return name; }).Order().ToList();")]
    [Arguments("return other.OrderBy(name => name, StringComparer.Ordinal).ToList();")]
    [Arguments("var map = new Dictionary<string, JsonElement>(StringComparer.Ordinal); foreach (var p in element.EnumerateObject()) { map[p.Name] = p.Value; } return map;")]
    [Arguments("""var known = new SortedDictionary<string, int>(StringComparer.Ordinal) { ["a"] = 1 }; var total = 0; foreach (var p in element.EnumerateObject()) { if (known.TryGetValue(p.Name, out var weight)) { total += weight; } } return total;""")]
    [Arguments("var sorted = new SortedSet<string>(other, StringComparer.Ordinal); sorted.Add(json); return sorted;")]
    [Arguments("var groups = new Dictionary<string, List<string>>(); foreach (var p in element.EnumerateObject()) { if (groups.TryGetValue(p.Name, out var items)) { items.Sort(StringComparer.Ordinal); } } return groups;")]
    [Arguments("var groups = new Dictionary<string, List<string>>(); foreach (var p in element.EnumerateObject()) { var items = groups[p.Name]; items.Sort(StringComparer.Ordinal); } return groups;")]
    [Arguments("var lengths = new List<int>(); foreach (var p in element.EnumerateObject()) { lengths.Add(other.IndexOf(p.Name)); } lengths.Sort(); return lengths;")]
    public async Task ACodePathThatDoesNotSortObjectPropertiesIsValid(string body)
    {
        var result = await AnalyzerHarness.RunAsync(InMethod(body), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A clone of the root of a document that the method parsed fails at the clone.</summary>
    /// <param name="body">The method body.</param>
    /// <param name="clone">The clone expression, which is where the diagnostic points.</param>
    [Test]
    [Arguments("return JsonDocument.Parse(json).RootElement.Clone();", "JsonDocument.Parse(json).RootElement.Clone()")]
    [Arguments("using var doc = JsonDocument.Parse(json); return doc.RootElement.Clone();", "doc.RootElement.Clone()")]
    [Arguments("""using var doc = JsonDocument.Parse(json); var root = doc.RootElement; if (json.Length > 50) root = root.GetProperty("payload"); return root.Clone();""", "root.Clone()")]
    [Arguments("using (var doc = JsonDocument.Parse(json)) { return doc.RootElement.Clone(); }", "doc.RootElement.Clone()")]
    [Arguments("JsonDocument? doc = null; try { doc = JsonDocument.Parse(json); return doc.RootElement.Clone(); } finally { doc?.Dispose(); }", "doc.RootElement.Clone()")]
    [Arguments("using var doc = JsonDocument.Parse(json); var root = doc.RootElement; return root.ValueKind == JsonValueKind.Object ? root.Clone() : null;", "root.Clone()")]
    [Arguments("using var doc = json.Length == 0 ? JsonDocument.Parse(\"null\") : JsonDocument.Parse(json); return doc.RootElement.Clone();", "doc.RootElement.Clone()")]
    [Arguments("var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(json)); using var doc = JsonDocument.ParseValue(ref reader); return doc.RootElement.Clone();", "doc.RootElement.Clone()")]
    [Arguments("var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(json)); return JsonDocument.TryParseValue(ref reader, out var doc) ? doc!.RootElement.Clone() : null;", "doc!.RootElement.Clone()")]
    [Arguments("Func<string, JsonElement> detach = text => { using var doc = JsonDocument.Parse(text); return doc.RootElement.Clone(); }; return detach(json);", "doc.RootElement.Clone()")]
    public async Task ACloneOfAParsedDocumentRootFails(string body, string clone)
    {
        var reported = await SingleAsync(InMethod(body), clone);

        await Assert.That(reported.Text).IsEqualTo(clone);
        await Assert.That(reported.Message).Contains("'JsonDocument.Parse(...).RootElement.Clone()' is raw JSON buffer plumbing in Fixture.Probe.Run");
        await Assert.That(reported.Message).Contains("use " + DetachEntryPoint + " instead");
    }

    /// <summary>An awaited parse is the same document: <c>ParseAsync</c> with and without <c>ConfigureAwait</c>.</summary>
    /// <param name="parse">The awaited expression.</param>
    [Test]
    [Arguments("await JsonDocument.ParseAsync(stream)")]
    [Arguments("await JsonDocument.ParseAsync(stream).ConfigureAwait(true)")]
    public async Task ACloneOfAnAwaitedParseFails(string parse)
    {
        var source = Usings + $$"""
            namespace Fixture;

            public static class Probe
            {
                public static async Task<JsonElement> RunAsync(Stream stream)
                {
                    using var doc = {{parse}};
                    return doc.RootElement.Clone();
                }
            }
            """;

        var reported = await SingleAsync(source, "doc.RootElement.Clone()");

        await Assert.That(reported.Message).Contains("in Fixture.Probe.RunAsync");
    }

    /// <summary>The neighbours of a detached parse are valid: a document that the method did not parse, a nested element, no clone.</summary>
    /// <param name="body">The method body.</param>
    [Test]
    [Arguments("return held.RootElement.Clone();")]
    [Arguments("return element.Clone();")]
    [Arguments("""using var doc = JsonDocument.Parse(json); return doc.RootElement.GetProperty("payload").Clone();""")]
    [Arguments("""using var doc = JsonDocument.Parse(json); var payload = doc.RootElement.GetProperty("payload"); return payload.Clone();""")]
    [Arguments("""using var doc = JsonDocument.Parse(json); var value = doc.RootElement; value = value.GetProperty("payload"); return value.Clone();""")]
    [Arguments("using var doc = JsonDocument.Parse(json); var value = element; var clone = value.Clone(); value = doc.RootElement; return clone;")]
    [Arguments("using var doc = JsonDocument.Parse(json); return doc.RootElement.GetRawText();")]
    [Arguments("return JsonDocument.Parse(json).RootElement.ValueKind;")]
    [Arguments("using var doc = Probe.Load(json); return doc.RootElement.Clone();")]
    [Arguments("var copy = (string[])other.ToArray().Clone(); return copy;")]
    public async Task ACloneThatDoesNotCopyAParsedRootIsValid(string body)
    {
        var result = await AnalyzerHarness.RunAsync(InMethod(body), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>Each clause is valid in its own owner, and in a type nested in that owner.</summary>
    [Test]
    public async Task EachClauseIsValidInItsOwner()
    {
        var result = await AnalyzerHarness.RunAsync(Owners("PooledJsonWriterScope", "CanonicalJsonDigest", "DetachedJson"), Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The owners are not shared: the owner of one clause fails the other two. The fixture gives each owner the body
    /// of another, so each of the seven uses is outside its owner.
    /// </summary>
    [Test]
    public async Task AnOwnerOfOneClauseIsNotAnOwnerOfAnother()
    {
        var source = Owners("DetachedJson", "PooledJsonWriterScope", "CanonicalJsonDigest");

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Read(result).Select(reported => reported.Text).Order(StringComparer.Ordinal).ToList()).IsEquivalentTo(
        [
            "Array.Sort(rented, 0, count, Comparer.Instance)",
            "CachedBuffer",
            "CachedWriter",
            "SpareWriter",
            "document.RootElement.Clone()",
            "new Utf8JsonWriter(buffer)",
            "properties.Sort(Comparer.Instance)",
        ]);
        await Assert.That(result.Ids.Distinct().ToList()).IsEquivalentTo([BfiCatalog.Bfi022]);
    }

    /// <summary>A type that only shares the simple name of an owner is not the owner.</summary>
    [Test]
    public async Task ATypeWithTheSimpleNameOfAnOwnerInAnotherNamespaceFails()
    {
        const string source = Usings + """
            namespace Elsewhere;

            public static class DetachedJson
            {
                public static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();
            }
            """;

        var reported = await SingleAsync(source, "JsonDocument.Parse(json)");

        await Assert.That(reported.Message).Contains("in Elsewhere.DetachedJson.Parse");
    }

    /// <summary>Without the settings of a clause, the diagnostic names the entry point of the rule.</summary>
    [Test]
    public async Task AClauseWithoutItsSettingNamesTheEntryPointOfTheRule()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, """ "entryPoint": "the canonical JSON owners" """);

        var result = await AnalyzerHarness.RunAsync(InMethod("return JsonDocument.Parse(json).RootElement.Clone();"), scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022]);
        await Assert.That(Read(result).Single().Message).Contains("use the canonical JSON owners instead");
    }

    /// <summary>
    /// The keys of the shared schema that would exempt a type from all three clauses are a configuration error, and
    /// the clauses still report.
    /// </summary>
    /// <param name="property">The JSON property.</param>
    /// <param name="problem">A part of the reported problem.</param>
    [Test]
    [Arguments("""
        "owners": ["Fixture.Probe"]
        """, "'owners' must be empty")]
    [Arguments("""
        "symbols": ["System.Text.Json.Utf8JsonWriter"]
        """, "does not read 'symbols'")]
    [Arguments("""
        "restrictions": [ { "symbols": ["System.Text.Json.Utf8JsonWriter"], "owners": ["Fixture.Probe"], "entryPoint": "Probe" } ]
        """, "does not read 'restrictions'")]
    public async Task ASharedOwnerKeyIsAConfigurationError(string property, string problem)
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, property);

        var result = await AnalyzerHarness.RunAsync(InMethod("return JsonDocument.Parse(json).RootElement.Clone();"), scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi000]);
        await Assert.That(Read(result).Single(reported => reported.Line == 0).Message).Contains(problem);
    }

    /// <summary>
    /// A source suppression does not turn the rule off. The rule is not configurable, so the compiler ignores the
    /// <c>#pragma</c> and the diagnostic stays; it does honor <c>[SuppressMessage]</c>, which hides the second one.
    /// The guard reports both suppressions as the configuration diagnostic, which has no location for a suppression
    /// to cover, so the build fails either way.
    /// </summary>
    [Test]
    public async Task ASourceSuppressionOfTheRuleIsReported()
    {
        var source = Usings + $$"""
            namespace Fixture;

            public static class Probe
            {
            #pragma warning disable {{BfiCatalog.Bfi022}}
                public static JsonElement Pragma(string json) => JsonDocument.Parse(json).RootElement.Clone();
            #pragma warning restore {{BfiCatalog.Bfi022}}

                [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{BfiCatalog.Bfi022}}:Raw JSON buffer plumbing")]
                public static Utf8JsonWriter Attribute(Stream stream) => new Utf8JsonWriter(stream);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var visible = result.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        var guard = visible.Where(diagnostic => diagnostic.Id == BfiCatalog.Bfi000).Select(diagnostic => diagnostic.GetMessage(CultureInfo.InvariantCulture)).ToList();
        await Assert.That(visible.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
        await Assert.That(Read(result).Where(reported => reported.Line != 0).Select(reported => reported.Text))
            .IsEquivalentTo(["JsonDocument.Parse(json).RootElement.Clone()"]);
        await Assert.That(guard)
            .Contains(message => message.Contains("disables " + BfiCatalog.Bfi022 + " with #pragma", StringComparison.Ordinal))
            .And.Contains(message => message.Contains("suppresses " + BfiCatalog.Bfi022 + " with [", StringComparison.Ordinal));
    }

    /// <summary>
    /// The defect of <c>WorkflowKernel.CrossDomain</c> before its migration: a second canonicalizer beside
    /// <c>CanonicalJsonDigest</c> in the same assembly, with its own writer and its own sort by UTF-16 name. Under
    /// the repository scope the rule reports both, so the copy could not have been written.
    /// </summary>
    [Test]
    public async Task TheDuplicateCanonicalizerOfTheCrossDomainKernelFailsUnderTheRepositoryScope()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Security.Cryptography;
            using System.Text;

            namespace Bifrost.Durable.Workflow.Kernel;

            internal abstract partial class WorkflowKernel
            {
                internal static byte[] ComputeCrossDomainFingerprint(string payloadJson)
                {
                    try
                    {
                        using var doc = System.Text.Json.JsonDocument.Parse(payloadJson);
                        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
                        using (var writer = new System.Text.Json.Utf8JsonWriter(
                            buffer,
                            new System.Text.Json.JsonWriterOptions
                            {
                                Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
                            }))
                        {
                            WriteCanonicalJsonElement(writer, doc.RootElement);
                        }

                        return SHA256.HashData(buffer.WrittenSpan);
                    }
                    catch (System.Text.Json.JsonException)
                    {
                        return SHA256.HashData(Encoding.UTF8.GetBytes(payloadJson));
                    }
                }

                private static void WriteCanonicalJsonElement(System.Text.Json.Utf8JsonWriter writer, System.Text.Json.JsonElement element)
                {
                    switch (element.ValueKind)
                    {
                        case System.Text.Json.JsonValueKind.Object:
                            writer.WriteStartObject();
                            var props = new List<System.Text.Json.JsonProperty>();
                            foreach (var prop in element.EnumerateObject())
                            {
                                props.Add(prop);
                            }

                            props.Sort(static (a, b) => string.CompareOrdinal(a.Name, b.Name));
                            for (int i = 0; i < props.Count; i++)
                            {
                                writer.WritePropertyName(props[i].Name);
                                WriteCanonicalJsonElement(writer, props[i].Value);
                            }

                            writer.WriteEndObject();
                            break;

                        default:
                            writer.WriteRawValue(element.GetRawText(), skipInputValidation: true);
                            break;
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, RepositoryBlock(), sourcePath: "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.CrossDomain.cs");

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi022, BfiCatalog.Bfi022]);
        var reported = Read(result).OrderBy(found => found.Line).ToList();
        await Assert.That(reported[0].Line).IsEqualTo(LineOf(source, "System.Text.Json.JsonDocument.Parse(payloadJson)"));
        await Assert.That(reported[0].Message).Contains("'JsonDocument.Parse(UTF-16)' is raw JSON buffer plumbing in Bifrost.Durable.Workflow.Kernel.WorkflowKernel.ComputeCrossDomainFingerprint");
        await Assert.That(reported[1].Line).IsEqualTo(LineOf(source, "using (var writer = new System.Text.Json.Utf8JsonWriter("));
        await Assert.That(reported[1].Message).Contains("'new Utf8JsonWriter(...)' is raw JSON buffer plumbing in Bifrost.Durable.Workflow.Kernel.WorkflowKernel.ComputeCrossDomainFingerprint");
        await Assert.That(reported[1].Message).Contains("PooledJsonWriterScope");
        await Assert.That(reported[2].Line).IsEqualTo(LineOf(source, "props.Sort("));
        await Assert.That(reported[2].Message).Contains("'Sort over JsonElement.EnumerateObject() properties' is raw JSON buffer plumbing in Bifrost.Durable.Workflow.Kernel.WorkflowKernel.WriteCanonicalJsonElement");
        await Assert.That(reported[2].Message).Contains("CanonicalJsonDigest");
    }

    /// <summary>
    /// The reentrancy hazard of <c>CanonicalJsonDigest</c>: it keeps its own thread-static buffer and writer and does
    /// not detach them while it writes. Under the repository scope the digest is the owner of the property sort and
    /// of nothing else. The caches, writer and both allocating name reads fail. The sort itself is allowed.
    /// </summary>
    [Test]
    public async Task TheThreadStaticWriterOfTheCanonicalDigestFailsUnderTheRepositoryScope()
    {
        const string source = """
            using System;
            using System.Buffers;
            using System.Collections.Generic;
            using System.Security.Cryptography;
            using System.Text.Json;

            namespace Bifrost.Buffers;

            internal static class CanonicalJson
            {
                [ThreadStatic]
                private static ArrayBufferWriter<byte>? bufferWriter;

                [ThreadStatic]
                private static Utf8JsonWriter? jsonWriter;

                internal static string ComputeHex(JsonElement element)
                {
                    Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
                    var buffer = bufferWriter ??= new ArrayBufferWriter<byte>(512);
                    buffer.ResetWrittenCount();
                    var writer = jsonWriter;
                    if (writer is null)
                    {
                        writer = new Utf8JsonWriter(buffer);
                        jsonWriter = writer;
                    }
                    else
                    {
                        writer.Reset(buffer);
                    }

                    WriteCanonicalObject(writer, element);
                    writer.Flush();
                    SHA256.HashData(buffer.WrittenSpan, hash);
                    return Convert.ToHexStringLower(hash);
                }

                private static void WriteCanonicalObject(Utf8JsonWriter writer, JsonElement element)
                {
                    writer.WriteStartObject();
                    JsonProperty[] rented = ArrayPool<JsonProperty>.Shared.Rent(8);
                    int count = 0;
                    foreach (var property in element.EnumerateObject())
                    {
                        rented[count++] = property;
                    }

                    Array.Sort(rented, 0, count, CanonicalPropertyNameComparer.Instance);
                    for (int i = 0; i < count; i++)
                    {
                        rented[i].WriteTo(writer);
                    }

                    ArrayPool<JsonProperty>.Shared.Return(rented, clearArray: true);
                    writer.WriteEndObject();
                }

                private sealed class CanonicalPropertyNameComparer : IComparer<JsonProperty>
                {
                    public static readonly CanonicalPropertyNameComparer Instance = new();

                    public int Compare(JsonProperty x, JsonProperty y) => StringComparer.Ordinal.Compare(x.Name, y.Name);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, RepositoryBlock(), sourcePath: "src/Bifrost/Primitives/CanonicalJson.cs");

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Read(result).Select(found => (found.Line, found.Text)).OrderBy(found => found.Line).ToList()).IsEquivalentTo(
        [
            (LineOf(source, "bufferWriter;"), "bufferWriter"),
            (LineOf(source, "jsonWriter;"), "jsonWriter"),
            (LineOf(source, "new Utf8JsonWriter(buffer)"), "new Utf8JsonWriter(buffer)"),
            (LineOf(source, "x.Name"), "x.Name"),
            (LineOf(source, "y.Name"), "y.Name"),
        ]);
        await Assert.That(result.Ids.Distinct().ToList()).IsEquivalentTo([BfiCatalog.Bfi022]);
    }

    /// <summary>
    /// The double allocation of <c>DurableWorkflowDocuments.ReadValue</c> and the thread-static counting writer of
    /// <c>WireJson</c>, both as the tree has them, fail under the repository scope.
    /// </summary>
    [Test]
    public async Task TheClonedRootAndTheCountingWriterOfTheTreeFailUnderTheRepositoryScope()
    {
        const string source = """
            using System;
            using System.Buffers;
            using System.Text.Json;

            namespace Bifrost.Durable.Workflow;

            internal sealed record StoredDocument(string Json, JsonElement? Payload)
            {
                internal JsonElement ReadValue()
                {
                    if (string.IsNullOrEmpty(this.Json))
                    {
                        return this.Payload is { ValueKind: not JsonValueKind.Undefined } payload
                            ? payload.Clone()
                            : JsonDocument.Parse("null").RootElement.Clone();
                    }

                    using var document = JsonDocument.Parse(this.Json);
                    return document.RootElement.Clone();
                }
            }

            public static class WireJson
            {
                [ThreadStatic]
                private static CountingBufferWriter? t_countingBuffer;

                [ThreadStatic]
                private static Utf8JsonWriter? t_countingWriter;

                private sealed class CountingBufferWriter : IBufferWriter<byte>
                {
                    private readonly byte[] scratch = new byte[2048];

                    public void Advance(int count)
                    {
                    }

                    public Memory<byte> GetMemory(int sizeHint = 0) => this.scratch;

                    public Span<byte> GetSpan(int sizeHint = 0) => this.scratch;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, RepositoryBlock(), sourcePath: "src/Bifrost.Durable/Workflow/Coordinator/DurableWorkflowDocuments.cs");

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(Read(result).Select(found => (found.Line, found.Text)).OrderBy(found => found.Line).ThenBy(found => found.Text, StringComparer.Ordinal).ToList()).IsEquivalentTo(
        [
            (LineOf(source, ": JsonDocument.Parse("), """JsonDocument.Parse("null")"""),
            (LineOf(source, ": JsonDocument.Parse("), """JsonDocument.Parse("null").RootElement.Clone()"""),
            (LineOf(source, "using var document = JsonDocument.Parse(this.Json);"), "JsonDocument.Parse(this.Json)"),
            (LineOf(source, "return document.RootElement.Clone();"), "document.RootElement.Clone()"),
            (LineOf(source, "t_countingBuffer;"), "t_countingBuffer"),
            (LineOf(source, "t_countingWriter;"), "t_countingWriter"),
        ]);
        await Assert.That(Read(result).Select(found => found.Message)).Contains(message => message.Contains("DetachedJson.ParseElement", StringComparison.Ordinal));
    }

    /// <summary>The canonical owners, at their real names, are valid under the repository scope.</summary>
    [Test]
    public async Task TheCanonicalOwnersAreValidUnderTheRepositoryScope()
    {
        const string source = Usings + """
            namespace Bifrost.Buffers
            {
                internal struct PooledJsonWriterScope
                {
                    [ThreadStatic]
                    private static ArrayBufferWriter<byte>? cachedBuffer;

                    [ThreadStatic]
                    private static Utf8JsonWriter? cachedRelaxedWriter;

                    public static Utf8JsonWriter Rent() => cachedRelaxedWriter ??= new Utf8JsonWriter(cachedBuffer ??= new ArrayBufferWriter<byte>(512));
                }

                internal static class DetachedJson
                {
                    public static JsonElement ParseElement(string json) => JsonDocument.Parse(json).RootElement.Clone();
                }
            }

            namespace Bifrost.Contracts.Buffers
            {
                internal struct PooledJsonWriterScope
                {
                    [ThreadStatic]
                    private static Utf8JsonWriter? cachedWriter;

                    public static Utf8JsonWriter Rent(MemoryStream stream) => cachedWriter ??= new Utf8JsonWriter(stream);
                }
            }

            namespace Bifrost.Buffers
            {
                internal static class CanonicalJson
                {
                    public static void Order(JsonProperty[] rented, int count, IComparer<JsonProperty> canonicalOrder) =>
                        Array.Sort(rented, 0, count, canonicalOrder);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, RepositoryBlock());

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The rule is active for every product project: the block lists each project under <c>src/</c> and no other.
    /// A new product project is outside the rule until it is listed, and this test fails until then.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeActivatesTheRuleForEveryProductProject()
    {
        var listed = Strings(RepositoryRule()["projects"]).Order(StringComparer.Ordinal).ToList();
        var product = Directory.EnumerateDirectories(Path.Combine(RepoRoot.Path, "src"))
            .SelectMany(directory => Directory.EnumerateFiles(directory, "*.csproj"))
            .Select(path => Path.GetFileNameWithoutExtension(path) ?? string.Empty)
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(product.Count).IsGreaterThan(30);
        await Assert.That(listed).IsEquivalentTo(product);
    }

    /// <summary>
    /// Each owner of the repository block is a type that <c>src/</c> declares under that exact name, and the block
    /// has no shared owner list. An owner is not required to resolve in a build, so this is the check that catches a
    /// misspelled or a removed owner.
    /// </summary>
    [Test]
    public async Task EachOwnerOfTheRepositoryScopeIsADeclaredProductType()
    {
        var rule = RepositoryRule();
        var lists = rule["lists"] as JsonObject ?? throw new InvalidOperationException("The repository block has no lists.");
        var settings = rule["settings"] as JsonObject ?? throw new InvalidOperationException("The repository block has no settings.");
        var owners = CanonicalJsonBufferRule.ListNames.SelectMany(name => Strings(lists[name])).ToList();
        var undeclared = owners.Where(owner => !IsDeclaredUnderSrc(owner)).ToList();

        await Assert.That(lists.Select(pair => pair.Key).Order(StringComparer.Ordinal).ToList())
            .IsEquivalentTo(CanonicalJsonBufferRule.ListNames.Order(StringComparer.Ordinal).ToList());
        await Assert.That(Strings(lists["writerOwners"])).IsEquivalentTo(
        [
            "Bifrost.Buffers.PooledJsonWriterScope",
            "Bifrost.Contracts.Buffers.PooledJsonWriterScope",
        ]);
        await Assert.That(Strings(lists["sortOwners"])).IsEquivalentTo(["Bifrost.Buffers.CanonicalJson"]);
        await Assert.That(Strings(lists["detachOwners"])).IsEquivalentTo(["Bifrost.Buffers.DetachedJson"]);
        await Assert.That(undeclared).IsEmpty();
        await Assert.That(Strings(rule["owners"])).IsEmpty();
        await Assert.That(settings.Select(pair => pair.Key).Order(StringComparer.Ordinal).ToList())
            .IsEquivalentTo(CanonicalJsonBufferRule.SettingNames.Order(StringComparer.Ordinal).ToList());
    }

    [Test]
    public async Task RejectsRelaxedJsonWritersUsedForSha256IdentityKey()
    {
        const string source = """
            using System;
            namespace Fixture
            {
                public struct PooledJsonWriterScope : IDisposable
                {
                    public ReadOnlySpan<byte> WrittenSpan => default;
                    public static PooledJsonWriterScope RentRelaxed() => default;
                    public static PooledJsonWriterScope RentValidatedRelaxed() => default;
                    public static PooledJsonWriterScope RentDefaultEscaping() => default;
                    public void Dispose() { }
                }

                public static class Utf8Sha256
                {
                    public static string HexLower(ReadOnlySpan<byte> bytes) => string.Empty;
                }

                public sealed class IdentityHasher
                {
                    public string BadUnvalidatedRelaxedHash()
                    {
                        using var scope = PooledJsonWriterScope.RentRelaxed();
                        return Utf8Sha256.HexLower(scope.WrittenSpan);
                    }

                    public string BadValidatedRelaxedHash()
                    {
                        using var scope = PooledJsonWriterScope.RentValidatedRelaxed();
                        return Utf8Sha256.HexLower(scope.WrittenSpan);
                    }

                    public string GoodDefaultEscapingHash()
                    {
                        using var scope = PooledJsonWriterScope.RentDefaultEscaping();
                        return Utf8Sha256.HexLower(scope.WrittenSpan);
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi022]);
    }

    private static string WithMember(string declaration) => Usings + $$"""
        namespace Fixture;

        public sealed class Probe
        {
            {{declaration}}

            private sealed class WriterHolder
            {
                public Utf8JsonWriter? Writer;
                public ArrayBufferWriter<byte> Buffer = new();
            }

            private sealed class PlainHolder
            {
                public static readonly ArrayBufferWriter<byte> Shared = new();
                public string? Text;
            }
        }

        public sealed class CountingBufferWriter : IBufferWriter<byte>
        {
            private readonly byte[] scratch = new byte[2048];

            public void Advance(int count)
            {
            }

            public Memory<byte> GetMemory(int sizeHint = 0) => this.scratch;

            public Span<byte> GetSpan(int sizeHint = 0) => this.scratch;
        }
        """;

    private static string InMethod(string body) => Usings + $$"""
        namespace Fixture;

        public static class Probe
        {
            public static object? Run(JsonElement element, string json, Utf8JsonWriter writer, JsonDocument held, List<string> other)
            {
                {{body}}
            }

            public static JsonDocument Load(string json) => throw new NotSupportedException(json);
        }
        """;

    /// <summary>
    /// Builds three types that each hold the code of one clause. With the names in the order writer, sort, detach,
    /// each type is the owner of its own code.
    /// </summary>
    private static string Owners(string writer, string sort, string detach) => Usings + $$"""
        namespace Fixture;

        public struct {{writer}}
        {
            [field: ThreadStatic]
            private static ArrayBufferWriter<byte>? CachedBuffer { get; set; }

            [field: ThreadStatic]
            private static Utf8JsonWriter? CachedWriter { get; set; }

            public static Utf8JsonWriter Rent()
            {
                var buffer = CachedBuffer ??= new ArrayBufferWriter<byte>(512);
                return CachedWriter ??= Slots.SpareWriter ?? new Utf8JsonWriter(buffer);
            }

            private static class Slots
            {
                [ThreadStatic]
                internal static Utf8JsonWriter? SpareWriter;
            }
        }

        public static class {{sort}}
        {
            public static void Order(List<JsonProperty> properties) => properties.Sort(Comparer.Instance);

            public static void Order(JsonProperty[] rented, int count) => Array.Sort(rented, 0, count, Comparer.Instance);

            private sealed class Comparer : IComparer<JsonProperty>
            {
                public static readonly Comparer Instance = new();

                public int Compare(JsonProperty x, JsonProperty y) => StringComparer.Ordinal.Compare(x.Name, y.Name);
            }
        }

        public static class {{detach}}
        {
            public static JsonElement ParseElement(string json)
            {
                using var document = JsonDocument.Parse(json);
                return document.RootElement.Clone();
            }
        }
        """;

    [Test]
    public async Task AllocatedEncodingGetBytesFeedingJsonReadersOrParsersFailsOutsideUtf16ParseOwners()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, """
            "lists": {
              "writerOwners": ["Fixture.PooledJsonWriterScope"],
              "sortOwners": ["Fixture.CanonicalJsonDigest"],
              "detachOwners": ["Fixture.DetachedJson"],
              "utf16ParseOwners": ["Fixture.AuthoringLoader"]
            }
            """);

        const string source = """
            using System;
            using System.Text;
            using System.Text.Json;

            namespace Fixture;

            public static class DetachedJson
            {
                public static JsonElement ParseElement(ReadOnlySpan<byte> utf8) => default;
            }

            public static class HotMemoizer
            {
                public static JsonTokenType DirectReader(string json)
                {
                    var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
                    reader.Read();
                    return reader.TokenType;
                }

                public static JsonElement LocalReader(string json)
                {
                    byte[] utf8 = Encoding.UTF8.GetBytes(json);
                    var reader = new Utf8JsonReader(utf8);
                    return JsonElement.ParseValue(ref reader);
                }

                public static JsonDocument DirectDocParse(string json) =>
                    JsonDocument.Parse(Encoding.UTF8.GetBytes(json));

                public static JsonElement LocalDetachedParse(string json)
                {
                    var bytes = Encoding.UTF8.GetBytes(json);
                    return DetachedJson.ParseElement(bytes.AsSpan());
                }

                public static JsonTokenType AliasedSpanReader(string json)
                {
                    var bytes = Encoding.UTF8.GetBytes(json);
                    var span = bytes.AsSpan();
                    var reader = new Utf8JsonReader(span);
                    reader.Read();
                    return reader.TokenType;
                }

                public static (byte[] Stored, JsonElement Parsed) LegalSharedBytes(string json)
                {
                    byte[] payload = Encoding.UTF8.GetBytes(json);
                    return (payload, DetachedJson.ParseElement(payload));
                }

                public static JsonTokenType LegalStackSpanReader(string json)
                {
                    Span<byte> buffer = stackalloc byte[256];
                    int written = Encoding.UTF8.GetBytes(json.AsSpan(), buffer);
                    var reader = new Utf8JsonReader(buffer[..written]);
                    reader.Read();
                    return reader.TokenType;
                }
            }

            public static class AuthoringLoader
            {
                public static JsonDocument Allowed(string json) =>
                    JsonDocument.Parse(Encoding.UTF8.GetBytes(json));
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi022,
            BfiCatalog.Bfi022,
            BfiCatalog.Bfi022,
            BfiCatalog.Bfi022,
            BfiCatalog.Bfi022,
        ]);
    }

    private static async Task<Reported> SingleAsync(string source, string at)
    {
        var result = await AnalyzerHarness.RunAsync(source, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022]);
        var reported = Read(result).Single();
        await Assert.That(reported.Line).IsEqualTo(LineOf(source, at));
        return reported;
    }

    private static List<Reported> Read(FixtureResult result) =>
        result.Diagnostics
            .Select(diagnostic => new Reported(
                diagnostic.Location.IsInSource ? diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1 : 0,
                diagnostic.Location.SourceTree is { } tree ? tree.GetText().ToString(diagnostic.Location.SourceSpan) : string.Empty,
                diagnostic.GetMessage(CultureInfo.InvariantCulture)))
            .ToList();

    private static int LineOf(string source, string text)
    {
        var at = source.IndexOf(text, StringComparison.Ordinal);
        return at < 0
            ? throw new InvalidOperationException("The fixture does not contain '" + text + "'.")
            : source.AsSpan(0, at).Count('\n') + 1;
    }

    private static JsonObject RepositoryRule() =>
        JsonNode.Parse(RepositoryScope.Text)?["rules"]?[BfiCatalog.Bfi022] as JsonObject
        ?? throw new InvalidOperationException("The repository scope file has no block for " + BfiCatalog.Bfi022 + ".");

    /// <summary>Returns the repository block of the rule with the fixture project in place of the product projects.</summary>
    private static string RepositoryBlock()
    {
        var block = (JsonObject)RepositoryRule().DeepClone();
        block["projects"] = new JsonArray(AnalyzerHarness.Project);
        return new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi022] = block } }.ToJsonString();
    }

    private static List<string> Strings(JsonNode? array) =>
        array is JsonArray items ? items.Select(item => item?.GetValue<string>() ?? string.Empty).ToList() : [];

    private static bool IsDeclaredUnderSrc(string owner)
    {
        var split = owner.LastIndexOf('.');
        var space = owner[..split];
        var type = owner[(split + 1)..];
        return Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), type + ".cs", SearchOption.AllDirectories)
            .Select(File.ReadAllText)
            .Any(text => text.Contains("namespace " + space + ";", StringComparison.Ordinal)
                && (text.Contains(" class " + type, StringComparison.Ordinal) || text.Contains(" struct " + type, StringComparison.Ordinal)));
    }

    private sealed record Reported(int Line, string Text, string Message);
}
