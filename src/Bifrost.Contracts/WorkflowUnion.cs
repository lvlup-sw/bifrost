using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Bifrost.Contracts;

/// <summary>Lets host preflight inspect the actual readers covered by the converter's registered tags and schemas.</summary>
internal interface IWorkflowUnionReader
{
    IEnumerable<(string Tag, string Schema, JsonTypeInfo Reader)> CaseContracts { get; }

    IEnumerable<JsonTypeInfo> CaseReaders => CaseContracts.Select(item => item.Reader);
}

/// <summary>Encodes a business decision with a stable case tag and schema independent of its CLR representation.</summary>
/// <typeparam name="TUnion">The native union or its value-type equivalent.</typeparam>
public abstract class WorkflowUnionConverter<TUnion> : JsonConverter<TUnion>, IWorkflowUnionReader
    where TUnion : struct
{
    private readonly Func<TUnion, object?> unwrap;
    private readonly Dictionary<string, Case> byTag = new(StringComparer.Ordinal);
    private readonly Dictionary<Type, Case> byType = [];

    IEnumerable<(string Tag, string Schema, JsonTypeInfo Reader)> IWorkflowUnionReader.CaseContracts =>
        byTag.Values.Select(item => (item.Tag, item.Schema, item.Metadata));

    /// <summary>Registers one stable identity and one typed codec per case.</summary>
    /// <param name="unwrap">Extracts the active case, or null for an uninitialized decision.</param>
    /// <param name="cases">Cases built with <see cref="Define{TCase}"/>.</param>
    protected WorkflowUnionConverter(Func<TUnion, object?> unwrap, params Case[] cases)
    {
        ArgumentNullException.ThrowIfNull(unwrap);
        ArgumentNullException.ThrowIfNull(cases);
        this.unwrap = unwrap;
        if (cases.Length < 2)
        {
            throw new ArgumentException("Declare at least two union cases.", nameof(cases));
        }

        foreach (var item in cases)
        {
            if (item is null || !byTag.TryAdd(item.Tag, item) || !byType.TryAdd(item.CaseType, item))
            {
                throw new ArgumentException("Each case requires a unique tag and CLR type.", nameof(cases));
            }
        }
    }

    /// <summary>A case registration owned by the application's converter.</summary>
    protected sealed class Case
    {
        internal Case(string tag, string schema, JsonTypeInfo metadata, Func<JsonElement, TUnion> read, Func<object, JsonElement> write)
        {
            Tag = tag;
            Schema = schema;
            Metadata = metadata;
            Read = read;
            Write = write;
        }

        internal string Tag { get; }
        internal string Schema { get; }
        internal Type CaseType => Metadata.Type;
        internal JsonTypeInfo Metadata { get; }
        internal Func<JsonElement, TUnion> Read { get; }
        internal Func<object, JsonElement> Write { get; }
    }

    /// <summary>Associates an object schema and its JSON metadata with one business decision.</summary>
    /// <typeparam name="TCase">The concrete case record.</typeparam>
    /// <param name="tag">The case-sensitive discriminator.</param>
    /// <param name="schema">The versioned payload schema ID.</param>
    /// <param name="metadata">Case-sensitive metadata that rejects unmapped properties.</param>
    /// <param name="wrap">Constructs the decision from the case.</param>
    /// <param name="validate">Checks the application's case invariants on reads and writes.</param>
    /// <returns>A registration for this converter.</returns>
    protected static Case Define<TCase>(string tag, string schema, JsonTypeInfo<TCase> metadata,
        Func<TCase, TUnion> wrap, Predicate<TCase> validate) where TCase : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tag);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(wrap);
        ArgumentNullException.ThrowIfNull(validate);
        if (metadata.Kind != JsonTypeInfoKind.Object || metadata.Options.PropertyNameCaseInsensitive ||
            (metadata.UnmappedMemberHandling ?? metadata.Options.UnmappedMemberHandling) != JsonUnmappedMemberHandling.Disallow)
        {
            throw new ArgumentException("Use case-sensitive object metadata that disallows unknown members.", nameof(metadata));
        }

        TCase Check(TCase? value) => value is not null && validate(value)
            ? value
            : throw new JsonException($"Invalid payload for union case '{tag}'.");

        return new(tag, schema, metadata,
            payload => wrap(Check(payload.Deserialize(metadata))),
            value => JsonSerializer.SerializeToElement(Check((TCase)value), metadata));
    }

    /// <inheritdoc/>
    public sealed override bool HandleNull => true;

    /// <inheritdoc/>
    public sealed override TUnion Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var root = JsonElement.ParseValue(ref reader);
        WireJson.ValidateOpaqueElement(root);
        if (root.ValueKind != JsonValueKind.Object || root.EnumerateObject().Count() != 4 ||
            !root.TryGetProperty("version", out var version) || version.ValueKind != JsonValueKind.Number || version.GetDouble() != 1 ||
            !root.TryGetProperty("tag", out var tag) || tag.ValueKind != JsonValueKind.String || !byTag.TryGetValue(tag.GetString()!, out var item) ||
            !root.TryGetProperty("schema", out var schema) || schema.ValueKind != JsonValueKind.String || schema.GetString() != item.Schema ||
            !root.TryGetProperty("value", out var payload) || payload.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException("Expected a version 1 union with a registered tag, matching schema and object value.");
        }

        var result = item.Read(payload);
        return unwrap(result)?.GetType() == item.CaseType
            ? result
            : throw new JsonException($"The union factory returned a different case for '{item.Tag}'.");
    }

    /// <inheritdoc/>
    public sealed override void Write(Utf8JsonWriter writer, TUnion value, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(writer);
        if (unwrap(value) is not { } active || !byType.TryGetValue(active.GetType(), out var item))
        {
            throw new JsonException("An uninitialized or unregistered union case cannot be persisted.");
        }

        var payload = item.Write(active);
        WireJson.ValidateOpaqueElement(payload);
        writer.WriteStartObject();
        writer.WriteNumber("version", 1);
        writer.WriteString("tag", item.Tag);
        writer.WriteString("schema", item.Schema);
        writer.WritePropertyName("value");
        payload.WriteTo(writer);
        writer.WriteEndObject();
    }
}
