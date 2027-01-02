using System.Buffers;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Contracts;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

// Reader metadata belongs to the selected executable, never to the portable graph or an incoming signal.
internal sealed class WorkflowSignalCatalog
{
    private readonly FrozenSet<(VersionedKey Workflow, string Name, string Schema)> waits;
    private readonly Dictionary<string, (string Schema, int Version, JsonTypeInfo Reader)> readers = new(StringComparer.Ordinal);

    internal WorkflowSignalCatalog(CompiledService service, object bindings)
    {
        this.source = bindings;
        this.Digest = service.Digest;
        this.waits = service.Transitions.SelectMany(static table => table.Nodes.Values
            .Where(static node => node.Kind == NodeKind.Signal && node.Signal is not null)
            .Select(table, static (table, node) => (table.Key, node.Signal!.SignalName, node.Signal.PayloadSchema))).ToFrozenSet();

        if (bindings is not IEnumerable<(string Name, string Schema, int Version, JsonTypeInfo Reader)> generated)
        {
            return;
        }

        foreach (var (name, schema, version, reader) in generated)
        {
            this.Add(name, schema, version, reader);
        }
    }

    private const string Mapping = "bifrost.signalReaders.v1";
    private readonly object source;
    private FrozenDictionary<string, (string Schema, int Version, JsonTypeInfo Reader)>? frozen;
    private WorkflowActivation? activation;

    internal bool BelongsTo(IContinuationBindings bindings) => this.frozen is not null && ReferenceEquals(this.source, bindings);

    private FrozenDictionary<string, (string Schema, int Version, JsonTypeInfo Reader)> Entries =>
        this.frozen ?? throw new InvalidOperationException("Validate the signal catalog before use.");

    internal bool Matches(WorkflowActivation? candidate) => candidate is not null && ReferenceEquals(this.activation, candidate);

    internal JsonElement Settings(JsonElement settings, ImmutableArray<ActivationComponent> components)
    {
        if (settings.ValueKind != JsonValueKind.Object || settings.TryGetProperty(Mapping, out _))
        {
            throw new ArgumentException("Expected deployment settings without a reserved signal reader component.", nameof(settings));
        }

        if (this.waits.Count == 0)
        {
            return settings;
        }

        using var writerScope = Bifrost.Buffers.PooledJsonWriterScope.RentValidatedRelaxed();
        var writer = writerScope.Writer;
        writer.WriteStartObject();
        foreach (var property in settings.EnumerateObject())
        {
            property.WriteTo(writer);
        }

        writer.WriteStartArray(Mapping);
        foreach (var (workflow, name, schema) in this.waits.OrderBy(w => w.Workflow.Name, StringComparer.Ordinal)
            .ThenBy(w => w.Workflow.Version).ThenBy(w => w.Name, StringComparer.Ordinal).ThenBy(w => w.Schema, StringComparer.Ordinal))
        {
            var entry = this.Entries[name];
            var component = components.SingleOrDefault(schema, static (schema, item) => item.Name == schema)
                ?? throw new InvalidOperationException($"Missing activated signal reader for '{schema}'.");
            writer.WriteStartObject();
            writer.WriteString("workflow", workflow.Name);
            writer.WriteNumber("workflowVersion", workflow.Version);
            writer.WriteString("signal", name);
            writer.WriteString("schema", schema);
            writer.WriteNumber("version", entry.Version);
            writer.WriteString("reader", component.Digest);
            writer.WriteString("shapeV1", ReaderShape.Digest(entry.Reader));
            writer.WriteEndObject();
        }

        writer.WriteEndArray();
        writer.WriteEndObject();
        writer.Flush();
        return Bifrost.Buffers.DetachedJson.ParseElement(writerScope.WrittenSpan);
    }

    // Number nodes on first encounter along sorted wire edges. Back-references close cycles
    // without a recursion cutoff or the inclusion of application type names in the digest.
    private sealed class ReaderShape(BoundedGraphWalk<JsonTypeInfo> pending)
    {
        private readonly Dictionary<JsonTypeInfo, int> indices = new(ReferenceEqualityComparer.Instance);

        private static readonly FrozenDictionary<Type, string> Formats = new Dictionary<Type, string>
        {
            [typeof(bool)] = "boolean", [typeof(string)] = "text", [typeof(char)] = "character",
            [typeof(byte)] = "uint8", [typeof(sbyte)] = "int8", [typeof(short)] = "int16", [typeof(ushort)] = "uint16",
            [typeof(int)] = "int32", [typeof(uint)] = "uint32", [typeof(long)] = "int64", [typeof(ulong)] = "uint64",
            [typeof(Int128)] = "int128", [typeof(UInt128)] = "uint128", [typeof(decimal)] = "decimal",
            [typeof(Half)] = "float16", [typeof(float)] = "float32", [typeof(double)] = "float64",
            [typeof(Guid)] = "uuid", [typeof(Uri)] = "uri", [typeof(Version)] = "version", [typeof(byte[])] = "base64",
            [typeof(DateTime)] = "date-time", [typeof(DateTimeOffset)] = "date-time-offset",
            [typeof(DateOnly)] = "date", [typeof(TimeOnly)] = "time", [typeof(TimeSpan)] = "duration",
            [typeof(JsonElement)] = "json", [typeof(JsonDocument)] = "json-document",
        }.ToFrozenDictionary();

        // Match exact container definitions. A user collection can discard values or reorder
        // them even if it implements a familiar interface and uses the built-in converter.
        private static readonly FrozenDictionary<Type, string> Collections = new Dictionary<Type, string>
        {
            [typeof(List<>)] = "sequence", [typeof(IList<>)] = "sequence", [typeof(IEnumerable<>)] = "sequence",
            [typeof(ICollection<>)] = "sequence", [typeof(IReadOnlyCollection<>)] = "sequence",
            [typeof(IReadOnlyList<>)] = "sequence", [typeof(LinkedList<>)] = "sequence",
            [typeof(ImmutableArray<>)] = "sequence", [typeof(ImmutableList<>)] = "sequence",
            [typeof(IImmutableList<>)] = "sequence", [typeof(Queue<>)] = "sequence",
            [typeof(ImmutableQueue<>)] = "sequence", [typeof(IImmutableQueue<>)] = "sequence",
            [typeof(Stack<>)] = "stack", [typeof(ImmutableStack<>)] = "stack", [typeof(IImmutableStack<>)] = "stack",
            [typeof(HashSet<>)] = "set", [typeof(ISet<>)] = "set", [typeof(IReadOnlySet<>)] = "set",
            [typeof(SortedSet<>)] = "sorted-set", [typeof(ImmutableSortedSet<>)] = "sorted-set",
            [typeof(ImmutableHashSet<>)] = "hash-ordered-set", [typeof(IImmutableSet<>)] = "hash-ordered-set",
            [typeof(Dictionary<,>)] = "map", [typeof(IDictionary<,>)] = "map", [typeof(IReadOnlyDictionary<,>)] = "map",
            [typeof(SortedDictionary<,>)] = "sorted-map", [typeof(ImmutableSortedDictionary<,>)] = "sorted-map",
            [typeof(ImmutableDictionary<,>)] = "hash-ordered-map", [typeof(IImmutableDictionary<,>)] = "hash-ordered-map",
        }.ToFrozenDictionary();

        internal static string Digest(JsonTypeInfo root)
        {
            using var readers = BoundedGraphWalk<JsonTypeInfo>.Create(ReferenceEqualityComparer.Instance, maxVisited: 4096);
            var graph = new ReaderShape(readers);
            graph.Index(root);
            using var writerScope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
            var writer = writerScope.Writer;
            writer.WriteStartArray();
            while (readers.TryDequeueBfs(out var reader))
            {
                graph.WriteNode(writer, reader);
            }

            writer.WriteEndArray();
            writer.Flush();
            return Bifrost.Buffers.Utf8Sha256.HexLower(writerScope.WrittenSpan);
        }

        private int Index(JsonTypeInfo reader)
        {
            if (this.indices.TryGetValue(reader, out int index))
            {
                return index;
            }

            if (!pending.TryEnqueue(reader))
            {
                throw Unsupported();
            }

            index = this.indices.Count;
            this.indices.Add(reader, index);
            return index;
        }

        private void WriteNode(Utf8JsonWriter writer, JsonTypeInfo reader)
        {
            var options = reader.Options;
            if (reader.PolymorphismOptions is not null || options.ReferenceHandler is not null
                || (reader.KeyType is not null && options.DictionaryKeyPolicy is not null))
            {
                throw Unsupported();
            }

            writer.WriteStartObject();
            writer.WriteNumber("numbers", (int)(reader.NumberHandling ?? options.NumberHandling));
            writer.WriteBoolean("caseInsensitive", options.PropertyNameCaseInsensitive);
            writer.WriteBoolean("fields", options.IncludeFields);
            writer.WriteNumber("ignore", (int)options.DefaultIgnoreCondition);
            writer.WriteBoolean("ignoreReadonlyFields", options.IgnoreReadOnlyFields);
            writer.WriteBoolean("ignoreReadonlyProperties", options.IgnoreReadOnlyProperties);
            writer.WriteNumber("unmapped", (int)(reader.UnmappedMemberHandling ?? options.UnmappedMemberHandling));
            writer.WriteBoolean("requiredParameters", options.RespectRequiredConstructorParameters);
            writer.WriteBoolean("respectNullable", options.RespectNullableAnnotations);
            writer.WriteBoolean("duplicates", options.AllowDuplicateProperties);
            writer.WriteBoolean("trailingCommas", options.AllowTrailingCommas);
            writer.WriteNumber("comments", (int)options.ReadCommentHandling);
            writer.WriteNumber("maxDepth", options.MaxDepth);
            writer.WriteBoolean("valueType", reader.Type.IsValueType);
            if (reader.Converter is IWorkflowUnionReader union)
            {
                this.WriteUnion(writer, union);
            }
            else if (Nullable.GetUnderlyingType(reader.Type) is { } underlying)
            {
                writer.WriteNumber("nullable", this.Index(options.GetTypeInfo(underlying)));
            }
            else if (Formats.TryGetValue(reader.Type, out var format))
            {
                writer.WriteString("format", format);
            }
            else if (reader.ElementType is { } element)
            {
                writer.WriteString("collection", ResolveCollectionKind(reader.Type));
                if (reader.KeyType is { } key)
                {
                    writer.WriteNumber("key", this.Index(options.GetTypeInfo(key)));
                }

                writer.WriteNumber("element", this.Index(options.GetTypeInfo(element)));
            }
            else if (reader.Kind == JsonTypeInfoKind.Object)
            {
                this.WriteMembers(writer, reader);
            }
            else
            {
                throw Unsupported();
            }

            writer.WriteEndObject();
        }

        private static string ResolveCollectionKind(Type type)
        {
            if (type.IsSZArray)
            {
                return "sequence";
            }

            if (type.IsGenericType && Collections.TryGetValue(type.GetGenericTypeDefinition(), out var semantics))
            {
                return semantics;
            }

            throw Unsupported();
        }

        private void WriteMembers(Utf8JsonWriter writer, JsonTypeInfo reader)
        {
            writer.WriteStartArray("members");
            foreach (var member in reader.Properties.Where(m => m.Get is not null || m.Set is not null)
                .OrderBy(m => m.Name, StringComparer.Ordinal))
            {
                this.WriteMember(writer, reader, member);
            }

            writer.WriteEndArray();
        }

        private void WriteMember(Utf8JsonWriter writer, JsonTypeInfo reader, JsonPropertyInfo member)
        {
            writer.WriteStartObject();
            writer.WriteString("name", member.Name);
            writer.WriteBoolean("required", member.IsRequired);
            writer.WriteBoolean("extension", member.IsExtensionData);
            writer.WriteBoolean("get", member.Get is not null);
            writer.WriteBoolean("set", member.Set is not null);
            writer.WriteBoolean("getNullable", member.IsGetNullable);
            writer.WriteBoolean("setNullable", member.IsSetNullable);
            writer.WriteBoolean("parameter", member.AssociatedParameter is not null);
            if (member.AssociatedParameter is { } parameter)
            {
                writer.WriteBoolean("parameterNullable", parameter.IsNullable);
                if (parameter.HasDefaultValue)
                {
                    WriteDefault(writer, parameter.DefaultValue);
                }
            }

            writer.WriteNumber("numbers", (int)(member.NumberHandling ?? reader.NumberHandling ?? reader.Options.NumberHandling));
            writer.WriteNumber("creation", (int)(member.ObjectCreationHandling ?? reader.PreferredPropertyObjectCreationHandling
                ?? reader.Options.PreferredObjectCreationHandling));
            if (member.CustomConverter is IWorkflowUnionReader union)
            {
                this.WriteUnion(writer, union);
            }
            else if (member.CustomConverter is null)
            {
                writer.WriteNumber("reader", this.Index(reader.Options.GetTypeInfo(member.PropertyType)));
            }
            else
            {
                throw Unsupported();
            }

            writer.WriteEndObject();
        }

        // Missing, null and literal defaults are different reader behaviors. Preserve exact
        // floating-point and decimal representations without consulting the host culture.
        private static void WriteDefault(Utf8JsonWriter writer, object? value)
        {
            writer.WriteString("default", value switch
            {
                null => null,
                string text => text,
                bool flag => flag ? "true" : "false",
                char character => ((int)character).ToString(CultureInfo.InvariantCulture),
                byte or sbyte or short or ushort or int or uint or long or ulong => Convert.ToString(value, CultureInfo.InvariantCulture),
                float single => BitConverter.SingleToInt32Bits(single).ToString(CultureInfo.InvariantCulture),
                double number => BitConverter.DoubleToInt64Bits(number).ToString(CultureInfo.InvariantCulture),
                decimal amount => string.Join(",", decimal.GetBits(amount).Select(part => part.ToString(CultureInfo.InvariantCulture))),
                DateTime date => date.ToString("O", CultureInfo.InvariantCulture),
                _ => throw Unsupported(),
            });
        }

        private void WriteUnion(Utf8JsonWriter writer, IWorkflowUnionReader union)
        {
            writer.WriteStartArray("unionV1");
            foreach (var item in union.CaseContracts.OrderBy(item => item.Tag, StringComparer.Ordinal))
            {
                writer.WriteStartObject();
                writer.WriteString("tag", item.Tag);
                writer.WriteString("schema", item.Schema);
                writer.WriteNumber("reader", this.Index(item.Reader));
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }

        private static InvalidOperationException Unsupported() =>
            new("BF119: Cannot verify the JSON shape of this signal reader. Use a supported wire shape or retain its original deployment.");
    }

    internal WorkflowActivation Activate(CompiledService service, IActivatedContinuationBindings bindings,
        ImmutableArray<ActivatedJobExecutable> workers, JsonElement settings, string? legacyProof)
    {
        if (this.activation is not null || !ReferenceEquals(this.source, bindings) || service.Digest != this.Digest)
        {
            throw new InvalidOperationException("The signal catalog must belong to this exact deployment.");
        }

        this.Validate();
        var components = bindings.Readers;
        var pinned = this.Settings(settings, components);
        var manifest = ActivationManifest.Create(service.Coordinator, service.Worker, bindings.ArtifactDigest,
            bindings.Bindings, components, workers, pinned);
        if (legacyProof is not null)
        {
            if (this.waits.Count == 0 || legacyProof != manifest.Identity)
            {
                throw new InvalidOperationException("The retained signal reader evidence does not match the deployment.");
            }

            manifest = ActivationManifest.Create(service.Coordinator, service.Worker, bindings.ArtifactDigest,
                bindings.Bindings, components, workers, settings);
        }

        return this.activation = new WorkflowActivation(manifest, service, bindings);
    }

    internal string Digest { get; }

    // Mutable options return uncached metadata. Resolve the root after freezing so recursive
    // references see the same node as a registration made from already-frozen options.
    internal void Add<TPayload>(WorkflowSignal<TPayload> signal, JsonSerializerOptions serializers)
    {
        if (serializers.TypeInfoResolver is null)
        {
            throw new NotSupportedException("Signal readers require an explicit JSON metadata resolver.");
        }

        serializers.MakeReadOnly();
        this.Add(signal.Name, signal.Contract.Schema, signal.Contract.Version, serializers.GetTypeInfo(typeof(TPayload)));
    }

    internal void Validate()
    {
        if (this.frozen is not null)
        {
            return;
        }

        foreach (var (workflow, name, schema) in this.waits)
        {
            if (!this.readers.TryGetValue(name, out var entry) || entry.Schema != schema)
            {
                throw new InvalidOperationException(
                    $"Register a reader for signal '{name}' with schema '{schema}' in workflow '{workflow.Name}@{workflow.Version}'.");
            }
        }

        foreach (var entry in this.readers.Values)
        {
            HostPreflight.ValidateSerializerContract(entry.Reader);
        }

        if (this.source is WorkflowActivation original)
        {
            if (!this.IsCompatibleRetainedActivation(original))
            {
                throw new InvalidOperationException("Retain the original deployment to serve this signal reader.");
            }

            this.activation = original;
        }

        this.frozen = this.readers.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private bool IsCompatibleRetainedActivation(WorkflowActivation original)
    {
        if (original.Manifest.GraphDigest != this.Digest || original.Manifest.EffectiveSettings.TryGetProperty(Mapping, out _))
        {
            return false;
        }

        var coordinatorReaders = original.Manifest.CoordinatorReaders;
        foreach (var entry in this.readers.Values)
        {
            if (!IsCompatibleRetainedReader(entry, coordinatorReaders))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsCompatibleRetainedReader(
        (string Schema, int Version, JsonTypeInfo Reader) entry,
        ImmutableArray<ActivationComponent> coordinatorReaders)
    {
        var options = entry.Reader.Options;
        if (entry.Version != 1
            || options.PropertyNamingPolicy != JsonNamingPolicy.CamelCase
            || !options.PropertyNameCaseInsensitive
            || options.Converters.Count != 0
            || options.NumberHandling != System.Text.Json.Serialization.JsonNumberHandling.AllowReadingFromString)
        {
            return false;
        }

        return coordinatorReaders.Any(entry, static (entry, pin) => pin.Name == entry.Schema);
    }

    internal bool TryResolve<TPayload>(VersionedKey workflow, WorkflowSignal<TPayload> signal,
        [NotNullWhen(true)] out JsonTypeInfo<TPayload>? reader)
    {
        ArgumentNullException.ThrowIfNull(signal);
        if (this.waits.Contains((workflow, signal.Name, signal.Contract.Schema)) &&
            this.Entries.TryGetValue(signal.Name, out var entry) &&
            entry.Schema == signal.Contract.Schema && entry.Version == signal.Contract.Version &&
            entry.Reader is JsonTypeInfo<TPayload> typed)
        {
            reader = typed;
            return true;
        }

        reader = null;
        return false;
    }

    private void Add(string name, string schema, int version, JsonTypeInfo reader)
    {
        if (this.frozen is not null || version < 1)
        {
            throw new InvalidOperationException("A validated signal catalog cannot change and versions must be positive.");
        }

        if (this.readers.Values.Any((schema, version, reader), static (state, entry) => entry.Schema == state.schema && (entry.Reader.Type != state.reader.Type || entry.Version != state.version))
            || !this.readers.TryAdd(name, (schema, version, reader)))
        {
            throw new InvalidOperationException($"Ambiguous payload reader for signal '{name}' and schema '{schema}'.");
        }
    }
}
