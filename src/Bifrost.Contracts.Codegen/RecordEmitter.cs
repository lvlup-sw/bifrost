// =============================================================================
// <copyright file="RecordEmitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Bifrost.Contracts.Codegen;

/// <summary>
/// Emits C# contracts from TypeSpec-emitted JSON Schema documents:
/// <list type="bullet">
///   <item>object schemas → a <c>sealed record</c> with <c>{ get; init; }</c>
///   members and <see cref="IReadOnlyList{T}"/> collections (INV-6 / INV-7);</item>
///   <item>string-enum schemas → a C# <c>enum</c> with a generated exact-token
///   converter, so only the schema's ordinal wire strings round-trip (including
///   <c>@encodedName</c> / kebab-case / snake_case wire names);</item>
/// </list>
/// The emitter reads the raw JSON directly (rather than relying on a third-party
/// resolver) so cross-file <c>$ref</c>s resolve to the correct generated type by
/// document name. Open objects (e.g. <c>Record&lt;unknown&gt;</c>) carry no
/// members and are intentionally not emitted as records — they surface as
/// <c>object</c>-typed payload properties on their referrers.
/// </summary>
public static class RecordEmitter
{
    private const string Namespace = "Bifrost.Contracts.Generated";
    private const string ContainsNonWhitespacePattern = "\\S";

    /// <summary>Generates records/enums for every <c>*.json</c> schema in <paramref name="schemasDir"/>.</summary>
    /// <param name="schemasDir">Directory containing emitted JSON Schema documents.</param>
    /// <param name="outputDir">Directory the <c>*.g.cs</c> files are written to.</param>
    /// <returns>Process exit code (0 on success).</returns>
    public static Task<int> RunAsync(string schemasDir, string outputDir) =>
        RunAsync(schemasDir, outputDir, []);

    // Clean stale generated files so deletions in TypeSpec propagate.
    //
    // The AGWF catalog schemas (the AgwfCode enum + the AgwfEntry* data
    // models) are owned by AgwfCatalogEmitter, not the general record/enum
    // pass: it emits the enum with *symbolic* member names (the AgwfEntry*
    // files are pure data carriers, not consumer-facing C# types). Exclude
    // them here so they never surface as ordinary records/enums.
    //
    // First pass — classify every document so $ref targets resolve to the
    // right generated kind (enum vs record vs open-object).
    //
    // Second pass — index every discriminated-union arm to the union it
    // belongs to (and the discriminator value its `kind` const carries), so
    // the arm record can be emitted as a derived type of the union base and
    // System.Text.Json polymorphism round-trips on `kind`.
    //
    // open object / scalar alias: not a standalone type.
    //
    // #221: project every closed string enum's wire vocabulary into a
    // netstandard2.0-safe constants file, so the isolated import front-end
    // can fail a wire slot closed against the real set without referencing
    // this assembly or re-typing the values. Derived from the same
    // classification pass, so a member added in TypeSpec lands here without
    // an emitter edit.
    //
    // AGWF single-source catalog (#52): emit the AgwfCode enum (symbolic
    // member names), the canonical agwf-catalog.json data artifact, and the
    // docs/diagnostics/agwf.md reference from the AgwfEntry* schema consts.

    /// <summary>
    /// Generates the stable Contracts records, then invokes downstream
    /// extensions over the same canonical schema set.
    /// </summary>
    internal static async Task<int> RunAsync(
        string schemasDir,
        string outputDir,
        IReadOnlyList<ISchemaEmissionExtension> extensions)
    {
        if (!Directory.Exists(schemasDir))
        {
            await Console.Error.WriteLineAsync($"schemas dir not found: {schemasDir}");
            return 1;
        }

        Directory.CreateDirectory(outputDir);

        foreach (var stale in Directory.GetFiles(outputDir, "*.g.cs"))
        {
            File.Delete(stale);
        }

        var schemaFiles = Directory.GetFiles(schemasDir, "*.json")
            .Where(f => !IsAgwfCatalogSchema(Path.GetFileName(f)))
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToList();

        var docs = new Dictionary<string, SchemaDoc>(StringComparer.Ordinal);
        var familyOf = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var schemaFile in schemaFiles)
        {
            var fileName = Path.GetFileName(schemaFile);
            var text = await File.ReadAllTextAsync(schemaFile);
            ExpandSchemaFile(fileName, text, docs, familyOf);
        }

        var armToUnion = BuildArmIndex(docs);

        var familySources = new SortedDictionary<string, List<GeneratedSource>>(StringComparer.Ordinal);
        foreach (var doc in docs.Values)
        {
            GeneratedSource? source = doc.Kind switch
            {
                SchemaKind.Enum => EmitEnum(doc),
                SchemaKind.DiscriminatedUnion => EmitUnionBase(doc, docs),
                SchemaKind.StructuralUnion => EmitStructuralUnion(doc, docs),
                SchemaKind.Record => EmitRecord(doc, docs, armToUnion),
                _ => null,
            };

            if (source is null)
            {
                continue;
            }

            if (familyOf.TryGetValue(doc.FileName, out var family))
            {
                AddFamilySource(familySources, family, source);
                continue;
            }

            await File.WriteAllTextAsync(
                Path.Combine(outputDir, doc.TypeName + ".g.cs"), Compose([source]));
        }

        foreach (var (family, members) in familySources)
        {
            await File.WriteAllTextAsync(
                Path.Combine(outputDir, ToPascalCase(family) + ".g.cs"), Compose(members));
        }

        await WireEnumVocabularyEmitter.WriteAsync(
            docs.Values
                .Where(d => d.Kind == SchemaKind.Enum)
                .Select(d => new WireEnumVocabularyEmitter.EnumVocabulary(d.TypeName, d.EnumValues))
                .ToList(),
            outputDir);

        var exitCode = await AgwfCatalogEmitter.RunAsync(schemasDir, outputDir);
        if (exitCode != 0)
        {
            return exitCode;
        }

        foreach (var extension in extensions)
        {
            exitCode = await extension.EmitAsync(schemasDir);
            if (exitCode != 0)
            {
                return exitCode;
            }
        }

        return 0;
    }

    private static void ExpandSchemaFile(
        string fileName,
        string text,
        Dictionary<string, SchemaDoc> docs,
        Dictionary<string, string> familyOf)
    {
        foreach (var (memberFile, family, root) in ContractFamilies.Expand(fileName, text))
        {
            using var parsed = JsonDocument.Parse(root);
            if (!docs.TryAdd(memberFile, SchemaDoc.Classify(memberFile, parsed.RootElement)))
            {
                throw new InvalidOperationException($"{fileName}: member {memberFile} is declared twice.");
            }

            if (family is not null)
            {
                familyOf[memberFile] = family;
            }
        }
    }

    private static void AddFamilySource(
        SortedDictionary<string, List<GeneratedSource>> familySources,
        string family,
        GeneratedSource source)
    {
        if (!familySources.TryGetValue(family, out var members))
        {
            members = [];
            familySources[family] = members;
        }

        members.Add(source);
    }

    /// <summary>
    /// True for the AGWF catalog schemas owned by <see cref="AgwfCatalogEmitter"/>
    /// (the <c>AgwfCode</c> enum and every <c>AgwfEntry*</c> data model).
    /// </summary>
    private static bool IsAgwfCatalogSchema(string fileName) =>
        string.Equals(fileName, AgwfCatalogEmitter.EnumSchemaFileName, StringComparison.Ordinal)
        || fileName.StartsWith(AgwfCatalogEmitter.EntryPrefix, StringComparison.Ordinal);

    /// <summary>
    /// Maps each union-arm document name to the union it belongs to: the union's
    /// generated base type name, the discriminator property's wire name, and the
    /// discriminator value the arm pins. Arms not part of any union are absent
    /// from the map.
    /// </summary>
    private static IReadOnlyDictionary<string, ArmBinding> BuildArmIndex(
        IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        var index = new Dictionary<string, ArmBinding>(StringComparer.Ordinal);
        foreach (var doc in docs.Values)
        {
            if (doc.Kind is not (SchemaKind.DiscriminatedUnion or SchemaKind.StructuralUnion))
            {
                continue;
            }

            var discriminatorName = doc.Kind == SchemaKind.StructuralUnion ? null : ResolveDiscriminatorName(doc, docs);
            if (doc.Kind == SchemaKind.StructuralUnion)
            {
                ValidateStructuralUnion(doc, docs);
            }

            IndexUnionArms(index, doc, docs, discriminatorName);
        }

        return index;
    }

    private static void IndexUnionArms(
        Dictionary<string, ArmBinding> index,
        SchemaDoc doc,
        IReadOnlyDictionary<string, SchemaDoc> docs,
        string? discriminatorName)
    {
        foreach (var armFile in doc.UnionArmRefs)
        {
            if (!docs.TryGetValue(armFile, out var arm))
            {
                continue;
            }

            if (doc.Kind == SchemaKind.StructuralUnion)
            {
                if (arm.Kind != SchemaKind.Record || !arm.Closed)
                {
                    throw new InvalidOperationException($"Structural union {doc.TypeName} requires closed object arms.");
                }

                index[armFile] = new ArmBinding(doc.TypeName, null, null);
                continue;
            }

            var discriminator = FindDiscriminatorConst(arm, discriminatorName);
            if (discriminator is not null)
            {
                index[armFile] = new ArmBinding(doc.TypeName, discriminatorName, discriminator);
            }
        }
    }

    private static string? FindDiscriminatorConst(SchemaDoc arm, string? discriminatorName)
    {
        foreach (var property in arm.Properties)
        {
            if (string.Equals(property.WireName, discriminatorName, StringComparison.Ordinal))
            {
                return property.ConstValue;
            }
        }

        return null;
    }

    // Candidate = a property pinned to a const on EVERY arm.

    /// <summary>
    /// Resolves the discriminator property's wire name for a union: the property
    /// every arm pins with a <c>const</c> literal. Prefers <c>kind</c> when
    /// present (the workflow-IR convention); otherwise picks the single
    /// const-pinned property common to all arms (e.g. <c>mode</c> for
    /// <c>Enforcement</c>). This keeps the emitter union-agnostic rather than
    /// hard-coding one discriminator name.
    /// </summary>
    private static string ResolveDiscriminatorName(
        SchemaDoc union, IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        var arms = union.UnionArmRefs
            .Select(f => docs.TryGetValue(f, out var a) ? a : null)
            .Where(a => a is not null)
            .Select(a => a!)
            .ToList();

        if (arms.Count == 0)
        {
            return "kind";
        }

        bool PinnedOnAllArms(string wireName) => arms.All(a =>
            a.Properties.Any(p =>
                string.Equals(p.WireName, wireName, StringComparison.Ordinal) && p.ConstValue is not null));

        if (PinnedOnAllArms("kind"))
        {
            return "kind";
        }

        var candidates = arms[0].Properties
            .Where(p => p.ConstValue is not null)
            .Select(p => p.WireName)
            .Where(PinnedOnAllArms)
            .Distinct(StringComparer.Ordinal)
            .ToList();

        return candidates.Count == 1 ? candidates[0]
            : throw new InvalidOperationException($"{union.TypeName}: no shared discriminator; declare a supported structural oneOf union.");
    }

    /// <summary>
    /// Emits the union base as an abstract record carrying the
    /// <c>[JsonPolymorphic]</c> discriminator and one <c>[JsonDerivedType]</c>
    /// per arm, so a serialized arm round-trips through the base-typed property
    /// (e.g. <c>WorkflowDefinitionV1.Steps</c>).
    /// </summary>
    private static GeneratedSource EmitUnionBase(SchemaDoc doc, IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        var sb = new StringBuilder();
        string[] usings = ["System.Text.Json.Serialization"];

        if (!string.IsNullOrEmpty(doc.Description))
        {
            AppendXmlDoc(sb, doc.Description!, indent: string.Empty);
        }

        var discriminatorName = ResolveDiscriminatorName(doc, docs);
        sb.Append("[JsonPolymorphic(TypeDiscriminatorPropertyName = \"")
          .Append(discriminatorName).AppendLine("\")]");
        foreach (var armFile in doc.UnionArmRefs)
        {
            if (!docs.TryGetValue(armFile, out var arm))
            {
                continue;
            }

            var discriminator = arm.Properties
                .FirstOrDefault(p => string.Equals(p.WireName, discriminatorName, StringComparison.Ordinal))
                ?.ConstValue;
            if (discriminator is null)
            {
                continue;
            }

            sb.Append("[JsonDerivedType(typeof(").Append(arm.TypeName)
              .Append("), \"").Append(discriminator).AppendLine("\")]");
        }

        sb.Append("public abstract record ").Append(doc.TypeName).AppendLine(";");
        return new GeneratedSource(usings, sb.ToString());
    }

    private static void ValidateStructuralUnion(SchemaDoc union, IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        var arms = union.UnionArmRefs.Select(name => docs[name]).ToArray();
        if (arms.Length < 2 || arms.Any(arm => !arm.Closed || !arm.Properties.Any(p => p.Required)))
        {
            throw new InvalidOperationException($"{union.TypeName}: structural unions require closed arms with required keys.");
        }

        static bool Excludes(SchemaDoc left, SchemaDoc right) => left.Properties.Where(p => p.Required).Any(p =>
            !right.Properties.Any(q => q.WireName == p.WireName)
            || right.Properties.Any(q => q.WireName == p.WireName && q.Required
                && p.ConstValue is not null && q.ConstValue is not null && p.ConstValue != q.ConstValue));

        for (var i = 0; i < arms.Length; i++)
        {
            for (var j = i + 1; j < arms.Length; j++)
            {
                if (!Excludes(arms[i], arms[j]) && !Excludes(arms[j], arms[i]))
                {
                    throw new InvalidOperationException($"{union.TypeName}: overlapping oneOf arms are unsupported.");
                }
            }
        }
    }

    // The structural oneOf contains only object arms: null is invalid on both
    // read and write. HandleNull opts into rejecting it instead of letting
    // System.Text.Json bypass the converter and silently emit invalid JSON.
    private static GeneratedSource EmitStructuralUnion(SchemaDoc doc, IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        var sb = new StringBuilder();
        string[] usings = ["System", "System.Text.Json", "System.Text.Json.Serialization", "System.Text.Json.Serialization.Metadata"];
        sb.Append("[JsonConverter(typeof(").Append(doc.TypeName).AppendLine("JsonConverter))]");
        sb.Append("public abstract record ").Append(doc.TypeName).AppendLine(";");
        sb.AppendLine();
        sb.Append("public sealed class ").Append(doc.TypeName).Append("JsonConverter : JsonConverter<")
            .Append(doc.TypeName).AppendLine(">");
        sb.AppendLine("{");
        sb.AppendLine("    public override bool HandleNull => true;");
        sb.AppendLine();
        sb.Append("    public override ").Append(doc.TypeName)
            .AppendLine(" Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)");
        sb.AppendLine("    {");
        sb.AppendLine("        using var document = JsonDocument.ParseValue(ref reader);");
        sb.AppendLine("        var root = document.RootElement;");
        sb.AppendLine("        if (root.ValueKind != JsonValueKind.Object) throw new JsonException(\"Expected a structural union object.\");");
        sb.AppendLine("        var match = -1;");
        for (var i = 0; i < doc.UnionArmRefs.Count; i++)
        {
            var arm = docs[doc.UnionArmRefs[i]];
            var conditions = arm.Properties.Where(p => p.Required).Select(p =>
                p.ConstValue is null
                    ? $"root.TryGetProperty({JsonSerializer.Serialize(p.WireName)}, out _)"
                    : $"root.TryGetProperty({JsonSerializer.Serialize(p.WireName)}, out var token{i}{ToPascalCase(p.WireName)}) && token{i}{ToPascalCase(p.WireName)}.ValueKind == JsonValueKind.String && token{i}{ToPascalCase(p.WireName)}.GetString() == {JsonSerializer.Serialize(p.ConstValue)}");
            sb.Append("        if (").Append(string.Join(" && ", conditions)).AppendLine(")");
            sb.AppendLine("        {");
            sb.AppendLine("            if (match != -1) throw new JsonException(\"Ambiguous structural union.\");");
            sb.Append("            match = ").Append(i).AppendLine(";");
            sb.AppendLine("        }");
        }

        sb.AppendLine("        return match switch");
        sb.AppendLine("        {");
        for (var i = 0; i < doc.UnionArmRefs.Count; i++)
        {
            var arm = docs[doc.UnionArmRefs[i]];
            sb.Append("            ").Append(i).Append(" => JsonSerializer.Deserialize(root, (JsonTypeInfo<")
                .Append(arm.TypeName).Append(">)options.GetTypeInfo(typeof(").Append(arm.TypeName).AppendLine(")))!,");
        }

        sb.AppendLine("            _ => throw new JsonException(\"No structural union arm matches.\"),");
        sb.AppendLine("        };");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.Append("    public override void Write(Utf8JsonWriter writer, ").Append(doc.TypeName)
            .AppendLine(" value, JsonSerializerOptions options)");
        sb.AppendLine("    {");
        sb.AppendLine("        switch (value)");
        sb.AppendLine("        {");
        sb.AppendLine("            case null: throw new JsonException(\"Structural union values cannot be null.\");");
        foreach (var armFile in doc.UnionArmRefs)
        {
            var name = docs[armFile].TypeName;
            sb.Append("            case ").Append(name).AppendLine(" arm:");
            sb.Append("                JsonSerializer.Serialize(writer, arm, (JsonTypeInfo<").Append(name)
                .Append(">)options.GetTypeInfo(typeof(").Append(name).AppendLine(")));");
            sb.AppendLine("                break;");
        }

        sb.AppendLine("            default: throw new JsonException(\"Unknown structural union arm.\");");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
        sb.AppendLine("}");
        return new GeneratedSource(usings, sb.ToString());
    }

    // Bind only the exact schema strings. JsonStringEnumConverter deliberately
    // accepts case-insensitive CLR names and quoted numeric ordinals, so it is
    // too permissive for a closed cross-product contract vocabulary.
    //
    // Preserve the exact wire value when the C# member name diverges
    // from it (kebab-case, snake_case, camelCase, reserved words …),
    // so System.Text.Json round-trips the wire form verbatim.
    private static GeneratedSource EmitEnum(SchemaDoc doc)
    {
        var sb = new StringBuilder();
        string[] usings = ["System", "System.Text.Json", "System.Text.Json.Serialization"];

        if (!string.IsNullOrEmpty(doc.Description))
        {
            AppendXmlDoc(sb, doc.Description!, indent: string.Empty);
        }

        sb.Append("[JsonConverter(typeof(").Append(doc.TypeName).AppendLine("JsonConverter))]");
        sb.Append("public enum ").Append(doc.TypeName).AppendLine();
        sb.AppendLine("{");

        for (var i = 0; i < doc.EnumValues.Count; i++)
        {
            var wire = doc.EnumValues[i];
            var member = ToPascalCase(wire);

            if (!string.Equals(member, wire, StringComparison.Ordinal))
            {
                sb.Append("    [JsonStringEnumMemberName(\"").Append(wire).AppendLine("\")]");
            }

            sb.Append("    ").Append(member).Append(',');
            sb.AppendLine();
            if (i < doc.EnumValues.Count - 1)
            {
                sb.AppendLine();
            }
        }

        sb.AppendLine("}");
        sb.AppendLine();
        AppendExactEnumConverter(
            sb,
            doc.TypeName,
            doc.EnumValues.Select(wire => (Member: ToPascalCase(wire), Wire: wire)).ToList());
        return new GeneratedSource(usings, sb.ToString());
    }

    // System.Text.Json source-generated contexts instantiate a converter
    // from the consuming assembly. The converter therefore has to be
    // publicly accessible when its enum is public.
    private static void AppendExactEnumConverter(
        StringBuilder sb,
        string enumName,
        IReadOnlyList<(string Member, string Wire)> values)
    {
        sb.Append("public sealed class ").Append(enumName)
          .Append("JsonConverter : JsonConverter<").Append(enumName).AppendLine(">");
        sb.AppendLine("{");
        sb.Append("    public override ").Append(enumName)
          .AppendLine(" Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)");
        sb.AppendLine("    {");
        sb.AppendLine("        if (reader.TokenType != JsonTokenType.String)");
        sb.AppendLine("        {");
        sb.Append("            throw new JsonException(\"").Append(enumName)
          .AppendLine(" requires an exact string wire token.\");");
        sb.AppendLine("        }");
        sb.AppendLine();
        sb.AppendLine("        return reader.GetString() switch");
        sb.AppendLine("        {");
        foreach (var (member, wire) in values)
        {
            sb.Append("            ").Append(JsonSerializer.Serialize(wire)).Append(" => ")
              .Append(enumName).Append('.').Append(member).AppendLine(",");
        }

        sb.Append("            _ => throw new JsonException(\"Unknown ").Append(enumName)
          .AppendLine(" wire token.\"),");
        sb.AppendLine("        };");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.Append("    public override void Write(Utf8JsonWriter writer, ").Append(enumName)
          .AppendLine(" value, JsonSerializerOptions options)");
        sb.AppendLine("    {");
        sb.AppendLine("        var token = value switch");
        sb.AppendLine("        {");
        foreach (var (member, wire) in values)
        {
            sb.Append("            ").Append(enumName).Append('.').Append(member).Append(" => ")
              .Append(JsonSerializer.Serialize(wire)).AppendLine(",");
        }

        sb.Append("            _ => throw new JsonException(\"Unknown ").Append(enumName)
          .AppendLine(" value.\"),");
        sb.AppendLine("        };");
        sb.AppendLine();
        sb.AppendLine("        writer.WriteStringValue(token);");
        sb.AppendLine("    }");
        sb.AppendLine("}");
    }

    // A discriminated-union arm derives from the union base and lets
    // System.Text.Json own the `kind` discriminator (so the arm must not
    // re-declare it as an ordinary property).
    //
    // Required reference types need a null-forgiving default so the
    // nullable analyzer does not flag the uninitialised non-null member.
    // Value types (incl. enums) and optional members are left unassigned.

    // A list of strings lowers the same two item constraints that a single
    // string member does: the non-blank pattern and minLength. The item
    // schema is inline or a named constrained scalar.
    // A required member whose schema is empty admits any JSON value,
    // null included. It must be written even when null, or the
    // null-omitting canonical options would drop a required key.
    private static GeneratedSource EmitRecord(
        SchemaDoc doc,
        IReadOnlyDictionary<string, SchemaDoc> docs,
        IReadOnlyDictionary<string, ArmBinding> armToUnion)
    {
        var sb = new StringBuilder();
        string[] usings = ["System.Collections.Generic", "System.Text.Json.Serialization"];

        if (!string.IsNullOrEmpty(doc.Description))
        {
            AppendXmlDoc(sb, doc.Description!, indent: string.Empty);
        }

        var isUnionArm = armToUnion.TryGetValue(doc.FileName, out var binding);
        var emitProps = isUnionArm
            ? doc.Properties.Where(p => !string.Equals(p.WireName, binding!.DiscriminatorName, StringComparison.Ordinal)).ToList()
            : doc.Properties;
        var validatedReferenceProperties = doc.Validated || doc.TypeName.StartsWith("Action", StringComparison.Ordinal)
            ? emitProps
                .Where(property => property.Required && IsReferenceProperty(property, docs))
                .ToList()
            : [];
        var nonWhitespaceProperties = emitProps
            .Where(property => string.Equals(
                property.Pattern,
                ContainsNonWhitespacePattern,
                StringComparison.Ordinal))
            .ToList();
        var constrainedProperties = emitProps
            .Where(p => (doc.Validated && (p.ConstValue is not null || p.IntegerConst is not null))
                || (p.MinLength is not null && !(p.MinLength <= 1 && p.Pattern == ContainsNonWhitespacePattern)))
            .ToList();

        var constrainedItemProperties = emitProps
            .Select(property => (Property: property, Item: ItemStringConstraints(property, docs)))
            .Where(item => item.Item.Pattern == ContainsNonWhitespacePattern || item.Item.MinLength is not null
                || item.Property.UniqueItems)
            .ToList();
        foreach (var (property, _) in constrainedItemProperties.Where(item => item.Property.UniqueItems))
        {
            if (!IsStringList(property, docs))
            {
                throw new InvalidOperationException(
                    $"{doc.FileName}: '{property.WireName}' has uniqueItems, which is emitted only for a list of strings.");
            }
        }

        var requiresValidation = validatedReferenceProperties.Count > 0
            || nonWhitespaceProperties.Count > 0 || constrainedProperties.Count > 0
            || constrainedItemProperties.Count > 0;

        if (doc.Closed)
        {
            sb.AppendLine("[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]");
        }

        sb.Append("public sealed record ").Append(doc.TypeName);
        if (isUnionArm)
        {
            sb.Append(" : ").Append(binding!.BaseTypeName);
        }

        if (requiresValidation)
        {
            sb.Append(isUnionArm ? ", " : " : ")
                .Append("IJsonOnDeserialized, IJsonOnSerializing");
        }

        sb.AppendLine();
        sb.AppendLine("{");

        for (var i = 0; i < emitProps.Count; i++)
        {
            var prop = emitProps[i];
            var propName = ToPascalCase(prop.WireName);
            var clrType = MapType(prop, docs, out var isValueEnum, out var isReference);

            if (!string.IsNullOrEmpty(prop.Description))
            {
                AppendXmlDoc(sb, prop.Description!, indent: "    ");
            }

            sb.Append("    [JsonPropertyName(\"").Append(prop.WireName).AppendLine("\")]");
            if (prop.Required)
            {
                sb.AppendLine("    [JsonRequired]");
            }

            if (doc.TypeName == "ActionPropertyReferenceV2" && prop.WireName == "enumTypeName")
            {
                sb.AppendLine("    public string? EnumTypeName { get; init => field = value ?? throw new global::System.Text.Json.JsonException(\"enumTypeName must be a string.\"); }");
                continue;
            }

            if (prop.Required && prop.IsAnyValue)
            {
                sb.AppendLine("    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]");
            }

            sb.Append("    public ").Append(clrType).Append(' ').Append(propName)
              .Append(" { get; init; }");

            if (doc.Validated && prop.ConstValue is not null)
            {
                sb.Append(" = ").Append(JsonSerializer.Serialize(prop.ConstValue)).Append(';');
            }
            else if (doc.Validated && prop.IntegerConst is not null)
            {
                sb.Append(" = ").Append(prop.IntegerConst.Value.ToString(CultureInfo.InvariantCulture)).Append(';');
            }
            else if (prop.Required && isReference)
            {
                sb.Append(" = default!;");
            }

            sb.AppendLine();
            if (i < emitProps.Count - 1)
            {
                sb.AppendLine();
            }
        }

        if (requiresValidation)
        {
            EmitValidationMethods(
                sb,
                doc,
                validatedReferenceProperties,
                constrainedProperties,
                nonWhitespaceProperties,
                constrainedItemProperties);
        }

        sb.AppendLine("}");
        return new GeneratedSource(usings, sb.ToString());
    }

    private static void EmitValidationMethods(
        StringBuilder sb,
        SchemaDoc doc,
        IReadOnlyList<PropertyInfo> validatedReferenceProperties,
        IReadOnlyList<PropertyInfo> constrainedProperties,
        IReadOnlyList<PropertyInfo> nonWhitespaceProperties,
        IReadOnlyList<(PropertyInfo Property, (string? Pattern, int? MinLength) Item)> constrainedItemProperties)
    {
        sb.AppendLine();
        sb.AppendLine("    void IJsonOnDeserialized.OnDeserialized() =>");
        sb.AppendLine("        ValidateRequiredReferences();");
        sb.AppendLine();
        sb.AppendLine("    void IJsonOnSerializing.OnSerializing() =>");
        sb.AppendLine("        ValidateRequiredReferences();");
        sb.AppendLine();
        sb.AppendLine("    private void ValidateRequiredReferences()");
        sb.AppendLine("    {");
        foreach (var property in validatedReferenceProperties)
        {
            sb.Append("        global::Bifrost.Contracts.ContractJsonValidation.")
                .Append(property.IsArray ? "RequireNoNullElements" : "RequireNotNull")
                .Append('(').Append(ToPascalCase(property.WireName)).Append(", \"")
                .Append(doc.TypeName).Append('.').Append(property.WireName).AppendLine("\");");
        }

        foreach (var property in constrainedProperties)
        {
            var condition = BuildPropertyConstraintCondition(ToPascalCase(property.WireName), property);
            sb.Append("        if (").Append(condition).AppendLine(")");
            sb.AppendLine("        {");
            sb.Append("            throw new global::System.Text.Json.JsonException(\"")
                .Append(doc.TypeName).Append('.').Append(property.WireName)
                .AppendLine(" violates its declared constraint.\");");
            sb.AppendLine("        }");
        }

        foreach (var property in nonWhitespaceProperties)
        {
            sb.Append("        global::Bifrost.Contracts.ContractJsonValidation.RequireNonWhitespace(")
                .Append(ToPascalCase(property.WireName)).Append(", \"")
                .Append(doc.TypeName).Append('.').Append(property.WireName)
                .Append("\", required: ").Append(property.Required ? "true" : "false")
                .AppendLine(");");
        }

        foreach (var (property, item) in constrainedItemProperties)
        {
            var name = ToPascalCase(property.WireName);
            var wire = doc.TypeName + "." + property.WireName;
            if (item.Pattern == ContainsNonWhitespacePattern)
            {
                sb.Append("        global::Bifrost.Contracts.ContractJsonValidation.RequireNonWhitespaceElements(")
                    .Append(name).Append(", \"").Append(wire).AppendLine("\");");
            }

            if (item.MinLength is not null && !(item.MinLength <= 1 && item.Pattern == ContainsNonWhitespacePattern))
            {
                sb.Append("        global::Bifrost.Contracts.ContractJsonValidation.RequireElementMinLength(")
                    .Append(name).Append(", ").Append(item.MinLength.Value.ToString(CultureInfo.InvariantCulture))
                    .Append(", \"").Append(wire).AppendLine("\");");
            }

            if (property.UniqueItems)
            {
                sb.Append("        global::Bifrost.Contracts.ContractJsonValidation.RequireUniqueElements(")
                    .Append(name).Append(", \"").Append(wire).AppendLine("\");");
            }
        }

        if (string.Equals(doc.TypeName, "ActionPropertyReferenceV1", StringComparison.Ordinal))
        {
            sb.AppendLine(
                "        global::Bifrost.Contracts.ContractJsonValidation.RequireEnumTypeName("
                + "ScalarKind == ActionPredicateScalarKindV1.Enum, EnumTypeName, "
                + "\"ActionPropertyReferenceV1.enumTypeName\");");
        }

        if (doc.TypeName == "ActionPropertyReferenceV2")
        {
            sb.AppendLine("        if ((EnumTypeName is not null) != (ScalarKind == ActionPredicateScalarKindV1.Enum))");
            sb.AppendLine("        {");
            sb.AppendLine("            throw new global::System.Text.Json.JsonException(\"enumTypeName is required exactly for enum properties.\");");
            sb.AppendLine("        }");
        }

        sb.AppendLine("    }");
    }

    private static string BuildPropertyConstraintCondition(string name, PropertyInfo property)
    {
        if (property.ConstValue is not null)
        {
            return $"{name} != {JsonSerializer.Serialize(property.ConstValue)}";
        }

        if (property.IntegerConst is not null)
        {
            return $"{name} != {property.IntegerConst.Value.ToString(CultureInfo.InvariantCulture)}";
        }

        return $"{name} is not null && {name}.Length < {property.MinLength}";
    }

    // A $ref to a record/open-object is a reference type; an enum ref
    // is a value type.

    // The empty schema `{}` admits every JSON value, null included, so the
    // member is a nullable payload whether or not the key is required.
    private static string MapType(
        PropertyInfo prop,
        IReadOnlyDictionary<string, SchemaDoc> docs,
        out bool isEnum,
        out bool isReference)
    {
        isEnum = false;
        string clr;

        if (prop.IsAnyValue)
        {
            isReference = false;
            return "object?";
        }

        if (prop.IsArray)
        {
            var itemType = prop.ItemRef is not null
                ? ResolveRef(prop.ItemRef, docs, out _)
                : MapScalar(prop.ItemScalarType);
            clr = $"IReadOnlyList<{itemType}>";
            isReference = true;
        }
        else if (prop.Ref is not null)
        {
            clr = ResolveRef(prop.Ref, docs, out isEnum);
            isReference = !isEnum;
        }
        else
        {
            clr = prop.IsWideInteger ? "long" : MapScalar(prop.ScalarType);
            isReference = clr is "string" or "object";
        }

        if (!prop.Required)
        {
            clr += "?";
        }

        return clr;
    }

    // A union ref resolves to the [JsonPolymorphic] base record.
    //
    // A typed map (TypeSpec Record<T> with a scalar value type, e.g.
    // Record<string>) resolves to a strongly-typed dictionary rather than an
    // opaque object; an untyped open object (Record<unknown>) stays `object`.
    //
    // A constrained TypeSpec scalar emits as its own JSON Schema document.
    // Preserve the constraint in schema while projecting its primitive wire
    // representation into C# (for example, a non-empty string stays string).
    //
    // Open object / scalar alias / unknown ref: an opaque payload.
    private static string ResolveRef(
        string refName, IReadOnlyDictionary<string, SchemaDoc> docs, out bool isEnum)
    {
        isEnum = false;
        if (!docs.TryGetValue(refName, out var target))
        {
            return "object";
        }

        switch (target.Kind)
        {
            case SchemaKind.Enum:
                isEnum = true;
                return target.TypeName;
            case SchemaKind.Record:
            case SchemaKind.DiscriminatedUnion:
            case SchemaKind.StructuralUnion:
                return target.TypeName;
        }

        if (target.MapValueRef is not null)
        {
            return $"IReadOnlyDictionary<string, {ResolveRef(target.MapValueRef, docs, out _)}>";
        }

        if (target.MapValueScalar is not null)
        {
            return $"IReadOnlyDictionary<string, {MapScalar(target.MapValueScalar)}>";
        }

        if (target.UnderlyingScalarType is not null)
        {
            return MapScalar(target.UnderlyingScalarType);
        }

        return "object";
    }

    /// <summary>
    /// The <c>pattern</c> and <c>minLength</c> of the string items of a list
    /// member, read from an inline item schema or from the named scalar that the
    /// items reference. Both are null when the member is not a list of strings.
    /// </summary>
    private static (string? Pattern, int? MinLength) ItemStringConstraints(
        PropertyInfo property,
        IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        if (!property.IsArray)
        {
            return (null, null);
        }

        if (property.ItemRef is not null)
        {
            return docs.TryGetValue(property.ItemRef, out var item)
                && item.Kind == SchemaKind.OpenObjectOrScalar
                && item.UnderlyingScalarType == "string"
                    ? (item.ScalarPattern, item.ScalarMinLength)
                    : (null, null);
        }

        return property.ItemScalarType == "string"
            ? (property.ItemPattern, property.ItemMinLength)
            : (null, null);
    }

    /// <summary>True when the member is a list whose items are strings, inline or through a named scalar.</summary>
    private static bool IsStringList(PropertyInfo property, IReadOnlyDictionary<string, SchemaDoc> docs) =>
        property.IsArray
        && (property.ItemRef is null
            ? property.ItemScalarType == "string"
            : docs.TryGetValue(property.ItemRef, out var item)
                && item.Kind == SchemaKind.OpenObjectOrScalar
                && item.UnderlyingScalarType == "string");

    private static bool IsReferenceProperty(
        PropertyInfo property,
        IReadOnlyDictionary<string, SchemaDoc> docs)
    {
        _ = MapType(property, docs, out _, out var isReference);
        return isReference;
    }

    private static string MapScalar(string? jsonType) => jsonType switch
    {
        "string" => "string",
        "integer" => "int",
        "number" => "double",
        "boolean" => "bool",
        _ => "object",
    };

    /// <summary>
    /// Writes one C# file for the given types. A file for one type keeps the
    /// <c>using</c> order of that type. A family file has the sorted union of
    /// the <c>using</c> directives of its types, then the types in the order
    /// given, with one blank line between two types.
    /// </summary>
    private static string Compose(IReadOnlyList<GeneratedSource> sources)
    {
        var usings = sources.Count == 1
            ? sources[0].Usings
            : sources.SelectMany(source => source.Usings).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
        var sb = new StringBuilder();
        AppendHeader(sb, usings);
        for (var i = 0; i < sources.Count; i++)
        {
            if (i > 0)
            {
                sb.AppendLine();
            }

            sb.Append(sources[i].Body);
        }

        return sb.ToString();
    }

    private static void AppendHeader(StringBuilder sb, IEnumerable<string> usings)
    {
        sb.AppendLine("// =============================================================================");
        sb.AppendLine("// <auto-generated>");
        sb.AppendLine("//     Generated by Bifrost.Contracts.Codegen from TypeSpec-emitted JSON Schema.");
        sb.AppendLine("//     DO NOT EDIT — hand-edits are rejected by the codegen-guard CI workflow.");
        sb.AppendLine("// </auto-generated>");
        sb.AppendLine("// =============================================================================");
        sb.AppendLine("#nullable enable");
        sb.AppendLine();
        foreach (var u in usings)
        {
            sb.Append("using ").Append(u).AppendLine(";");
        }

        sb.AppendLine();
        sb.Append("namespace ").Append(Namespace).AppendLine(";");
        sb.AppendLine();
    }

    private static void AppendXmlDoc(StringBuilder sb, string text, string indent)
    {
        sb.Append(indent).AppendLine("/// <summary>");
        foreach (var line in text.Split('\n'))
        {
            sb.Append(indent).Append("/// ").AppendLine(System.Security.SecurityElement.Escape(line.TrimEnd('\r')));
        }

        sb.Append(indent).AppendLine("/// </summary>");
    }

    private static string ToPascalCase(string name)
    {
        var parts = name.Split(['-', '_', '.', ' '], StringSplitOptions.RemoveEmptyEntries);
        var sb = new StringBuilder();
        foreach (var part in parts)
        {
            sb.Append(char.ToUpper(part[0], CultureInfo.InvariantCulture));
            if (part.Length > 1)
            {
                sb.Append(part[1..]);
            }
        }

        return sb.ToString();
    }

    /// <summary>The <c>using</c> directives and the body of the C# source for one type.</summary>
    private sealed record GeneratedSource(IReadOnlyList<string> Usings, string Body);

    private enum SchemaKind
    {
        OpenObjectOrScalar,
        Enum,
        Record,
        DiscriminatedUnion,
        StructuralUnion,
    }

    /// <summary>
    /// Binds a discriminated-union arm to its union: the generated base type the
    /// arm derives from, the discriminator property's wire name (e.g. <c>kind</c>
    /// or <c>mode</c>), and the discriminator value (the arm's pinned const)
    /// System.Text.Json writes/reads.
    /// </summary>
    private sealed record ArmBinding(string BaseTypeName, string? DiscriminatorName, string? Discriminator);

    /// <summary>A property of an object schema, flattened from the raw JSON.</summary>
    private sealed record PropertyInfo
    {
        public required string WireName { get; init; }

        public string? Description { get; init; }

        public bool Required { get; init; }

        /// <summary>The <c>const</c> literal value of the property, if any (e.g. a union arm's <c>kind</c>).</summary>
        public string? ConstValue { get; init; }

        /// <summary>The integer <c>const</c> of the property, if any (e.g. a document's <c>formatVersion: 4</c>).</summary>
        public long? IntegerConst { get; init; }

        /// <summary>
        /// True for an integer whose <c>minimum</c> or <c>maximum</c> is outside the
        /// range of <c>int</c>. Such a member is a <c>long</c>, so a value up to
        /// 2^53 - 1 reads without overflow.
        /// </summary>
        public bool IsWideInteger { get; init; }

        /// <summary>Document name a non-array property <c>$ref</c>s, if any.</summary>
        public string? Ref { get; init; }

        /// <summary>JSON scalar type for a non-ref, non-array property.</summary>
        public string? ScalarType { get; init; }

        public bool IsArray { get; init; }

        /// <summary>Document name the array items <c>$ref</c>, if any.</summary>
        public string? ItemRef { get; init; }

        /// <summary>JSON scalar type of the array items, if not a ref.</summary>
        public string? ItemScalarType { get; init; }

        /// <summary>JSON Schema <c>pattern</c> of inline string items, if any.</summary>
        public string? ItemPattern { get; init; }

        /// <summary>JSON Schema <c>minLength</c> of inline string items, if any.</summary>
        public int? ItemMinLength { get; init; }

        /// <summary>True when the array schema has <c>uniqueItems: true</c>.</summary>
        public bool UniqueItems { get; init; }

        /// <summary>JSON Schema <c>pattern</c> for a string property.</summary>
        public string? Pattern { get; init; }

        public int? MinLength { get; init; }

        /// <summary>
        /// True when the property schema is empty (<c>{}</c>, a TypeSpec <c>unknown</c>):
        /// it admits any JSON value, including null.
        /// </summary>
        public bool IsAnyValue { get; init; }
    }

    /// <summary>A classified JSON Schema document.</summary>
    private sealed record SchemaDoc
    {
        public required string FileName { get; init; }

        public required string TypeName { get; init; }

        public required SchemaKind Kind { get; init; }

        public string? Description { get; init; }

        public IReadOnlyList<string> EnumValues { get; init; } = [];

        public IReadOnlyList<PropertyInfo> Properties { get; init; } = [];

        /// <summary>Arm document names (file names) for a discriminated-union document.</summary>
        public IReadOnlyList<string> UnionArmRefs { get; init; } = [];

        /// <summary>
        /// For an open object that is a typed map (TypeSpec <c>Record&lt;T&gt;</c>, emitted
        /// as an object with a typed <c>additionalProperties</c>/<c>unevaluatedProperties</c>
        /// value schema): the JSON scalar type of the map values (e.g. <c>string</c> for
        /// <c>Record&lt;string&gt;</c>). Null for an untyped open object
        /// (<c>Record&lt;unknown&gt;</c>), which stays an opaque <c>object</c>.
        /// </summary>
        public string? MapValueScalar { get; init; }

        public string? MapValueRef { get; init; }

        public bool Closed { get; init; }

        /// <summary>
        /// Whether the schema declares <c>additionalProperties</c> as a boolean. A closed
        /// schema and an explicitly open schema both get required-reference and const
        /// validation; only a closed schema rejects unmapped members.
        /// </summary>
        public bool Validated { get; init; }

        /// <summary>
        /// The JSON scalar type represented by a named scalar-alias schema. This lets
        /// constrained TypeSpec scalars retain their primitive CLR representation when
        /// another schema references them.
        /// </summary>
        public string? UnderlyingScalarType { get; init; }

        /// <summary>The <c>pattern</c> of a named string scalar, if any.</summary>
        public string? ScalarPattern { get; init; }

        /// <summary>The <c>minLength</c> of a named string scalar, if any.</summary>
        public int? ScalarMinLength { get; init; }

        // String enum → C# enum.
        //
        // Top-level anyOf of $refs → discriminated union (the TypeSpec
        // `union` form). Each arm carries its own `kind` const; the union
        // base is emitted as a [JsonPolymorphic] abstract record.
        //
        // Object with named properties → record. Open objects (no
        // properties) are payload placeholders, not standalone types.
        //
        // Open object with a typed value schema (TypeSpec Record<T>, emitted with a
        // typed additionalProperties/unevaluatedProperties) → a strongly-typed map.
        // Record<unknown> (no value type) has none and stays an opaque open object.
        public static SchemaDoc Classify(string fileName, JsonElement root)
        {
            var typeName = ToPascalCase(Path.GetFileNameWithoutExtension(fileName));
            var description = root.TryGetProperty("description", out var d) ? d.GetString() : null;

            if (root.TryGetProperty("enum", out var enumEl) && enumEl.ValueKind == JsonValueKind.Array)
            {
                using var members = enumEl.EnumerateArray();
                var values = members
                    .Where(e => e.ValueKind == JsonValueKind.String)
                    .Select(e => e.GetString()!)
                    .ToList();
                return new SchemaDoc
                {
                    FileName = fileName,
                    TypeName = typeName,
                    Kind = SchemaKind.Enum,
                    Description = description,
                    EnumValues = values,
                };
            }

            if ((root.TryGetProperty("anyOf", out var anyOfEl) || root.TryGetProperty("oneOf", out anyOfEl))
                && anyOfEl.ValueKind == JsonValueKind.Array)
            {
                using var arms = anyOfEl.EnumerateArray();
                var armRefs = arms
                    .Where(a => a.TryGetProperty("$ref", out _))
                    .Select(a => Path.GetFileName(a.GetProperty("$ref").GetString())!)
                    .ToList();
                if (armRefs.Count > 0)
                {
                    if (armRefs.Count != anyOfEl.GetArrayLength())
                    {
                        throw new InvalidOperationException($"{typeName}: union arms must all be named references.");
                    }

                    return new SchemaDoc
                    {
                        FileName = fileName,
                        TypeName = typeName,
                        Kind = root.TryGetProperty("oneOf", out _) ? SchemaKind.StructuralUnion : SchemaKind.DiscriminatedUnion,
                        Description = description,
                        UnionArmRefs = armRefs,
                    };
                }
            }

            var isObject = root.TryGetProperty("type", out var t)
                && t.ValueKind == JsonValueKind.String
                && t.GetString() == "object";
            if (isObject
                && root.TryGetProperty("properties", out var propsEl)
                && propsEl.ValueKind == JsonValueKind.Object
                && propsEl.GetPropertyCount() != 0)
            {
                var required = ReadRequired(root);
                var props = new List<PropertyInfo>();
                foreach (var p in propsEl.EnumerateObject())
                {
                    props.Add(ReadProperty(p.Name, p.Value, required.Contains(p.Name)));
                }

                return new SchemaDoc
                {
                    FileName = fileName,
                    TypeName = typeName,
                    Kind = SchemaKind.Record,
                    Description = description,
                    Properties = props,
                    Closed = root.TryGetProperty("additionalProperties", out var additional) && additional.ValueKind == JsonValueKind.False,
                    Validated = additional.ValueKind is JsonValueKind.False or JsonValueKind.True,
                };
            }

            var mapValueScalar = isObject ? ReadMapValueScalar(root) : null;
            var underlyingScalarType = !isObject
                && root.TryGetProperty("type", out var scalarType)
                && scalarType.ValueKind == JsonValueKind.String
                    ? scalarType.GetString()
                    : null;

            return new SchemaDoc
            {
                FileName = fileName,
                TypeName = typeName,
                Kind = SchemaKind.OpenObjectOrScalar,
                Description = description,
                MapValueScalar = mapValueScalar,
                MapValueRef = ReadMapValueRef(root),
                UnderlyingScalarType = underlyingScalarType,
                ScalarPattern = underlyingScalarType is null ? null : ReadPattern(root),
                ScalarMinLength = underlyingScalarType is not null
                    && root.TryGetProperty("minLength", out var scalarLength)
                        ? scalarLength.GetInt32()
                        : null,
            };
        }

        /// <summary>
        /// Reads the scalar value type of a typed map schema — the <c>type</c> under a
        /// <c>additionalProperties</c> or <c>unevaluatedProperties</c> value schema — or
        /// null when the open object carries no typed value schema.
        /// </summary>
        private static string? ReadMapValueRef(JsonElement root)
        {
            foreach (var keyword in new[] { "additionalProperties", "unevaluatedProperties" })
            {
                if (root.TryGetProperty(keyword, out var value)
                    && value.ValueKind == JsonValueKind.Object
                    && value.TryGetProperty("$ref", out var reference))
                {
                    return Path.GetFileName(reference.GetString());
                }
            }

            return null;
        }

        private static string? ReadMapValueScalar(JsonElement root)
        {
            foreach (var keyword in new[] { "additionalProperties", "unevaluatedProperties" })
            {
                if (root.TryGetProperty(keyword, out var value)
                    && value.ValueKind == JsonValueKind.Object
                    && value.TryGetProperty("type", out var valueType)
                    && valueType.ValueKind == JsonValueKind.String)
                {
                    return valueType.GetString();
                }
            }

            return null;
        }

        // Array property.
        //
        // $ref property (enum or nested record).
        //
        // Scalar (or inline union → falls through to object).
        //
        // String const (e.g. a union arm's `kind` discriminator literal, or
        // the IR root's `schemaVersion: "1.0"`).
        private static PropertyInfo ReadProperty(string wireName, JsonElement prop, bool required)
        {
            var description = prop.TryGetProperty("description", out var d) ? d.GetString() : null;

            if (prop.TryGetProperty("type", out var pt)
                && pt.ValueKind == JsonValueKind.String
                && pt.GetString() == "array")
            {
                return ReadArrayProperty(wireName, description, prop, required);
            }

            if (prop.TryGetProperty("$ref", out var refEl))
            {
                return new PropertyInfo
                {
                    WireName = wireName,
                    Description = description,
                    Required = required,
                    Ref = Path.GetFileName(refEl.GetString()),
                };
            }

            string? scalar = prop.TryGetProperty("type", out var st) && st.ValueKind == JsonValueKind.String
                ? st.GetString()
                : null;

            string? constValue = prop.TryGetProperty("const", out var c) && c.ValueKind == JsonValueKind.String
                ? c.GetString()
                : null;

            long? integerConst = c.ValueKind == JsonValueKind.Number && c.TryGetInt64(out var whole)
                ? whole
                : null;
            if (integerConst is not null)
            {
                scalar = "integer";
            }

            var isWideInteger = scalar == "integer"
                && ((prop.TryGetProperty("minimum", out var minimum) && minimum.ValueKind == JsonValueKind.Number
                        && minimum.GetDecimal() < int.MinValue)
                    || (prop.TryGetProperty("maximum", out var maximum) && maximum.ValueKind == JsonValueKind.Number
                        && maximum.GetDecimal() > int.MaxValue));

            return new PropertyInfo
            {
                WireName = wireName,
                Description = description,
                Required = required,
                IsAnyValue = IsEmptySchema(prop),
                ScalarType = scalar,
                ConstValue = constValue,
                IntegerConst = integerConst,
                IsWideInteger = isWideInteger,
                Pattern = ReadPattern(prop),
                MinLength = prop.TryGetProperty("minLength", out var length) ? length.GetInt32() : null,
            };
        }

        private static PropertyInfo ReadArrayProperty(
            string wireName,
            string? description,
            JsonElement prop,
            bool required)
        {
            string? itemRef = null;
            string? itemScalar = null;
            string? itemPattern = null;
            int? itemMinLength = null;
            if (prop.TryGetProperty("items", out var items))
            {
                if (items.TryGetProperty("$ref", out var iref))
                {
                    itemRef = Path.GetFileName(iref.GetString());
                }
                else if (items.TryGetProperty("type", out var itype))
                {
                    itemScalar = itype.GetString();
                    itemPattern = ReadPattern(items);
                    itemMinLength = items.TryGetProperty("minLength", out var itemLength) ? itemLength.GetInt32() : null;
                }
            }

            return new PropertyInfo
            {
                WireName = wireName,
                Description = description,
                Required = required,
                IsArray = true,
                ItemRef = itemRef,
                ItemScalarType = itemScalar,
                ItemPattern = itemPattern,
                ItemMinLength = itemMinLength,
                UniqueItems = prop.TryGetProperty("uniqueItems", out var unique) && unique.ValueKind == JsonValueKind.True,
            };
        }

        /// <summary>The names in the <c>required</c> array of an object schema; empty when it has none.</summary>
        private static HashSet<string?> ReadRequired(JsonElement schema)
        {
            if (!schema.TryGetProperty("required", out var required) || required.ValueKind != JsonValueKind.Array)
            {
                return [];
            }

            using var names = required.EnumerateArray();
            return names.Select(name => name.GetString()).ToHashSet(StringComparer.Ordinal);
        }

        /// <summary>
        /// True when a property schema carries no assertion keyword: only
        /// annotations such as <c>description</c>, so any JSON value validates.
        /// </summary>
        private static bool IsEmptySchema(JsonElement schema)
        {
            using var members = schema.EnumerateObject();
            return !members.Any(member => member.Name is not ("description" or "title" or "default" or "format"));
        }

        private static string? ReadPattern(JsonElement schema) =>
            schema.TryGetProperty("pattern", out var pattern)
            && pattern.ValueKind == JsonValueKind.String
                ? pattern.GetString()
                : null;
    }
}
