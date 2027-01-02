// =============================================================================
// <copyright file="SerializedContractWalker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Analyzers.Shared;
using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Generators.Helpers;
using Bifrost.Generators.ServiceModel.Compilation;

namespace Bifrost.Generators.Services;

/// <summary>Walks the declared JSON surface. Option-dependent members are checked against actual metadata at startup.</summary>
internal sealed class SerializedContractWalker(Compilation compilation)
{
    private readonly INamedTypeSymbol? ignore = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIgnoreAttribute");
    private readonly INamedTypeSymbol? include = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIncludeAttribute");
    private readonly INamedTypeSymbol? derived = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonDerivedTypeAttribute");

    private readonly INamedTypeSymbol? asyncEnumerable = compilation.GetTypeByMetadataName("System.Collections.Generic.IAsyncEnumerable`1");
    private readonly INamedTypeSymbol? memory = compilation.GetTypeByMetadataName("System.Memory`1");
    private readonly INamedTypeSymbol? readOnlyMemory = compilation.GetTypeByMetadataName("System.ReadOnlyMemory`1");

    internal ITypeSymbol? Unsupported { get; private set; }

    internal IEnumerable<INamedTypeSymbol> Walk(IEnumerable<ITypeSymbol> roots, INamedTypeSymbol union)
    {
        using var pending = BoundedGraphWalk<ITypeSymbol>.Create(SymbolEqualityComparer.Default, maxVisited: 4096, maxDepth: 64);
        foreach (var root in roots)
        {
            this.Enqueue(pending, root, 0);
        }

        while (pending.TryDequeueBfs(out var symbol, out int depth))
        {
            if (symbol.TypeKind is TypeKind.Pointer or TypeKind.FunctionPointer or TypeKind.TypeParameter)
            {
                Unsupported = symbol;
                yield break;
            }

            if (symbol is IArrayTypeSymbol array)
            {
                this.Enqueue(pending, array.ElementType, depth + 1);
                continue;
            }

            if (symbol is not INamedTypeSymbol type)
            {
                continue;
            }

            if (type.AllInterfaces.Any(i => AuthoringSymbols.Is(i, union)))
            {
                yield return type;
                continue;
            }

            this.EnqueueNamedTypeChildren(type, depth, pending);
        }
    }

    /// <remarks>
    /// The first rejected node is the one the previous FIFO walk would encounter beyond its limits. Finish yielding the already
    /// queued nodes, but never grow the frontier after that rejection.
    /// </remarks>
    private void Enqueue(BoundedGraphWalk<ITypeSymbol> pending, ITypeSymbol type, int depth)
    {
        if (Unsupported is null && !pending.TryEnqueue(type, depth) && !pending.HasVisited(type))
        {
            Unsupported = type;
        }
    }

    private void EnqueueNamedTypeChildren(
        INamedTypeSymbol type,
        int depth,
        BoundedGraphWalk<ITypeSymbol> pending)
    {
        if (RoslynSymbols.NullableValueType(type) is not null ||
            AuthoringSymbols.Is(type.OriginalDefinition, memory) || AuthoringSymbols.Is(type.OriginalDefinition, readOnlyMemory))
        {
            this.Enqueue(pending, type.TypeArguments[0], depth + 1);
            return;
        }

        if (type.SpecialType != SpecialType.None && type.OriginalDefinition.SpecialType != SpecialType.System_Collections_Generic_IEnumerable_T)
        {
            return;
        }

        foreach (var attribute in type.GetAttributes())
        {
            if (AuthoringSymbols.Is(attribute.AttributeClass, derived) &&
                RoslynSymbols.ConstructorValue(attribute, 0) is ITypeSymbol subtype)
            {
                this.Enqueue(pending, subtype, depth + 1);
            }
        }

        if (this.TryEnqueueCollectionElements(type, depth, pending))
        {
            return;
        }

        if (type.BaseType is { } parent)
        {
            this.Enqueue(pending, parent, depth + 1);
        }

        if (type.TypeKind == TypeKind.Interface)
        {
            foreach (var inherited in type.Interfaces)
            {
                this.Enqueue(pending, inherited, depth + 1);
            }
        }

        foreach (var member in type.GetMembers())
        {
            if (!member.IsStatic && (member is IPropertySymbol or IFieldSymbol) && SerializedType(member) is { } child)
            {
                this.Enqueue(pending, child, depth + 1);
            }
        }
    }

    private bool TryEnqueueCollectionElements(
        INamedTypeSymbol type,
        int depth,
        BoundedGraphWalk<ITypeSymbol> pending)
    {
        var collection = false;
        foreach (var candidate in type.AllInterfaces.Prepend(type))
        {
            if (candidate.OriginalDefinition.SpecialType != SpecialType.System_Collections_Generic_IEnumerable_T &&
                !AuthoringSymbols.Is(candidate.OriginalDefinition, asyncEnumerable))
            {
                continue;
            }

            collection = true;
            this.Enqueue(pending, candidate.TypeArguments[0], depth + 1);
        }

        return collection;
    }

    private ITypeSymbol? SerializedType(ISymbol member)
    {
        var attributes = member.GetAttributes();
        var ignored = attributes.FirstOrDefault(a => AuthoringSymbols.Is(a.AttributeClass, ignore));
        if (ignored is not null && !ignored.NamedArguments.Any(pair => pair.Key == nameof(JsonIgnoreAttribute.Condition) &&
            pair.Value.Value is int condition && condition != (int)JsonIgnoreCondition.Always))
        {
            return null;
        }

        var included = attributes.Any(a => AuthoringSymbols.Is(a.AttributeClass, include));
        return member switch
        {
            IFieldSymbol field when included => field.Type,
            IPropertySymbol { IsIndexer: false } property when included ||
                property.GetMethod?.DeclaredAccessibility == Accessibility.Public ||
                property.SetMethod?.DeclaredAccessibility == Accessibility.Public => property.Type,
            _ => null,
        };
    }

    /// <summary>The largest depth of a type that has a portable shape.</summary>
    private const int MaximumShapeDepth = 16;

    /// <summary>The largest integer that a JSON number holds exactly.</summary>
    private const long MaximumSafeInteger = 9007199254740991;

    /// <summary>Gives the JSON name of a member under the declared profile: <c>JsonPropertyName</c>, or else the camel case rule.</summary>
    /// <param name="member">The property or the field.</param>
    /// <returns>The name that the serializer writes.</returns>
    internal static string JsonName(ISymbol member)
    {
        var attribute = member.GetAttributes().FirstOrDefault(static a =>
            a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonPropertyNameAttribute");
        return RoslynSymbols.ConstructorValue(attribute, 0) as string ?? CamelCase(member.Name);
    }

    /// <summary>The camel case rule of <c>JsonNamingPolicy.CamelCase</c>.</summary>
    /// <param name="name">The name of the member.</param>
    /// <returns>The name in camel case.</returns>
    internal static string CamelCase(string name)
    {
        if (name.Length == 0 || !char.IsUpper(name[0]))
        {
            return name;
        }

        var characters = name.ToCharArray();
        for (int index = 0; index < characters.Length; index++)
        {
            if (index == 1 && !char.IsUpper(characters[index]))
            {
                break;
            }

            bool hasNext = index + 1 < characters.Length;
            if (index > 0 && hasNext && !char.IsUpper(characters[index + 1]))
            {
                LowerIfFollowedBySpace(characters, index);
                break;
            }

            characters[index] = char.ToLowerInvariant(characters[index]);
        }

        return new string(characters);
    }

    private static void LowerIfFollowedBySpace(char[] characters, int index)
    {
        if (characters[index + 1] == ' ')
        {
            characters[index] = char.ToLowerInvariant(characters[index]);
        }
    }

    /// <summary>
    /// Derives the closed schema shape of a type under the declared profile of a portable catalog: a name is
    /// <c>JsonPropertyName</c> or camel case, an enum is an integer, an instant and a duration are the portable strings,
    /// and every other number is a JSON number. An object is closed, and each member that cannot be null is required.
    /// </summary>
    /// <param name="type">The type of a state, a request, a result or a payload.</param>
    /// <param name="refusal">The reason that the type has no shape, or null.</param>
    /// <returns>The RFC 8785 canonical text of the shape, or null when the type has no portable shape.</returns>
    internal string? Shape(ITypeSymbol type, out string? refusal)
    {
        using var jsonScope = PooledJsonWriterScope.RentDefaultEscaping();
        refusal = this.WriteShape(jsonScope.Writer, type, [], 0);
        if (refusal is not null)
        {
            return null;
        }

        return CanonicalGraphJson.TryCanonicalize(jsonScope.WrittenSpan, out var canonical, out _)
            ? Encoding.UTF8.GetString(canonical)
            : throw new InvalidOperationException("The schema shape is not valid JSON.");
    }

    private string? WriteShape(Utf8JsonWriter writer, ITypeSymbol type, List<ITypeSymbol> path, int depth)
    {
        var nullable = type.NullableAnnotation == NullableAnnotation.Annotated && type.IsReferenceType;
        if (RoslynSymbols.NullableValueType(type) is { } wrapped)
        {
            nullable = true;
            type = wrapped;
        }

        if (depth > MaximumShapeDepth || path.Any(seen => SymbolEqualityComparer.Default.Equals(seen, type)))
        {
            return $"'{type.Name}' is recursive or deeper than {MaximumShapeDepth.ToString(CultureInfo.InvariantCulture)} levels";
        }

        void Start(string kind)
        {
            writer.WriteStartObject();
            writer.WriteString("type", kind);
            if (nullable)
            {
                writer.WriteBoolean("nullable", true);
            }
        }

        if (type.GetAttributes().Any(static a =>
            a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonConverterAttribute"))
        {
            return $"'{type.Name}' declares a converter";
        }

        if (type.TypeKind == TypeKind.Enum)
        {
            var enumType = (INamedTypeSymbol)type;
            var isFlags = enumType.GetAttributes().Any(static a =>
                a.AttributeClass?.ToDisplayString() == "System.FlagsAttribute");
            var values = new List<long>();
            foreach (var field in enumType.GetMembers().OfType<IFieldSymbol>().Where(static f => f.HasConstantValue))
            {
                if (!TryPortableEnumConstant(field.ConstantValue, out var constantValue))
                {
                    return $"'{type.Name}.{field.Name}' is outside the portable integer range";
                }

                values.Add(constantValue);
            }

            Start("integer");
            if (isFlags)
            {
                var (minimum, maximum) = IntegerRange(enumType.EnumUnderlyingType?.SpecialType ?? SpecialType.System_Int32);
                writer.WriteNumber("minimum", minimum);
                writer.WriteNumber("maximum", maximum);
            }
            else if (values.Count > 0)
            {
                writer.WriteNumber("minimum", values.Min());
                writer.WriteNumber("maximum", values.Max());
            }

            writer.WriteEndObject();
            return null;
        }

        switch (type.SpecialType)
        {
            case SpecialType.System_Boolean:
                Start("boolean");
                writer.WriteEndObject();
                return null;
            case SpecialType.System_String:
                Start("string");
                writer.WriteEndObject();
                return null;
            case SpecialType.System_Decimal or SpecialType.System_Double or SpecialType.System_Single:
                Start("number");
                writer.WriteEndObject();
                return null;
            case SpecialType.System_Int32 or SpecialType.System_Int16 or SpecialType.System_SByte or SpecialType.System_Byte
                or SpecialType.System_UInt16 or SpecialType.System_UInt32 or SpecialType.System_Int64 or SpecialType.System_UInt64:
                Start("integer");
                var (minimum, maximum) = IntegerRange(type.SpecialType);
                writer.WriteNumber("minimum", minimum);
                writer.WriteNumber("maximum", maximum);
                writer.WriteEndObject();
                return null;
            case SpecialType.None:
                break;
            default:
                return $"'{type.ToDisplayString()}' has no portable shape";
        }

        switch (type.ToDisplayString())
        {
            case "System.DateTimeOffset":
                Start("string");
                writer.WriteString("format", "instant");
                writer.WriteEndObject();
                return null;
            case "System.TimeSpan":
                Start("string");
                writer.WriteString("format", "duration");
                writer.WriteEndObject();
                return null;
            case "System.Guid":
                Start("string");
                writer.WriteEndObject();
                return null;
        }

        if (type is IArrayTypeSymbol { Rank: 1, ElementType.SpecialType: SpecialType.System_Byte })
        {
            return $"'{type.ToDisplayString()}' is encoded as base64 and has no portable shape";
        }

        if (ElementOf(type) is { } element)
        {
            Start("array");
            writer.WritePropertyName("items");
            path.Add(type);
            var failure = this.WriteShape(writer, element, path, depth + 1);
            path.RemoveAt(path.Count - 1);
            writer.WriteEndObject();
            return failure;
        }

        return this.WriteObject(writer, type, path, depth, Start);
    }

    private string? WriteObject(Utf8JsonWriter writer, ITypeSymbol type, List<ITypeSymbol> path, int depth, Action<string> start)
    {
        if (type is not INamedTypeSymbol { TypeKind: TypeKind.Class or TypeKind.Struct, IsAbstract: false } named ||
            named.IsTupleType || named.AllInterfaces.Any(i => i.SpecialType == SpecialType.System_Collections_IEnumerable))
        {
            return $"'{type.ToDisplayString()}' has no portable shape";
        }

        if (named.GetAttributes().Any(a => AuthoringSymbols.Is(a.AttributeClass, derived) ||
            a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonConverterAttribute"))
        {
            return $"'{type.Name}' declares a converter or derived types";
        }

        if (this.CollectObjectShapeMembers(named, out var members) is { } memberFailure)
        {
            return memberFailure;
        }

        start("object");
        writer.WritePropertyName("properties");
        writer.WriteStartObject();
        var required = new List<string>();
        path.Add(type);
        foreach (var (name, memberType) in members.OrderBy(static m => m.Name, StringComparer.Ordinal))
        {
            writer.WritePropertyName(name);
            var failure = this.WriteShape(writer, memberType, path, depth + 1);
            if (failure is not null)
            {
                path.RemoveAt(path.Count - 1);
                return failure;
            }

            if (memberType.NullableAnnotation != NullableAnnotation.Annotated &&
                memberType.OriginalDefinition.SpecialType != SpecialType.System_Nullable_T)
            {
                required.Add(name);
            }
        }

        path.RemoveAt(path.Count - 1);
        writer.WriteEndObject();
        writer.WritePropertyName("required");
        writer.WriteStartArray();
        foreach (var name in required)
        {
            writer.WriteStringValue(name);
        }

        writer.WriteEndArray();
        writer.WriteBoolean("closed", true);
        writer.WriteEndObject();
        return null;
    }

    private string? CollectObjectShapeMembers(
        INamedTypeSymbol named,
        out List<(string Name, ITypeSymbol Type)> members)
    {
        members = new List<(string Name, ITypeSymbol Type)>();
        var overridden = new HashSet<ISymbol>(SymbolEqualityComparer.Default);
        var seenNames = new HashSet<string>(StringComparer.Ordinal);
        for (var current = named; current is not null && current.SpecialType != SpecialType.System_Object; current = current.BaseType)
        {
            foreach (var member in current.GetMembers().Where(static m => !m.IsStatic && !m.IsImplicitlyDeclared))
            {
                if (this.CollectSingleObjectShapeMember(named.Name, member, overridden, seenNames, members) is { } failure)
                {
                    return failure;
                }
            }
        }

        return null;
    }

    private string? CollectSingleObjectShapeMember(
        string ownerTypeName,
        ISymbol member,
        HashSet<ISymbol> overridden,
        HashSet<string> seenNames,
        List<(string Name, ITypeSymbol Type)> members)
    {
        if (member is IPropertySymbol { OverriddenProperty: { } overriddenBase })
        {
            RecordOverriddenShapeAncestors(overriddenBase, overridden);
        }

        if (overridden.Contains(member))
        {
            return null;
        }

        var attributes = member.GetAttributes();
        if (this.TryEvaluateIgnoreStatus(ownerTypeName, member.Name, attributes, out var ignoreFailure))
        {
            return ignoreFailure;
        }

        var included = attributes.Any(a => AuthoringSymbols.Is(a.AttributeClass, include));
        var memberType = member switch
        {
            IFieldSymbol field when included => field.Type,
            IPropertySymbol { IsIndexer: false } property when included ||
                property.GetMethod?.DeclaredAccessibility == Accessibility.Public => property.Type,
            _ => null,
        };
        if (memberType is null)
        {
            return null;
        }

        if (attributes.Any(a =>
            a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonConverterAttribute" &&
            !IsAllowedMemberConverter(a, memberType)))
        {
            return $"'{ownerTypeName}.{member.Name}' declares a converter";
        }

        var jsonName = JsonName(member);
        if (!seenNames.Add(jsonName))
        {
            return $"'{ownerTypeName}' declares duplicate JSON member '{jsonName}'";
        }

        members.Add((jsonName, memberType));
        return null;
    }

    private static void RecordOverriddenShapeAncestors(IPropertySymbol overriddenBase, HashSet<ISymbol> overridden)
    {
        for (var ancestor = overriddenBase; ancestor is not null; ancestor = ancestor.OverriddenProperty)
        {
            overridden.Add(ancestor);
        }
    }

    private bool TryEvaluateIgnoreStatus(
        string ownerTypeName,
        string memberName,
        ImmutableArray<AttributeData> attributes,
        out string? failure)
    {
        failure = null;
        var ignored = attributes.FirstOrDefault(a => AuthoringSymbols.Is(a.AttributeClass, ignore));
        if (ignored is null)
        {
            return false;
        }

        if (!RoslynSymbols.TryGetNamedArg(ignored, nameof(JsonIgnoreAttribute.Condition), out var condition)
            || condition.Value is (int)JsonIgnoreCondition.Always)
        {
            return true;
        }

        if (condition.Value is (int)JsonIgnoreCondition.Never)
        {
            return false;
        }

        failure = $"'{ownerTypeName}.{memberName}' is ignored under a condition";
        return true;
    }

    private static ITypeSymbol? ElementOf(ITypeSymbol type)
    {
        if (type is IArrayTypeSymbol { Rank: 1 } array)
        {
            return array.ElementType;
        }

        if (type is not INamedTypeSymbol { IsGenericType: true, TypeArguments.Length: 1 } named)
        {
            return null;
        }

        var name = named.OriginalDefinition.ToDisplayString();
        return name is "System.Collections.Immutable.ImmutableArray<T>" or "System.Collections.Generic.List<T>" or
            "System.Collections.Generic.IReadOnlyList<T>" or "System.Collections.Generic.IList<T>" or
            "System.Collections.Generic.IReadOnlyCollection<T>" or "System.Collections.Generic.ICollection<T>" or
            "System.Collections.Generic.IEnumerable<T>" or "System.Collections.Immutable.IImmutableList<T>"
            ? named.TypeArguments[0]
            : null;
    }

    private static bool TryPortableEnumConstant(object? constant, out long value)
    {
        switch (constant)
        {
            case ulong unsignedValue when unsignedValue <= (ulong)MaximumSafeInteger:
                value = (long)unsignedValue;
                return true;
            case ulong:
                value = 0;
                return false;
            case long signedValue:
                value = signedValue;
                return signedValue is >= -MaximumSafeInteger and <= MaximumSafeInteger;
            case int or short or sbyte or byte or ushort or uint:
                value = Convert.ToInt64(constant, CultureInfo.InvariantCulture);
                return true;
            default:
                value = 0;
                return false;
        }
    }

    private static bool IsAllowedMemberConverter(AttributeData attribute, ITypeSymbol memberType)
    {
        if (attribute.ConstructorArguments.Length != 1
            || !RoslynSymbols.TryGetConstructorArg(attribute, 0, out var arg)
            || arg.Value is not ITypeSymbol converterType)
        {
            return false;
        }

        var underlying = RoslynSymbols.NullableValueType(memberType) ?? memberType;
        return (converterType.ToDisplayString(), underlying.ToDisplayString()) switch
        {
            ("Bifrost.Services.Compilation.PortableInstantConverter", "System.DateTimeOffset") => true,
            ("Bifrost.Services.Compilation.PortableDurationConverter", "System.TimeSpan") => true,
            _ => false,
        };
    }

    private static (long Minimum, long Maximum) IntegerRange(SpecialType type) => type switch
    {
        SpecialType.System_Int32 => (int.MinValue, int.MaxValue),
        SpecialType.System_Int16 => (short.MinValue, short.MaxValue),
        SpecialType.System_SByte => (sbyte.MinValue, sbyte.MaxValue),
        SpecialType.System_Byte => (byte.MinValue, byte.MaxValue),
        SpecialType.System_UInt16 => (ushort.MinValue, ushort.MaxValue),
        SpecialType.System_UInt32 => (uint.MinValue, uint.MaxValue),
        SpecialType.System_UInt64 => (0, MaximumSafeInteger),
        _ => (-MaximumSafeInteger, MaximumSafeInteger),
    };
}
