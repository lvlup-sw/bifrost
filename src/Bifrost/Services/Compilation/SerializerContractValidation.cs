// =============================================================================
// <copyright file="SerializerContractValidation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;

namespace Bifrost.Services.Compilation;

public static partial class HostPreflight
{
    private static readonly ConditionalWeakTable<JsonTypeInfo, object> ValidatedContracts = new();
    private static readonly object ValidatedMarker = new();

    /// <summary>Verifies the configured reader graph, including fields exposed only by serializer options.</summary>
    internal static void ValidateSerializerContract(JsonTypeInfo reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (reader.IsReadOnly && reader.Options.IsReadOnly && ValidatedContracts.TryGetValue(reader, out _))
        {
            return;
        }

        var pending = new Queue<(JsonTypeInfo Reader, int Depth)>();
        var visited = new HashSet<JsonTypeInfo>(ReferenceEqualityComparer.Instance);
        pending.Enqueue((reader, 0));
        while (pending.TryDequeue(out var item))
        {
            var contract = item.Reader;
            if (!visited.Add(contract))
            {
                continue;
            }

            if (item.Depth > 64 || visited.Count > 4096)
            {
                throw UnsupportedReader();
            }

            contract.Options.MakeReadOnly();
            contract.MakeReadOnly();
            if (contract.Converter is IWorkflowUnionReader union)
            {
                foreach (var payload in union.CaseReaders)
                {
                    pending.Enqueue((payload, item.Depth + 1));
                }

                continue;
            }

#if NET11_0_OR_GREATER
            if (typeof(System.Runtime.CompilerServices.IUnion).IsAssignableFrom(contract.Type))
            {
                throw UnsupportedReader();
            }
#endif

            if (contract.Converter.GetType().Assembly != typeof(JsonSerializer).Assembly ||
                contract.Type == typeof(object) ||
                !IsDeclaredResolver(contract.OriginatingResolver) ||
                contract.Options.TypeInfoResolverChain.Any(static resolver => !IsDeclaredResolver(resolver)))
            {
                throw UnsupportedReader();
            }

            void Visit(Type? type)
            {
                if (type is not null)
                {
                    pending.Enqueue((contract.Options.GetTypeInfo(type), item.Depth + 1));
                }
            }

            Visit(contract.KeyType);
            Visit(contract.ElementType);
            if (contract.PolymorphismOptions is { } polymorphism)
            {
                foreach (var derived in polymorphism.DerivedTypes)
                {
                    Visit(derived.DerivedType);
                }
            }

            foreach (var member in contract.Properties)
            {
                if (member.Get is null && member.Set is null)
                {
                    continue;
                }

                if (!IsDeclaredMember(contract, member))
                {
                    throw UnsupportedReader();
                }

                if (member.CustomConverter is IWorkflowUnionReader versioned)
                {
                    foreach (var payload in versioned.CaseReaders)
                    {
                        pending.Enqueue((payload, item.Depth + 1));
                    }
                }
                else if (member.CustomConverter is { } custom && custom.GetType().Assembly != typeof(JsonSerializer).Assembly)
                {
                    throw UnsupportedReader();
                }
                else
                {
                    Visit(member.PropertyType);
                }
            }
        }

        foreach (var validated in visited)
        {
            ValidatedContracts.TryAdd(validated, ValidatedMarker);
        }
    }

    private static bool IsDeclaredResolver(IJsonTypeInfoResolver? resolver) =>
        resolver is JsonSerializerContext || (resolver is DefaultJsonTypeInfoResolver { Modifiers.Count: 0 } &&
            resolver.GetType() == typeof(DefaultJsonTypeInfoResolver));

    private static bool IsDeclaredMember(JsonTypeInfo contract, JsonPropertyInfo member) =>
        member.AttributeProvider switch
        {
            PropertyInfo property => property.PropertyType == member.PropertyType &&
                (property.GetMethod?.IsPublic == true || property.SetMethod?.IsPublic == true ||
                    property.IsDefined(typeof(JsonIncludeAttribute))),
            FieldInfo field => field.FieldType == member.PropertyType &&
                ((contract.Options.IncludeFields && field.IsPublic) || field.IsDefined(typeof(JsonIncludeAttribute))),
            null => contract.OriginatingResolver is JsonSerializerContext,
            _ => false,
        };

    private static InvalidOperationException UnsupportedReader() =>
        new("BF119: Cannot verify serialized workflow members. Supply declared JSON metadata or a versioned WorkflowUnionConverter.");
}
#endif
