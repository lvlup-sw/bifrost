// =============================================================================
// <copyright file="SerializerContractValidation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Collections;
using Bifrost.Contracts;

namespace Bifrost.Services.Compilation;

public static partial class HostPreflight
{
    private static readonly ConditionalWeakTable<JsonTypeInfo, object> ValidatedContracts = new();
    private static readonly ConditionalWeakTable<JsonTypeInfo, object> ValidatedProfiles = new();
    private static readonly object ValidatedMarker = new();

    /// <summary>Verifies the configured reader graph, including fields exposed only by serializer options.</summary>
    internal static void ValidateSerializerContract(JsonTypeInfo reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (reader.IsReadOnly && reader.Options.IsReadOnly && ValidatedContracts.TryGetValue(reader, out _))
        {
            return;
        }

        using var contracts = BoundedGraphWalk<JsonTypeInfo>.Create(
            ReferenceEqualityComparer.Instance, maxVisited: 4096, maxDepth: 64);
        WalkContracts(reader, contracts);
        var visited = contracts.Visited;
        foreach (var validated in visited)
        {
            ValidatedContracts.TryAdd(validated, ValidatedMarker);
        }
    }

    /// <summary>
    /// Verifies that the configured reader graph follows the declared data profile of a portable program: members have
    /// the name of <c>JsonPropertyName</c> or else the camel case rule, an enum is an integer, a number is a JSON number,
    /// an instant and a duration are the portable strings, and no member is left out of the output.
    /// </summary>
    /// <remarks>
    /// The check probes the registered serializer, so a naming policy, an enum converter, a number handling option or
    /// a converter that changes the form of a value fails here, at startup, and not when a program reads its data.
    /// </remarks>
    /// <param name="reader">The registered metadata of a state, a job or a signal payload.</param>
    /// <exception cref="InvalidOperationException">The serializer does not follow the profile.</exception>
    internal static void ValidatePortableProfile(JsonTypeInfo reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (reader.IsReadOnly && reader.Options.IsReadOnly && ValidatedProfiles.TryGetValue(reader, out _))
        {
            return;
        }

        using var contracts = BoundedGraphWalk<JsonTypeInfo>.Create(
            ReferenceEqualityComparer.Instance, maxVisited: 4096, maxDepth: 64);
        WalkContracts(reader, contracts);
        var visited = contracts.Visited;
        foreach (var contract in visited)
        {
            CheckProfile(contract);
        }

        foreach (var validated in visited)
        {
            ValidatedContracts.TryAdd(validated, ValidatedMarker);
            ValidatedProfiles.TryAdd(validated, ValidatedMarker);
        }
    }

    private static void WalkContracts(JsonTypeInfo reader, BoundedGraphWalk<JsonTypeInfo> pending)
    {
        pending.TryEnqueue(reader);
        while (pending.TryDequeueBfs(out var contract, out var depth))
        {
            ExpandContract(contract, depth + 1, pending);
        }
    }

    private static void EnqueueContract(BoundedGraphWalk<JsonTypeInfo> pending, JsonTypeInfo reader, int depth)
    {
        if (!pending.TryEnqueue(reader, depth) && !pending.HasVisited(reader))
        {
            throw UnsupportedReader();
        }
    }

    private static void ExpandContract(
        JsonTypeInfo contract,
        int childDepth,
        BoundedGraphWalk<JsonTypeInfo> pending)
    {
        contract.Options.MakeReadOnly();
        contract.MakeReadOnly();
        if (contract.Converter is IWorkflowUnionReader union)
        {
            EnqueueCaseReaders(union, childDepth, pending);
            return;
        }

#if NET11_0_OR_GREATER
        if (typeof(System.Runtime.CompilerServices.IUnion).IsAssignableFrom(contract.Type))
        {
            throw UnsupportedReader();
        }
#endif

        if ((contract.Converter.GetType().Assembly != typeof(JsonSerializer).Assembly && !IsPortableConverter(contract.Converter)) ||
            contract.Type == typeof(object) ||
            !IsDeclaredResolver(contract.OriginatingResolver) ||
            HasUndeclaredResolver(contract.Options.TypeInfoResolverChain))
        {
            throw UnsupportedReader();
        }

        EnqueueTypeIfPresent(contract.Options, contract.KeyType, childDepth, pending);
        EnqueueTypeIfPresent(contract.Options, contract.ElementType, childDepth, pending);
        if (contract.PolymorphismOptions is { } polymorphism)
        {
            foreach (var derived in polymorphism.DerivedTypes)
            {
                EnqueueTypeIfPresent(contract.Options, derived.DerivedType, childDepth, pending);
            }
        }

        foreach (var member in contract.Properties)
        {
            ExpandProperty(contract, member, childDepth, pending);
        }
    }

    private static bool HasUndeclaredResolver(IList<IJsonTypeInfoResolver> resolvers)
    {
        for (var i = 0; i < resolvers.Count; i++)
        {
            if (!IsDeclaredResolver(resolvers[i]))
            {
                return true;
            }
        }

        return false;
    }

    private static void EnqueueCaseReaders(
        IWorkflowUnionReader union,
        int childDepth,
        BoundedGraphWalk<JsonTypeInfo> pending)
    {
        foreach (var payload in union.CaseReaders)
        {
            EnqueueContract(pending, payload, childDepth);
        }
    }

    private static void EnqueueTypeIfPresent(
        JsonSerializerOptions options,
        Type? type,
        int childDepth,
        BoundedGraphWalk<JsonTypeInfo> pending)
    {
        if (type is not null)
        {
            EnqueueContract(pending, options.GetTypeInfo(type), childDepth);
        }
    }

    private static void ExpandProperty(
        JsonTypeInfo contract,
        JsonPropertyInfo member,
        int childDepth,
        BoundedGraphWalk<JsonTypeInfo> pending)
    {
        if (member.Get is null && member.Set is null)
        {
            return;
        }

        if (!IsDeclaredMember(contract, member))
        {
            throw UnsupportedReader();
        }

        if (member.CustomConverter is IWorkflowUnionReader versioned)
        {
            EnqueueCaseReaders(versioned, childDepth, pending);
            return;
        }

        if (member.CustomConverter is { } custom)
        {
            ExpandCustomConvertedProperty(contract.Options, member.PropertyType, custom, childDepth, pending);
            return;
        }

        EnqueueTypeIfPresent(contract.Options, member.PropertyType, childDepth, pending);
    }

    private static void ExpandCustomConvertedProperty(
        JsonSerializerOptions options,
        Type propertyType,
        JsonConverter custom,
        int childDepth,
        BoundedGraphWalk<JsonTypeInfo> pending)
    {
        var underlying = Nullable.GetUnderlyingType(propertyType) ?? propertyType;
        if (custom is PortableInstantConverter && underlying == typeof(DateTimeOffset))
        {
            return;
        }

        if (custom is PortableDurationConverter && underlying == typeof(TimeSpan))
        {
            return;
        }

        if (custom.GetType().Assembly != typeof(JsonSerializer).Assembly)
        {
            throw UnsupportedReader();
        }

        EnqueueTypeIfPresent(options, propertyType, childDepth, pending);
    }

    private static bool IsPortableConverter(JsonConverter converter) =>
        converter is PortableInstantConverter or PortableDurationConverter;

    private static void CheckProfile(JsonTypeInfo contract)
    {
        var options = contract.Options;
        if (options.NumberHandling != JsonNumberHandling.Strict || contract.NumberHandling is not (null or JsonNumberHandling.Strict))
        {
            throw ProfileMismatch(contract.Type, "numbers must be JSON numbers, with no string form");
        }

        if (options.DefaultIgnoreCondition != JsonIgnoreCondition.Never ||
            options.IgnoreReadOnlyProperties ||
            options.IgnoreReadOnlyFields)
        {
            throw ProfileMismatch(contract.Type, "no member may be left out of the output");
        }

        var type = Nullable.GetUnderlyingType(contract.Type) ?? contract.Type;
        if (ProbeOf(type) is { } probe && Write(options, type, probe.Sample) != probe.Expected)
        {
            throw ProfileMismatch(type, "the serializer writes the value in another form than " + probe.Expected);
        }

        if (type.IsEnum)
        {
            foreach (var name in Enum.GetNames(type))
            {
                if (!long.TryParse(Write(options, type, Enum.Parse(type, name)), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _))
                {
                    throw ProfileMismatch(type, "an enum must be written as an integer");
                }
            }
        }

        foreach (var member in contract.Properties)
        {
            var memberInfo = member.AttributeProvider as MemberInfo;
            var ignoreCondition = memberInfo?.GetCustomAttribute<JsonIgnoreAttribute>()?.Condition;
            if (member.Get is null && member.Set is null)
            {
                if (ignoreCondition is not (null or JsonIgnoreCondition.Always))
                {
                    throw ProfileMismatch(contract.Type, $"member '{member.Name}' must not be conditionally omitted");
                }

                continue;
            }

            if (member.Get is null || member.ShouldSerialize is not null ||
                ignoreCondition is not (null or JsonIgnoreCondition.Never))
            {
                throw ProfileMismatch(contract.Type, $"member '{member.Name}' must not be left out of the output");
            }

            if (member.NumberHandling is not (null or JsonNumberHandling.Strict))
            {
                throw ProfileMismatch(contract.Type, $"member '{member.Name}' must be a JSON number, with no string form");
            }

            if (member.CustomConverter is { } customConverter && !IsPortableConverter(customConverter) && customConverter is not IWorkflowUnionReader)
            {
                throw ProfileMismatch(contract.Type, $"member '{member.Name}' declares a converter outside the portable data profile");
            }

            var declared = memberInfo is not null
                ? memberInfo.GetCustomAttribute<JsonPropertyNameAttribute>()?.Name ?? JsonNamingPolicy.CamelCase.ConvertName(memberInfo.Name)
                : null;
            if (declared is null)
            {
                throw ProfileMismatch(contract.Type, $"the member '{member.Name}' has no declared name to compare");
            }

            if (!StringComparer.Ordinal.Equals(declared, member.Name))
            {
                throw ProfileMismatch(contract.Type, $"the member '{declared}' is written as '{member.Name}'");
            }
        }
    }

    private static (object Sample, string Expected)? ProbeOf(Type type) => Type.GetTypeCode(type) switch
    {
        TypeCode.Boolean => (true, "true"),
        TypeCode.String => ("a", "\"a\""),
        TypeCode.Int16 => ((short)7, "7"),
        TypeCode.Int32 => (7, "7"),
        TypeCode.Int64 => (7L, "7"),
        TypeCode.UInt16 => ((ushort)7, "7"),
        TypeCode.UInt32 => (7U, "7"),
        TypeCode.UInt64 => (7UL, "7"),
        TypeCode.Byte => ((byte)7, "7"),
        TypeCode.SByte => ((sbyte)7, "7"),
        TypeCode.Decimal => (1.5m, "1.5"),
        TypeCode.Double => (1.5d, "1.5"),
        TypeCode.Single => (1.5f, "1.5"),
        _ when type == typeof(DateTimeOffset) => (new DateTimeOffset(2026, 3, 1, 10, 0, 0, 123, TimeSpan.Zero), "\"2026-03-01T10:00:00.123Z\""),
        _ when type == typeof(TimeSpan) => (TimeSpan.FromMilliseconds(1500), "\"PT1.5S\""),
        _ => null,
    };

    private static string Write(JsonSerializerOptions options, Type type, object? value) =>
        JsonSerializer.Serialize(value, options.GetTypeInfo(type));

    private static InvalidOperationException ProfileMismatch(Type type, string reason) =>
        new($"BF119: The serializer does not follow the declared data profile of a portable program for '{type.Name}': {reason}.");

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

    internal static bool TryReadPortableInstantToken(ref Utf8JsonReader reader, out long milliseconds)
    {
        milliseconds = 0;
        if (reader.TokenType != JsonTokenType.String)
        {
            return false;
        }

        if (!reader.HasValueSequence && !reader.ValueIsEscaped)
        {
            return Bifrost.Execution.Portable.PortableText.TryReadInstant(reader.ValueSpan, out milliseconds);
        }

        string? decoded = reader.GetString();
        if (decoded is null || Encoding.UTF8.GetMaxByteCount(decoded.Length) > 128)
        {
            return false;
        }

        Span<byte> scratch = stackalloc byte[128];
        int written = Encoding.UTF8.GetBytes(decoded, scratch);
        return Bifrost.Execution.Portable.PortableText.TryReadInstant(scratch[..written], out milliseconds);
    }

    internal static bool TryReadPortableDurationToken(ref Utf8JsonReader reader, out long milliseconds)
    {
        milliseconds = 0;
        if (reader.TokenType != JsonTokenType.String)
        {
            return false;
        }

        if (!reader.HasValueSequence && !reader.ValueIsEscaped)
        {
            return Bifrost.Execution.Portable.PortableText.TryReadDuration(reader.ValueSpan, out milliseconds);
        }

        string? decoded = reader.GetString();
        if (decoded is null || Encoding.UTF8.GetMaxByteCount(decoded.Length) > 128)
        {
            return false;
        }

        Span<byte> scratch = stackalloc byte[128];
        int written = Encoding.UTF8.GetBytes(decoded, scratch);
        return Bifrost.Execution.Portable.PortableText.TryReadDuration(scratch[..written], out milliseconds);
    }
}

/// <summary>Reads and writes an instant in its one portable text form, as the data profile of a portable program requires.</summary>
/// <remarks>The form is a UTC date and time with three digits of milliseconds and a <c>Z</c>, such as <c>2026-03-01T10:00:00.123Z</c>.</remarks>
public sealed class PortableInstantConverter : JsonConverter<DateTimeOffset>
{
    /// <inheritdoc/>
    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        HostPreflight.TryReadPortableInstantToken(ref reader, out var milliseconds)
            ? DateTimeOffset.MinValue.AddMilliseconds(milliseconds)
            : throw new JsonException("An instant is a UTC date and time with milliseconds, such as 2026-03-01T10:00:00.123Z.");

    /// <inheritdoc/>
    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(writer);
        Span<byte> text = stackalloc byte[32];
        if (!Bifrost.Execution.Portable.PortableText.TryFromDateTime(value, out var milliseconds))
        {
            throw new JsonException("An instant is in the years 0001 to 9999.");
        }

        writer.WriteStringValue(text[..Bifrost.Execution.Portable.PortableText.WriteInstant(milliseconds, text)]);
    }
}

/// <summary>Reads and writes a duration in its one portable text form, as the data profile of a portable program requires.</summary>
/// <remarks>
/// The form is <c>PT</c>, whole seconds, an optional fraction of at most three digits, and <c>S</c>, such as <c>PT1.5S</c>.
/// The contract has no negative duration, no duration above <c>PT99999999999.999S</c> and no part finer than a
/// millisecond. The converter refuses to write such a value, so the C# binding of a portable catalog fails where the
/// evaluator fails, and it never writes text outside the one form.
/// </remarks>
public sealed class PortableDurationConverter : JsonConverter<TimeSpan>
{
    /// <inheritdoc/>
    public override TimeSpan Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        HostPreflight.TryReadPortableDurationToken(ref reader, out var milliseconds)
            ? TimeSpan.FromMilliseconds(milliseconds)
            : throw new JsonException("A duration is PT, seconds, an optional fraction and S, such as PT1.5S.");

    /// <inheritdoc/>
    public override void Write(Utf8JsonWriter writer, TimeSpan value, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(writer);
        long ticks = value.Ticks;
        if (ticks < 0 || ticks % TimeSpan.TicksPerMillisecond != 0
            || ticks / TimeSpan.TicksPerMillisecond > Bifrost.Execution.Portable.PortableText.MaximumDuration)
        {
            throw new JsonException("A duration is not negative, is at most PT99999999999.999S and has no part finer than a millisecond.");
        }

        Span<byte> text = stackalloc byte[32];
        writer.WriteStringValue(text[..Bifrost.Execution.Portable.PortableText.WriteDuration(ticks / TimeSpan.TicksPerMillisecond, text)]);
    }
}
#endif
