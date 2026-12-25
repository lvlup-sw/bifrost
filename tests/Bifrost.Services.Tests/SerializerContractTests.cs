// =============================================================================
// <copyright file="SerializerContractTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class SerializerContractTests
{
    [Test]
    public async Task ConfiguredFieldCannotExposeAnUncheckedDecision()
    {
        var normal = new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() };
        var include = new JsonSerializerOptions(normal) { IncludeFields = true };
        var valid = Check(normal.GetTypeInfo(typeof(Checkpoint)));
        await Assert.That(valid.IsReady).IsTrue();
        var refused = Check(include.GetTypeInfo(typeof(Checkpoint)));
        await Assert.That(refused.ConfigurationErrors.Single().Code).IsEqualTo("BF119");
    }

    [Test]
    public async Task HiddenMembersAndOpaqueConvertersRequireReaderEvidence()
    {
        var resolver = new DefaultJsonTypeInfoResolver();
        resolver.Modifiers.Add(static info => info.Properties.Clear());
        var options = new JsonSerializerOptions { TypeInfoResolver = resolver };
        var refused = Check(options.GetTypeInfo(typeof(Checkpoint)));
        await Assert.That(refused.ConfigurationErrors.Single().Code).IsEqualTo("BF119");
        var decorated = new JsonSerializerOptions
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver().WithAddedModifier(static info => info.Properties.Clear()),
        };
        var hidden = Check(decorated.GetTypeInfo(typeof(Checkpoint)));
        await Assert.That(hidden.ConfigurationErrors.Single().Code).IsEqualTo("BF119");
        var opaque = Check(JsonSerializerOptions.Default.GetTypeInfo(typeof(Opaque)));
        await Assert.That(opaque.ConfigurationErrors.Single().Code).IsEqualTo("BF119");
    }

    [Test]
    public async Task VersionedReadersCoverNestedCasesAndRecursiveState()
    {
        var result = Check(Readers.Default.State);
        await Assert.That(result.IsReady).IsTrue();
        var value = new State(new(new Accepted("id")), null);
        var json = JsonSerializer.Serialize(value, Readers.Default.State);
        await Assert.That(JsonSerializer.Deserialize(json, Readers.Default.State)).IsEqualTo(value);
    }

    private const string EmptyProgram = """
        {"formatVersion":4,"imports":[],"jobs":[],"pools":[],"requiredCapabilities":[],"roleContracts":[],"schedules":[],"schemas":[],"serviceKey":"profile","workflows":[]}
        """;

    internal enum Stage
    {
        New,
        Paid,
        Shipped,
    }

    internal sealed record Order(
        string Id,
        int Count,
        Stage Stage,
        decimal Total,
        DateTimeOffset Due,
        TimeSpan Wait,
        [property: JsonPropertyName("ext_ref")] string Ref,
        string ShipTo,
        Stage? Previous);

    [JsonSourceGenerationOptions(
        PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
        NumberHandling = JsonNumberHandling.Strict,
        Converters = [typeof(PortableInstantConverter), typeof(PortableDurationConverter)])]
    [JsonSerializable(typeof(Order))]
    internal sealed partial class PortableOrders : JsonSerializerContext;

    [JsonSourceGenerationOptions(
        PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower,
        NumberHandling = JsonNumberHandling.Strict,
        Converters = [typeof(PortableInstantConverter), typeof(PortableDurationConverter)])]
    [JsonSerializable(typeof(Order))]
    internal sealed partial class SnakeOrders : JsonSerializerContext;

    private static JsonSerializerOptions Portable(Action<JsonSerializerOptions>? change = null)
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
            NumberHandling = JsonNumberHandling.Strict,
        };
        options.Converters.Add(new PortableInstantConverter());
        options.Converters.Add(new PortableDurationConverter());
        change?.Invoke(options);
        return options;
    }

    private static HostPreflightReport CheckPortable(JsonTypeInfo reader)
    {
        var compiled = ServiceCompiler.CompileJson(EmptyProgram).Service
            ?? throw new InvalidOperationException("EmptyProgram must compile.");
        var requirements = RoleArtifacts.Requirements(compiled.Worker);
        var registration = new HostRegistration(HostExecutionMode.Local, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources);
        var activation = new HostActivationCheck(requirements, registration, ServiceRole.Worker, requirements.Header.GraphDigest, HostConfigurationSource.Json)
        {
            SerializerContracts = [reader],
            PortableProfile = true,
        };
        return HostPreflight.Check(activation, HostProfile.Development);
    }

    /// <summary>A serializer that follows the declared data profile passes, with reflection metadata and with generated metadata.</summary>
    [Test]
    public async Task ASerializerThatFollowsTheDataProfilePassesAtStartup()
    {
        var reflected = Check(Portable().GetTypeInfo(typeof(Order)), format4: true);
        await Assert.That(reflected.IsReady).IsTrue().Because(string.Join("; ", reflected.ConfigurationErrors.Select(e => e.Code + " " + e.Message)));
        var generated = CheckPortable(PortableOrders.Default.Order);
        await Assert.That(generated.IsReady).IsTrue();
    }

    private static HostPreflightReport Check(JsonTypeInfo reader, bool format4) => format4 ? CheckPortable(reader) : Check(reader);

    /// <summary>
    /// A host with another naming policy, enum form, number form, converter or output rule fails at startup with the
    /// reason, and the same serializer still passes for a program that is not portable.
    /// </summary>
    [Test]
    [Arguments("naming", "'Id' is written as 'id'|'Count' is written|is written as")]
    [Arguments("enum", "an enum must be written as an integer")]
    [Arguments("number", "numbers must be JSON numbers")]
    [Arguments("instant", "than \"2026-03-01T10:00:00.123Z\"")]
    [Arguments("duration", "than \"PT1.5S\"")]
    [Arguments("omit", "no member may be left out")]
    public async Task AHostThatBreaksTheDataProfileFailsAtStartup(string change, string reason)
    {
        var options = change switch
        {
            "naming" => Portable(o => o.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower),
            "enum" => Portable(o => o.Converters.Add(new JsonStringEnumConverter())),
            "number" => Portable(o => o.NumberHandling = JsonNumberHandling.AllowReadingFromString),
            "instant" => Portable(o => o.Converters.Remove(o.Converters.OfType<PortableInstantConverter>().Single())),
            "duration" => Portable(o => o.Converters.Remove(o.Converters.OfType<PortableDurationConverter>().Single())),
            _ => Portable(o => o.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull),
        };

        var error = await Assert.That(() => HostPreflight.ValidatePortableProfile(options.GetTypeInfo(typeof(Order)))).Throws<InvalidOperationException>()
            ?? throw new InvalidOperationException("Expected ValidatePortableProfile to throw.");
        await Assert.That(reason.Split('|').Any(part => error.Message.Contains(part, StringComparison.Ordinal))).IsTrue().Because(error.Message);
        await Assert.That(error.Message).Contains("BF119");

        var refused = Check(options.GetTypeInfo(typeof(Order)), format4: true);
        await Assert.That(refused.ConfigurationErrors.Select(e => e.Code)).Contains("BF119");
        var legacy = Check(options.GetTypeInfo(typeof(Order)), format4: false);
        await Assert.That(legacy.IsReady).IsTrue();
    }

    /// <summary>Generated metadata with another naming policy fails too, so the check does not depend on reflection.</summary>
    [Test]
    public async Task GeneratedMetadataWithAnotherNamingPolicyFailsAtStartup()
    {
        var refused = CheckPortable(SnakeOrders.Default.Order);
        await Assert.That(refused.ConfigurationErrors.Select(e => e.Code)).Contains("BF119");
    }

    /// <summary>A converter that rewrites an integer fails the profile, because the portable program reads that integer as a JSON number.</summary>
    [Test]
    public async Task AConverterThatChangesTheFormOfANumberFailsAtStartup()
    {
        var options = Portable(o => o.Converters.Add(new TextIntegerConverter()));
        var error = await Assert.That(() => HostPreflight.ValidatePortableProfile(options.GetTypeInfo(typeof(Order)))).Throws<InvalidOperationException>()
            ?? throw new InvalidOperationException("Expected ValidatePortableProfile to throw.");
        await Assert.That(error.Message).Contains("BF119");
    }

    private sealed class TextIntegerConverter : JsonConverter<int>
    {
        public override int Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            int.Parse(reader.GetString() ?? throw new JsonException("Expected string token."), System.Globalization.CultureInfo.InvariantCulture);

        public override void Write(Utf8JsonWriter writer, int value, JsonSerializerOptions options) => writer.WriteStringValue(value.ToString());
    }

    private static HostPreflightReport Check(JsonTypeInfo reader)
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service
            ?? throw new InvalidOperationException("OrderExportDeclaration must compile.");
        var requirements = RoleArtifacts.Requirements(compiled.Worker);
        var registration = new HostRegistration(HostExecutionMode.Local, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources);
        var activation = new HostActivationCheck(requirements, registration, ServiceRole.Worker, compiled.Digest, HostConfigurationSource.Json)
        {
            SerializerContracts = [reader],
        };
        return HostPreflight.Check(activation, HostProfile.Development);
    }

    internal sealed record Checkpoint(int Id)
    {
        public Dictionary<string, UncheckedDecision[]> Decisions = [];
    }

#if NET11_0_OR_GREATER
    internal union UncheckedDecision(Accepted, Declined);
#else
    internal readonly record struct UncheckedDecision(object Value);
#endif

    [JsonConverter(typeof(OpaqueConverter))]
    internal sealed record Opaque(string Value);

    internal sealed class OpaqueConverter : JsonConverter<Opaque>
    {
        public override Opaque Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            new(reader.GetString()!);

        public override void Write(Utf8JsonWriter writer, Opaque value, JsonSerializerOptions options) =>
            writer.WriteStringValue(value.Value);
    }

    internal sealed record Accepted(string Id);
    internal sealed record Declined(string Reason);
    internal sealed record State(Decision Result, State? Previous);

    [JsonConverter(typeof(DecisionConverter))]
#if NET11_0_OR_GREATER
    internal union Decision(Accepted, Declined);
#else
    internal readonly record struct Decision(object Value);
#endif

    internal sealed class DecisionConverter() : WorkflowUnionConverter<Decision>(
        static item => item.Value,
        Define("yes", "yes.v1", Readers.Default.Accepted, static item => new Decision(item), static _ => true),
        Define("no", "no.v1", Readers.Default.Declined, static item => new Decision(item), static _ => true));

    [JsonSourceGenerationOptions(UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
    [JsonSerializable(typeof(State))]
    [JsonSerializable(typeof(Accepted))]
    [JsonSerializable(typeof(Declined))]
    internal sealed partial class Readers : JsonSerializerContext;
}
