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

    private static HostPreflightReport Check(JsonTypeInfo reader)
    {
        var builder = Service.Create("order-export");
        OrderExportDeclaration.Define(builder);
        var compiled = ServiceCompiler.Compile(builder.Build()).Service!;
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
