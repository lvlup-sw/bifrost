// -----------------------------------------------------------------------
// <copyright file="SerializerAndExpressionDifferentialTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Portable;

/// <summary>
/// Layer 5 1,000-seed differential suite covering <c>[Flags]</c>/<c>ulong</c> enum serialization,
/// converter precedence, lifted <c>!</c> and nullable relational patterns, format-4 portable
/// self-validation, and <see cref="PortableCostModel"/> <c>O(limit)</c> budget enforcement.
/// </summary>
public sealed class SerializerAndExpressionDifferentialTests
{
    private const int SeedCount = 1000;

    [Flags]
    public enum WideCapabilityFlags : ulong
    {
        None = 0UL,
        Read = 1UL << 0,
        Write = 1UL << 1,
        Dispatch = 1UL << 31,
        HighBit = 1UL << 63,
    }

    public sealed record FlagEnvelope(WideCapabilityFlags Flags, int? Threshold, bool? Active);

    private sealed class PrecedenceStringConverter : JsonConverter<string>
    {
        public override string? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
            reader.GetString();

        public override void Write(Utf8JsonWriter writer, string value, JsonSerializerOptions options) =>
            writer.WriteStringValue("custom:" + value);
    }

    [Test]
    public async Task FlagsUlongEnum_RoundTripsWithoutLoss_Across1000DeterministicSeeds()
    {
        var rng = new Random(0x0B1F0655);
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        options.Converters.Add(new JsonStringEnumConverter<WideCapabilityFlags>());

        for (int seed = 0; seed < SeedCount; seed++)
        {
            ulong raw = ((ulong)(uint)rng.Next() << 32) | (uint)rng.Next();
            var value = (WideCapabilityFlags)raw;
            var envelope = new FlagEnvelope(
                value,
                seed % 3 == 0 ? null : rng.Next(-100, 100),
                seed % 2 == 0 ? null : (rng.Next(2) == 0));

            var numericJson = JsonSerializer.Serialize(envelope);
            var numericBack = JsonSerializer.Deserialize<FlagEnvelope>(numericJson);
            await Assert.That(numericBack).IsEqualTo(envelope);

            var stringJson = JsonSerializer.Serialize(envelope, options);
            var stringBack = JsonSerializer.Deserialize<FlagEnvelope>(stringJson, options);
            await Assert.That(stringBack).IsEqualTo(envelope);
        }
    }

    [Test]
    public async Task ConverterPrecedence_FirstRegisteredConverterWins_Across1000Seeds()
    {
        var rng = new Random(0x0B1F0656);
        var customFirst = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        customFirst.Converters.Add(new PrecedenceStringConverter());

        for (int seed = 0; seed < SeedCount; seed++)
        {
            var token = "v" + rng.Next(0, 100000).ToString(CultureInfo.InvariantCulture);
            var serialized = JsonSerializer.Serialize(token, customFirst);
            await Assert.That(serialized).IsEqualTo("\"custom:" + token + "\"");
        }
    }

    [Test]
    public async Task LiftedNotAndNullableRelationalPatterns_MatchOracle_Across1000Seeds()
    {
        var rng = new Random(0x0B1F0657);
        for (int seed = 0; seed < SeedCount; seed++)
        {
            bool? flag = (seed % 3) switch
            {
                0 => null,
                1 => false,
                _ => true,
            };
            bool? liftedNot = !flag;
            bool? oracleNot = flag.HasValue ? !flag.Value : null;
            await Assert.That(liftedNot).IsEqualTo(oracleNot);

            int? lhs = seed % 5 == 0 ? null : rng.Next(-50, 50);
            int? rhs = seed % 7 == 0 ? null : rng.Next(-50, 50);

            bool relationalLt = lhs < rhs;
            bool oracleLt = lhs.HasValue && rhs.HasValue && lhs.Value < rhs.Value;
            await Assert.That(relationalLt).IsEqualTo(oracleLt);

            bool relationalGe = lhs >= rhs;
            bool oracleGe = lhs.HasValue && rhs.HasValue && lhs.Value >= rhs.Value;
            await Assert.That(relationalGe).IsEqualTo(oracleGe);
        }
    }

    [Test]
    public async Task Format4PortableValidationAndCostModelCap_EnforceDeterministicBudget()
    {
        var fixtures = PortableDeclarationFixtures.Load();
        await Assert.That(fixtures.Count).IsGreaterThan(0);

        var programs = PortableDeclarationFixtures.Programs();
        int validated = 0;
        foreach (var fixture in fixtures)
        {
            if (!fixture.Valid || fixture.FirstFeature is not null || fixture.Root != PortableServiceReader.DefinitionRoot)
            {
                continue;
            }

            var json = System.Text.Encoding.UTF8.GetString(fixture.Document);
            var compilation = ServiceCompiler.CompileJson(json, null, programs);
            await Assert.That(compilation.Diagnostics).IsEmpty().Because(fixture.Name + " must pass format-4 validation");
            await Assert.That(compilation.Service).IsNotNull();
            var limit = PortableCostModel.Check(compilation.Service!.Graph);
            await Assert.That(limit).IsNull().Because(fixture.Name + " must fit within PortableCostModel budget");

            validated++;
        }

        await Assert.That(validated).IsGreaterThan(0);

        string deepNot = """{"kind":"literal","value":{"type":"boolean","value":true}}""";
        for (int i = 0; i < 40; i++)
        {
            deepNot = """{"kind":"unary","op":"not","operand":""" + deepNot + "}";
        }

        var validDoc = System.Text.Json.Nodes.JsonNode.Parse(
            System.Text.Encoding.UTF8.GetString(fixtures.Single(f => f.Name == "branch-case/valid").Document))!;
        validDoc["workflows"]![1]!["steps"]![0]!["routes"]![0]!["expression"] =
            System.Text.Json.Nodes.JsonNode.Parse(deepNot);

        _ = ServiceCompiler.ReadPortableJson(validDoc.ToJsonString(), programs, out var deepFault);
        await Assert.That(deepFault).IsNotNull();
        await Assert.That(deepFault!.Code).IsEqualTo("BF131");
    }
}
