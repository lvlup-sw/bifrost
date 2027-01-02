// =============================================================================
// <copyright file="ActionPredicateContractConformanceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

using NJsonSchema;

using Bifrost.Contracts.Generated;
using Bifrost.Ontology.MCP.Internal;

namespace Bifrost.Ontology.MCP.Tests;

/// <summary>
/// Pins the canonical action-predicate contracts consumed by MCP to the platform JSON Schema files.
/// </summary>
public sealed class ActionPredicateContractConformanceTests
{
    private static readonly JsonSerializerOptions WireOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    [Test]
    public async Task RequirementSerialization_ConformsToContractsSchema()
    {
        ActionPredicateV1 predicate = new ActionAllPredicateV1
        {
            Predicates =
            [
                new ActionPropertyComparisonPredicateV1
                {
                    Property = new ActionPropertyReferenceV1
                    {
                        Name = "quantity",
                        ScalarKind = ActionPredicateScalarKindV1.Integer,
                        IsNullable = false,
                    },
                    Operator = ActionComparisonOperatorV1.GreaterThanOrEqual,
                    Value = new ActionIntegerLiteralV1 { Value = "123456789012345678901234567890" },
                },
                new ActionNotPredicateV1
                {
                    Predicate = new ActionLinkExistsPredicateV1 { LinkName = "archivedBy" },
                },
                new ActionCustomPredicateV1
                {
                    EvaluatorKey = "risk.acceptable",
                    Arguments = ImmutableArray.Create<ActionLiteralV1>(
                        new ActionDecimalLiteralV1 { Value = "0.125" },
                        new ActionSymbolLiteralV1 { Value = "intraday" }),
                    ReadSet = ImmutableArray.Create<ActionResourceV1>(
                        new ActionPropertyResourceV1 { Name = "RiskScore" },
                        new ActionExternalResourceV1 { Name = "market-clock" }),
                },
            ],
        };
        var requirement = new ActionRequirementV1
        {
            Predicate = predicate,
            Expression = "typed expression",
            Strength = ActionRequirementStrengthV1.Hard,
            Description = null,
        };

        var json = JsonSerializer.Serialize(requirement, WireOptions);
        var errors = await Validate("ActionRequirementV1.json", json);

        await Assert.That(errors.Count).IsEqualTo(0)
            .Because(string.Join(Environment.NewLine, errors.Select(error => error.ToString())));
        using var document = JsonDocument.Parse(json);
        await Assert.That(document.RootElement.TryGetProperty("description", out _)).IsFalse();
        await Assert.That(json).Contains("\"kind\":\"all\"");
        await Assert.That(json).Contains("\"strength\":\"hard\"");

        var roundTrip = JsonSerializer.Deserialize<ActionRequirementV1>(json, WireOptions);
        await Assert.That(roundTrip).IsNotNull();
        var reserialized = JsonSerializer.Serialize(roundTrip, WireOptions);
        await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(json), JsonNode.Parse(reserialized))).IsTrue();
    }

    [Test]
    public async Task GuaranteeSerialization_ConformsToContractsSchema()
    {
        var guarantee = new ActionGuaranteeV1
        {
            Predicate = new ActionRelationHoldsPredicateV1
            {
                RelationName = "owner",
                LinkPath = ["Portfolio"],
            },
            Expression = "principal -[owner]-> Portfolio",
            Description = "Ownership remains established.",
        };

        var json = JsonSerializer.Serialize(guarantee, WireOptions);
        var errors = await Validate("ActionGuaranteeV1.json", json);

        await Assert.That(errors.Count).IsEqualTo(0)
            .Because(string.Join(Environment.NewLine, errors.Select(error => error.ToString())));
        await Assert.That(json).Contains("\"kind\":\"relation-holds\"");
    }

    [Test]
    public async Task PredicateSerialization_RejectsUnknownKind()
    {
        const string json = """
            { "kind": "future-predicate" }
            """;
        var act = () => JsonSerializer.Deserialize<ActionPredicateV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task PredicateSerialization_RejectsNumericEnumToken()
    {
        const string json = """
            {
              "kind": "property-comparison",
              "property": { "name": "quantity", "scalarKind": "integer", "isNullable": false },
              "operator": 99,
              "value": { "kind": "integer", "value": "1" }
            }
            """;
        var act = () => JsonSerializer.Deserialize<ActionPredicateV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    [Arguments("\"99\"")]
    [Arguments("\"Equal\"")]
    [Arguments("\"EQUAL\"")]
    public async Task PredicateSerialization_RejectsNonCanonicalEnumToken(string json)
    {
        var act = () => JsonSerializer.Deserialize<ActionComparisonOperatorV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task PredicateSerialization_RejectsUndefinedEnumValue()
    {
        var act = () => JsonSerializer.Serialize((ActionComparisonOperatorV1)99, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task PredicateSerialization_RejectsIncompleteKnownArm()
    {
        const string json = """
            { "kind": "link-exists" }
            """;
        var act = () => JsonSerializer.Deserialize<ActionPredicateV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    [Arguments("{ \"kind\": \"link-exists\", \"linkName\": null }")]
    [Arguments("{ \"kind\": \"not\", \"predicate\": null }")]
    [Arguments("{ \"kind\": \"relation-holds\", \"relationName\": null, \"linkPath\": [] }")]
    [Arguments("{ \"kind\": \"relation-holds\", \"relationName\": \"owner\", \"linkPath\": [null] }")]
    [Arguments("{ \"kind\": \"all\", \"predicates\": [null] }")]
    [Arguments("{ \"kind\": \"any\", \"predicates\": [null] }")]
    [Arguments("{ \"kind\": \"custom\", \"evaluatorKey\": null, \"arguments\": [], \"readSet\": [] }")]
    [Arguments("{ \"kind\": \"custom\", \"evaluatorKey\": \"policy\", \"arguments\": [null], \"readSet\": [] }")]
    [Arguments("{ \"kind\": \"custom\", \"evaluatorKey\": \"policy\", \"arguments\": [], \"readSet\": [null] }")]
    public async Task PredicateSerialization_RejectsExplicitNullRequiredReferences(string json)
    {
        var act = () => JsonSerializer.Deserialize<ActionPredicateV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task LiteralResourceAndWrappers_RejectExplicitNullRequiredReferences()
    {
        var literal = () => JsonSerializer.Deserialize<ActionLiteralV1>(
            "{ \"kind\": \"string\", \"value\": null }",
            WireOptions);
        var resource = () => JsonSerializer.Deserialize<ActionResourceV1>(
            "{ \"kind\": \"link\", \"name\": null }",
            WireOptions);
        var requirement = () => JsonSerializer.Deserialize<ActionRequirementV1>(
            "{ \"predicate\": null, \"expression\": \"true\", \"strength\": \"hard\" }",
            WireOptions);
        var guarantee = () => JsonSerializer.Deserialize<ActionGuaranteeV1>(
            "{ \"predicate\": { \"kind\": \"true\" }, \"expression\": null }",
            WireOptions);

        await Assert.That(literal).Throws<JsonException>();
        await Assert.That(resource).Throws<JsonException>();
        await Assert.That(requirement).Throws<JsonException>();
        await Assert.That(guarantee).Throws<JsonException>();
    }

    [Test]
    [Arguments("{ \"name\": \"status\", \"scalarKind\": \"enum\", \"isNullable\": false }")]
    [Arguments("{ \"name\": \"status\", \"scalarKind\": \"enum\", \"isNullable\": false, \"enumTypeName\": null }")]
    [Arguments("{ \"name\": \"status\", \"scalarKind\": \"enum\", \"isNullable\": false, \"enumTypeName\": \"   \" }")]
    [Arguments("{ \"name\": \"status\", \"scalarKind\": \"string\", \"isNullable\": false, \"enumTypeName\": \"OrderStatus\" }")]
    public async Task PropertyReferenceSerialization_RejectsInvalidEnumTypeIdentity(string json)
    {
        var act = () => JsonSerializer.Deserialize<ActionPropertyReferenceV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task PredicateWireTypes_RejectNullReferencesDuringSerialization()
    {
        var predicate = () => JsonSerializer.Serialize<ActionPredicateV1>(
            new ActionLinkExistsPredicateV1 { LinkName = null! },
            WireOptions);
        var aggregate = () => JsonSerializer.Serialize<ActionPredicateV1>(
            new ActionAllPredicateV1 { Predicates = [null!] },
            WireOptions);
        var literal = () => JsonSerializer.Serialize<ActionLiteralV1>(
            new ActionStringLiteralV1 { Value = null! },
            WireOptions);
        var resource = () => JsonSerializer.Serialize<ActionResourceV1>(
            new ActionLinkResourceV1 { Name = null! },
            WireOptions);
        var requirement = () => JsonSerializer.Serialize(
            new ActionRequirementV1
            {
                Predicate = null!,
                Expression = "true",
                Strength = ActionRequirementStrengthV1.Hard,
                Description = null,
            },
            WireOptions);
        var enumProperty = () => JsonSerializer.Serialize(
            new ActionPropertyReferenceV1
            {
                Name = "status",
                ScalarKind = ActionPredicateScalarKindV1.Enum,
                IsNullable = false,
            },
            WireOptions);

        await Assert.That(predicate).Throws<JsonException>();
        await Assert.That(aggregate).Throws<JsonException>();
        await Assert.That(literal).Throws<JsonException>();
        await Assert.That(resource).Throws<JsonException>();
        await Assert.That(requirement).Throws<JsonException>();
        await Assert.That(enumProperty).Throws<JsonException>();
    }

    [Test]
    public async Task LiteralSerialization_RejectsUnknownKind()
    {
        const string json = """
            { "kind": "future-literal", "value": "opaque" }
            """;
        var act = () => JsonSerializer.Deserialize<ActionLiteralV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task ResourceSerialization_RejectsUnknownKind()
    {
        const string json = """
            { "kind": "future-resource", "name": "opaque" }
            """;
        var act = () => JsonSerializer.Deserialize<ActionResourceV1>(json, WireOptions);

        await Assert.That(act).Throws<JsonException>();
    }

    [Test]
    public async Task PredicateSchemaExport_PreservesClosedDiscriminatorVocabulary()
    {
        var schema = JsonSchemaHelper.JsonSchemaFor<ActionRequirementV1>().GetRawText();

        await Assert.That(schema).Contains("property-comparison");
        await Assert.That(schema).Contains("relation-holds");
        await Assert.That(schema).Contains("custom");
        await Assert.That(schema).Contains("not-equal");
    }

    [Test]
    public async Task ProductionMcpAssembly_TakesNoNJsonSchemaDependency()
    {
        foreach (var referenced in typeof(ActionSemanticSummary).Assembly.GetReferencedAssemblies())
        {
            var name = referenced.Name ?? string.Empty;
            await Assert.That(name.Contains("NJsonSchema", StringComparison.OrdinalIgnoreCase)).IsFalse();
        }
    }

    private static async Task<ICollection<NJsonSchema.Validation.ValidationError>> Validate(
        string schemaFile,
        string json)
    {
        var schema = await JsonSchema.FromFileAsync(Path.Combine(SchemaFiles.Dir, schemaFile));
        return schema.Validate(json);
    }
}
