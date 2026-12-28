// =============================================================================
// <copyright file="IntegerBoundsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Text.Json.Nodes;

using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Pipeline;

/// <summary>
/// Every integer of every emitted schema states both bounds, inside plus or
/// minus 2^53 - 1, so JSON Schema, Zod and C# accept the same values. The C#
/// emitter chooses <see cref="long"/> for a bound outside the <see cref="int"/>
/// range, so each generated member is wide enough for its schema. A TypeSpec
/// <c>safeint</c> without <c>@minValue</c> and <c>@maxValue</c> emits an
/// integer without bounds and fails here.
/// </summary>
[Property("Category", "Pipeline")]
public sealed class IntegerBoundsTests
{
    private const decimal SafeLimit = 9007199254740991m;

    private static readonly IReadOnlyDictionary<string, Type> Generated = typeof(WorkflowStartRequestV1).Assembly
        .GetTypes()
        .Where(type => type.Namespace == "Bifrost.Contracts.Generated")
        .GroupBy(type => type.Name, StringComparer.Ordinal)
        .ToDictionary(group => group.Key, group => group.First(), StringComparer.Ordinal);

    /// <summary>Each integer of each emitted schema has its bounds, and its generated member holds them.</summary>
    [Test]
    public async Task EveryEmittedInteger_HasBothBoundsAndAWideEnoughMember()
    {
        var directory = Path.Combine(RepoLayout.ContractsProjectDir, "schemas", "json-schema");
        var faults = new List<string>();
        var integers = 0;
        foreach (var file in Directory.EnumerateFiles(directory, "*.json"))
        {
            var schema = JsonNode.Parse(await File.ReadAllTextAsync(file))!;
            integers += Faults(schema, Path.GetFileNameWithoutExtension(file), faults);
        }

        await Assert.That(integers).IsGreaterThan(100).Because("the check reads the integers of every family.");
        await Assert.That(faults).IsEmpty();
    }

    /// <summary>A safeint without bounds and an <see cref="int"/> member for a 2^53 bound both fail the check.</summary>
    [Test]
    public async Task BrokenControl_AnUnboundedIntegerAndANarrowMemberFail()
    {
        var unbounded = JsonNode.Parse("""
            { "$defs": { "Probe": { "type": "object", "properties": { "generation": { "type": "integer", "minimum": 0 } } } } }
            """)!;
        var faults = new List<string>();
        Faults(unbounded, "Probe", faults);
        await Assert.That(faults).IsEquivalentTo(["Probe.generation: the integer has no maximum within plus or minus 2^53 - 1"]);

        var narrow = JsonNode.Parse("""
            { "$defs": { "HandlerJobContractV1": { "type": "object", "properties": { "jobVersion": { "type": "integer", "minimum": 1, "maximum": 9007199254740991 } } } } }
            """)!;
        faults.Clear();
        Faults(narrow, "Probe", faults);
        await Assert.That(faults).IsEquivalentTo(["HandlerJobContractV1.jobVersion: the bounds need a long, and the generated member is Int32"]);
    }

    /// <summary>Adds the fault of each integer member of the models of one schema document, and gives the number of integers read.</summary>
    private static int Faults(JsonNode document, string name, List<string> faults)
    {
        var models = (document["$defs"]?.AsObject() ?? []).Select(p => (p.Key, p.Value!)).ToList();
        if (document["properties"] is not null)
        {
            models.Add((name, document));
        }

        var integers = 0;
        foreach (var (model, schema) in models)
        {
            foreach (var (member, property) in schema["properties"]?.AsObject() ?? [])
            {
                CheckIntegerBounds(faults, ref integers, model, member, property);
            }
        }

        return integers;

        static void CheckIntegerBounds(List<string> faults, ref int integers, string model, string member, JsonNode? property)
        {
            var integer = (string?)property!["type"] == "integer" ? property
                : (string?)property["type"] == "array" && (string?)property["items"]?["type"] == "integer" ? property["items"]
                : null;
            if (integer is null)
            {
                return;
            }

            integers++;
            var at = $"{model}.{member}";
            foreach (var bound in new[] { "minimum", "maximum" })
            {
                if (integer[bound] is not JsonValue value || Math.Abs(value.GetValue<decimal>()) > SafeLimit)
                {
                    faults.Add($"{at}: the integer has no {bound} within plus or minus 2^53 - 1");
                }
            }

            var wide = integer["minimum"] is JsonValue min && min.GetValue<decimal>() < int.MinValue
                || integer["maximum"] is JsonValue max && max.GetValue<decimal>() > int.MaxValue;
            var clr = Generated.GetValueOrDefault(model)?.GetProperty(member, BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase)?.PropertyType;
            var element = clr is null ? null : Nullable.GetUnderlyingType(clr) ?? (clr.IsGenericType ? clr.GetGenericArguments()[0] : clr);
            if (!(wide && element is not null && element != typeof(long)))
            {
                return;
            }

            faults.Add($"{at}: the bounds need a long, and the generated member is {element.Name}");
        }
    }
}
