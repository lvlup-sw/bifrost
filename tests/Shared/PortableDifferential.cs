// =============================================================================
// <copyright file="PortableDifferential.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Runs the functions of a catalog twice, through the C# bindings that the generator emitted and through the format 4
/// document that it wrote, and reports each position where the two give different JSON (task 2.10, DR-6).
/// </summary>
internal static class PortableDifferential
{
    /// <summary>The result of a comparison.</summary>
    /// <param name="Compared">The number of positions and samples that gave equal results.</param>
    /// <param name="Skipped">The positions that have an input that no pinned schema describes, such as a failure.</param>
    /// <param name="Differences">The positions where the results differ. An empty list means that all results are equal.</param>
    internal sealed record Outcome(int Compared, IReadOnlyList<string> Skipped, IReadOnlyList<string> Differences);

    /// <summary>Lists the function positions of a graph in a fixed order, which is the same for a legacy graph and for its document.</summary>
    /// <param name="graph">The service graph.</param>
    /// <returns>Each position, or null where the owner has none.</returns>
    internal static IEnumerable<BindingReference?> Positions(ServiceDefinition graph)
    {
        foreach (var pool in graph.Pools)
        {
            yield return pool.Tenant;
            yield return pool.FairnessKey;
        }

        foreach (var schedule in graph.Schedules)
        {
            yield return schedule.Input;
        }

        foreach (var node in graph.Workflows.SelectMany(workflow => workflow.Nodes))
        {
            yield return node.Function;
            foreach (var edge in node.Edges)
            {
                yield return edge.Function;
            }

            yield return node.Dispatch?.Request;
            yield return node.Dispatch?.Operation;
            yield return node.Dispatch?.Deadline;
            yield return node.Subworkflow?.Input;
            yield return node.Subworkflow?.Completion;
            yield return node.Emit?.Projection;
            yield return node.Compensation?.Function;
            yield return node.Compensation?.Dispatch?.Request;
            yield return node.Compensation?.Dispatch?.Operation;
            yield return node.Compensation?.Dispatch?.Deadline;
            yield return node.Compensation?.Dispatch?.OnSuccess;
        }
    }

    /// <summary>Makes a JSON value that a shape accepts. The three variants differ, so a guard sees both of its answers.</summary>
    /// <param name="shape">A shape of the closed schema profile.</param>
    /// <param name="variant">0, 1 or 2.</param>
    /// <returns>The value.</returns>
    internal static JsonNode? SampleOf(JsonElement shape, int variant)
    {
        if (shape.TryGetProperty("nullable", out var flag) && flag.GetBoolean() && variant == 0)
        {
            return null;
        }

        switch (shape.GetProperty("type").GetString())
        {
            case "boolean":
                return variant == 1;
            case "integer":
                var minimum = shape.TryGetProperty("minimum", out var low) ? low.GetInt64() : -1000;
                var maximum = shape.TryGetProperty("maximum", out var high) ? high.GetInt64() : 1000;
                return Math.Clamp(variant switch { 0 => 0L, 1 => 3L, _ => 120L }, minimum, maximum);
            case "number":
                return variant switch { 0 => 0, 1 => 1.5, _ => -2.25 };
            case "string" when shape.TryGetProperty("format", out var format) && format.GetString() == "instant":
                return variant switch { 0 => "2026-03-01T10:00:00.000Z", 1 => "2027-12-31T23:59:59.999Z", _ => "2000-02-29T00:00:00.000Z" };
            case "string" when shape.TryGetProperty("format", out var span) && span.GetString() == "duration":
                return variant switch { 0 => "PT3600S", 1 => "PT90S", _ => "PT7200.5S" };
            case "string":
                return variant switch { 0 => string.Empty, 1 => "ab", _ => "Z9" };
            case "array":
                var items = new JsonArray();
                for (var count = 0; count < variant; count++)
                {
                    items.Add(SampleOf(shape.GetProperty("items"), variant - count));
                }

                return items;
            default:
                var result = new JsonObject();
                foreach (var member in shape.GetProperty("properties").EnumerateObject())
                {
                    result[member.Name] = SampleOf(member.Value, variant);
                }

                return result;
        }
    }

    /// <summary>
    /// Gives the text that two results must share. A platform instant or duration has one wire form on each host: the
    /// C# binding writes the round-trip and constant forms of .NET, and the evaluator writes the portable forms. Both
    /// are compared as the number of milliseconds that they name. Every other result is compared as canonical JSON.
    /// </summary>
    /// <param name="result">The shape of the result when it is an instant or a duration, otherwise null.</param>
    /// <param name="value">The result.</param>
    /// <param name="portable">True when the evaluator wrote the result.</param>
    /// <returns>The text to compare.</returns>
    internal static string Decoded(PortableShape? result, JsonElement value, bool portable)
    {
        var text = value.ValueKind == JsonValueKind.String ? value.GetString()! : string.Empty;
        long milliseconds;
        if (ReferenceEquals(result, PortableShape.InstantText))
        {
            milliseconds = portable
                ? PortableText.TryReadInstant(Encoding.UTF8.GetBytes(text), out var instant) ? instant : -1
                : DateTimeOffset.Parse(text, System.Globalization.CultureInfo.InvariantCulture).UtcTicks / TimeSpan.TicksPerMillisecond;
            return "instant " + milliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        if (ReferenceEquals(result, PortableShape.DurationText))
        {
            milliseconds = portable
                ? PortableText.TryReadDuration(Encoding.UTF8.GetBytes(text), out var span) ? span : -1
                : (long)TimeSpan.ParseExact(text, "c", System.Globalization.CultureInfo.InvariantCulture).TotalMilliseconds;
            return "duration " + milliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        return Canonical(value);
    }

    /// <summary>Gives the RFC 8785 text of a JSON value.</summary>
    /// <param name="value">The value.</param>
    /// <returns>The canonical text.</returns>
    internal static string Canonical(JsonElement value) =>
        CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(value.GetRawText()), out var canonical, out _)
            ? Encoding.UTF8.GetString(canonical)
            : throw new InvalidOperationException("Not JSON.");

    /// <summary>Compares every position that the pinned schemas describe, over three samples of each input.</summary>
    /// <param name="label">The name of the catalog, for the report.</param>
    /// <param name="legacy">The graph that the generator emitted with the C# bindings.</param>
    /// <param name="adapter">The generated C# bindings.</param>
    /// <param name="portable">The compiled format 4 document.</param>
    /// <returns>The outcome.</returns>
    internal static Outcome Compare(string label, ServiceDefinition legacy, IContinuationBindings adapter, CompiledService portable)
    {
        var functions = new PortableFunctions(portable);
        var shapes = ParseShapes(portable.Graph);
        var compared = 0;
        var skipped = new List<string>();
        var differences = new List<string>();
        var legacyPositions = Positions(legacy).ToArray();
        var portablePositions = Positions(portable.Graph).ToArray();
        if (legacyPositions.Length != portablePositions.Length)
        {
            differences.Add($"{label}: the document has {portablePositions.Length} function positions against {legacyPositions.Length} in the catalog");
            return new(compared, skipped, differences);
        }

        for (int index = 0; index < legacyPositions.Length; index++)
        {
            var was = legacyPositions[index];
            var now = portablePositions[index];
            if ((was is null) != (now is null))
            {
                differences.Add(label + ": the document has other function positions than the catalog");
                continue;
            }

            if (was is null || now is null)
            {
                continue;
            }

            if (was.InputSchemas.Any(id => !shapes.ContainsKey(id)))
            {
                skipped.Add(label + ":" + was.Id);
                continue;
            }

            CompareFunctionSamples(label, adapter, functions, shapes, ref compared, differences, was, now);
        }

        return new(compared, skipped, differences);

        static void CompareFunctionSamples(
            string label,
            IContinuationBindings adapter,
            PortableFunctions functions,
            Dictionary<string, JsonElement> shapes,
            ref int compared,
            List<string> differences,
            BindingReference was,
            BindingReference now)
        {
            for (var variant = 0; variant < 3; variant++)
            {
                var arguments = was.InputSchemas.Select(id => JsonSerializer.SerializeToElement(SampleOf(shapes[id], variant))).ToImmutableArray();
                var result = was.OutputSchema == PlatformSchemas.Instant ? PortableShape.InstantText
                    : was.OutputSchema == PlatformSchemas.Duration ? PortableShape.DurationText : null;
                JsonElement expected = default;
                Exception? adapterError = null;
                try
                {
                    expected = adapter.Invoke(was, arguments.AsSpan());
                }
                catch (Exception error)
                {
                    adapterError = error;
                }

                string? actual = null;
                Exception? portableError = null;
                try
                {
                    actual = Decoded(result, functions.Invoke(now!, arguments.AsSpan()), portable: true);
                }
                catch (PortableEvaluationException error)
                {
                    portableError = error;
                }

                if (adapterError is not null && portableError is not null)
                {
                    compared++;
                    continue;
                }

                if (adapterError is not null)
                {
                    differences.Add($"{label}:{was.Id} variant {variant}: the C# binding failed with {adapterError.Message}, while the evaluator returned {actual}");
                    continue;
                }

                if (portableError is not null)
                {
                    differences.Add($"{label}:{was.Id} variant {variant}: the evaluator failed with {portableError.Message}");
                    continue;
                }

                string expectedText = Decoded(result, expected, portable: false);
                if (actual != expectedText)
                {
                    differences.Add($"{label}:{was.Id} variant {variant}: {actual} against {expectedText}");
                    continue;
                }

                compared++;
            }
        }
    }

    /// <summary>
    /// Evaluates every position of a document that the pinned schemas describe, for a catalog that the build gave no C#
    /// adapter. It finds a position that faults on a sample that its own schemas accept.
    /// </summary>
    /// <param name="label">The name of the catalog, for the report.</param>
    /// <param name="portable">The compiled format 4 document.</param>
    /// <returns>The positions that fault. An empty list means that each position evaluates.</returns>
    internal static IReadOnlyList<string> Evaluate(string label, CompiledService portable)
    {
        var functions = new PortableFunctions(portable);
        var shapes = ParseShapes(portable.Graph);
        var faults = new List<string>();
        foreach (var position in Positions(portable.Graph).OfType<BindingReference>().Where(p => p.InputSchemas.All(shapes.ContainsKey)))
        {
            try
            {
                ProcessPosition(functions, shapes, position);
            }
            catch (PortableEvaluationException error)
            {
                faults.Add($"{label}:{position.Id}: {error.Message}");
            }
        }

        return faults;

        static void ProcessPosition(
            PortableFunctions functions,
            Dictionary<string, JsonElement> shapes,
            BindingReference position)
        {
            functions.Invoke(position, [.. position.InputSchemas.Select(id => JsonSerializer.SerializeToElement(SampleOf(shapes[id], 1)))]);
        }
    }

    private static Dictionary<string, JsonElement> ParseShapes(ServiceDefinition graph)
    {
        var shapes = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var schema in graph.Schemas)
        {
            using var document = JsonDocument.Parse(schema.Shape);
            shapes[schema.Id] = document.RootElement.Clone();
        }

        return shapes;
    }
}
