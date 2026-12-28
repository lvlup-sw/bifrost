// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Text.Json;

namespace Bifrost.DbsfOracle;

internal static class Program
{
    private const string Fixture = "tests/Bifrost.Ontology.Tests/Retrieval/Fixtures/qdrant-dbsf-oracle.json";

    private static int Main(string[] args)
    {
        var fixture = Fixture;
        string? input = null;
        var check = args.LastOrDefault() == "--check";
        var paths = check ? args[..^1] : args;
        if (paths is ["--input", var definition, "--output", var output])
        {
            input = definition;
            fixture = output;
        }
        else if (paths.Length != 0)
        {
            return 2;
        }

        var bytes = Generate(input);
        if (!check)
        {
            File.WriteAllBytes(fixture, bytes);
            return 0;
        }

        if (File.Exists(fixture) && File.ReadAllBytes(fixture).AsSpan().SequenceEqual(bytes))
        {
            Console.WriteLine("DBSF fixture matches the pinned upstream observations.");
            return 0;
        }

        Console.Error.WriteLine("DBSF fixture differs from the pinned upstream observations.");
        return 1;
    }

    // Keep the historical upstream identity on the checked-in wire fixture.
    private static byte[] Generate(string? path)
    {
        using var observation = path is null ? typeof(Program).Assembly.GetManifestResourceStream("qdrant-observations")! : File.OpenRead(path);
        using var captured = JsonDocument.Parse(observation);
        var metadata = captured.RootElement;
        if (metadata.GetProperty("client").GetString() != "qdrant-client==1.12.1"
            || metadata.GetProperty("source_sha256").GetString() != "cadcb3afeed77047a95ccbb514df78e1bb0cebfcaed60309f229f6d413b43f87")
        {
            throw new InvalidDataException("Upstream Qdrant reference has changed.");
        }

        using var bytes = new MemoryStream();
        using (var writer = new Utf8JsonWriter(bytes, new JsonWriterOptions { Indented = true }))
        {
            writer.WriteStartObject();
            writer.WriteString("schema_version", "1");
            writer.WriteString("generator", path is null ? "scripts/regenerate-dbsf-oracle.py" : "Bifrost.DbsfOracle");
            writer.WriteString("algorithm", "Distribution-Based Score Fusion (Qdrant 2024)");
            writer.WriteString("qdrant_client_pin", "1.12.1");
            writer.WriteString("tolerance", "1e-9");
            writer.WriteStartArray("queries");
            foreach (var query in metadata.GetProperty("queries").EnumerateArray())
            {
                AppendQuery(writer, query);
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
        }

        bytes.WriteByte((byte)'\n');
        return bytes.ToArray();
    }

    // qdrant-client 1.12.1, hybrid/fusion.py, distribution_based_score_fusion.
    // This reference translation has no dependency on the product's RankFusion implementation.
    private static double[]? Normalize(double[] scores)
    {
        if (scores.Length < 2)
        {
            return null;
        }

        var mean = scores.Sum() / scores.Length;
        var variance = scores.Sum(v => Math.Pow(v - mean, 2)) / (scores.Length - 1);
        var width = 3 * Math.Sqrt(variance);
        var low = mean - width;
        var high = mean + width;
        return high == low ? null : scores.Select(v => (v - low) / (high - low)).ToArray();
    }

    private static void AppendQuery(Utf8JsonWriter writer, JsonElement query)
    {
        writer.WriteStartObject();
        foreach (var field in new[] { "query_id", "description" })
        {
            writer.WritePropertyName(field);
            writer.WriteRawValue(query.GetProperty(field).GetRawText());
        }

        writer.WriteStartArray("lists");
        var scores = new Dictionary<string, double>(StringComparer.Ordinal);
        var weights = query.GetProperty("weights");
        var index = 0;
        foreach (var observations in query.GetProperty("lists").EnumerateArray())
        {
            ProcessObservations(writer, scores, weights, ref index, observations);
        }

        writer.WriteEndArray();
        writer.WritePropertyName("weights");
        weights.WriteTo(writer);
        var limit = query.GetProperty("top_k").GetInt32();
        writer.WriteNumber("top_k", limit);
        writer.WriteStartArray("expected_fused");
        var rank = 0;
        foreach (var (id, score) in scores.OrderByDescending(pair => pair.Value).ThenBy(pair => pair.Key, StringComparer.Ordinal).Take(limit))
        {
            writer.WriteStartObject();
            writer.WriteString("document_id", id);
            writer.WritePropertyName("fused_score");
            var number = score.ToString("R", CultureInfo.InvariantCulture).Replace('E', 'e');
            writer.WriteRawValue(number.Contains('.') || number.Contains('e') ? number : number + ".0");
            writer.WriteNumber("rank", ++rank);
            writer.WriteEndObject();
        }

        writer.WriteEndArray();
        writer.WriteEndObject();

        static void ProcessObservations(
            Utf8JsonWriter writer,
            Dictionary<string, double> scores,
            JsonElement weights,
            ref int index,
            JsonElement observations)
        {
            var weight = weights.ValueKind == JsonValueKind.Null ? 1.0 : weights[index].GetDouble();
            index++;
            var raw = observations.EnumerateArray().Select(p => p.GetProperty("score").GetDouble()).ToArray();
            var normalized = Normalize(raw);
            var perList = new Dictionary<string, double>(StringComparer.Ordinal);
            var at = 0;
            writer.WriteStartArray();
            foreach (var point in observations.EnumerateArray())
            {
                var id = point.GetProperty("document_id").GetString()!;
                writer.WriteStartObject();
                writer.WriteString("document_id", id);
                writer.WritePropertyName("score");
                writer.WriteRawValue(point.GetProperty("score").GetRawText());
                writer.WriteEndObject();
                var value = normalized?[at++];
                if (point.TryGetProperty("normalized", out var upstream))
                {
                    var reference = upstream.ValueKind == JsonValueKind.Null ? (double?)null : upstream.GetDouble();
                    if (value != reference)
                    {
                        throw new InvalidDataException($"Reference normalization disagrees with the upstream capture for {id}.");
                    }
                }

                if (value.HasValue)
                {
                    perList[id] = perList.GetValueOrDefault(id) + value.Value;
                }
                else
                {
                    perList[id] = 0.5;
                }
            }

            if (weight != 0)
            {
                foreach (var (id, value) in perList)
                {
                    scores[id] = scores.GetValueOrDefault(id) + (value * weight);
                }
            }

            writer.WriteEndArray();
        }
    }
}
