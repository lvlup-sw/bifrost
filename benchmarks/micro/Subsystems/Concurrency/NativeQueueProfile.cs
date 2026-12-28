// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static partial class NativeQueueProfile
{
    private sealed record Method(ulong Start, ulong Size, string Name);
    private sealed record Frame(int Depth, long Count, string Name, bool Selected)
    {
        internal long Self { get; set; } = Count;
    }

    [GeneratedRegex(@"^([\s+!|:]*)([0-9]+) (.+)", RegexOptions.CultureInvariant)]
    private static partial Regex Call();

    [GeneratedRegex(@"\[0x([0-9a-f]+)", RegexOptions.CultureInvariant)]
    private static partial Regex Address();

    [GeneratedRegex(@" \+[0-9]+$|  \(in .*", RegexOptions.CultureInvariant)]
    private static partial Regex Decorations();

    internal static void Write(string directory, string[] keys, TextWriter report)
    {
        if (keys.Length == 0)
        {
            keys = Directory.EnumerateFiles(directory, "native-map-*.json").Order(StringComparer.Ordinal)
                .Select(file => Path.GetFileNameWithoutExtension(file)["native-map-".Length..]).ToArray();
        }

        var totals = new Dictionary<string, object>(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            if (key.Length == 0 || key.Contains('/') || key.Contains('\\'))
            {
                throw new InvalidDataException($"Invalid native profile name {key}.");
            }

            using var methodsFile = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(directory, $"native-map-{key}.json")));
            var methods = methodsFile.RootElement.GetProperty("methods").EnumerateArray()
                .Select(m => new Method(m.GetProperty("start").GetUInt64(), m.GetProperty("size").GetUInt64(), m.GetProperty("name").GetString()!))
                .OrderBy(m => m.Start).ToArray();
            var addresses = methods.Select(m => m.Start).ToArray();
            var frames = new List<Frame>();
            var stack = new Stack<Frame>();
            bool active = false;
            foreach (var line in File.ReadLines(Path.Combine(directory, $"native-{key}.txt")))
            {
                if (line.StartsWith("Call graph:", StringComparison.Ordinal))
                {
                    active = true;
                    continue;
                }

                if (active && line.StartsWith("Total number", StringComparison.Ordinal))
                {
                    break;
                }

                if (!active || Call().Match(line) is not { Success: true } call)
                {
                    continue;
                }

                var name = call.Groups[3].Value;
                if (name.Contains("???", StringComparison.Ordinal) && Address().Match(name) is { Success: true } pc)
                {
                    var address = ulong.Parse(pc.Groups[1].Value, NumberStyles.HexNumber, CultureInfo.InvariantCulture);
                    var i = Array.BinarySearch(addresses, address);
                    if (i < 0)
                    {
                        i = ~i - 1;
                    }
                    else
                    {
                        while (i + 1 < methods.Length && methods[i + 1].Start == address)
                        {
                            i++;
                        }
                    }

                    if (i >= 0 && address - methods[i].Start < methods[i].Size)
                    {
                        name = methods[i].Name.Split('(')[0].Split("generic ")[0].Split("instance ")[0];
                    }
                }

                name = Decorations().Replace(name, "");
                var depth = call.Groups[1].Length;
                while (stack.TryPeek(out var previous) && previous.Depth >= depth)
                {
                    stack.Pop();
                }

                stack.TryPeek(out var parent);
                var count = long.Parse(call.Groups[2].Value, CultureInfo.InvariantCulture);
                var selected = name.Contains("g__QueueBatch", StringComparison.Ordinal) ||
                    name.Contains("g__ThroughputTarget", StringComparison.Ordinal) || parent?.Selected == true;
                var frame = new Frame(depth, count, name, selected);
                if (parent is not null)
                {
                    parent.Self -= count;
                }

                frames.Add(frame);
                stack.Push(frame);
            }

            var exclusive = new Dictionary<string, long>(StringComparer.Ordinal);
            var inclusive = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var frame in frames.Where(frame => frame.Selected))
            {
                exclusive[frame.Name] = exclusive.GetValueOrDefault(frame.Name) + frame.Self;
                inclusive[frame.Name] = inclusive.GetValueOrDefault(frame.Name) + frame.Count;
            }

            var total = exclusive.Values.Sum();
            if (total == 0 && exclusive.Count > 0)
            {
                throw new InvalidDataException($"Profile {key} has no samples in the selected frames.");
            }

            totals[key] = new { total, exclusive, inclusive };
            report.WriteLine(FormattableString.Invariant($"{key} {total}"));
            foreach (var (name, count) in exclusive.OrderByDescending(p => p.Value).Take(25))
            {
                report.WriteLine(FormattableString.Invariant($"{count,5} {100.0 * count / total,6:F2}% {name}"));
            }
        }

        File.WriteAllText(Path.Combine(directory, "native-summary.json"), JsonSerializer.Serialize(totals,
            new JsonSerializerOptions { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }));
    }
}
