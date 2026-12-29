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
            totals[key] = ProcessKey(directory, key, report);
        }

        File.WriteAllText(Path.Combine(directory, "native-summary.json"), JsonSerializer.Serialize(totals,
            new JsonSerializerOptions { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }));
    }

    private static object ProcessKey(string directory, string key, TextWriter report)
    {
        if (key.Length == 0 || key.Contains('/') || key.Contains('\\'))
        {
            throw new InvalidDataException($"Invalid native profile name {key}.");
        }

        using var methodsFile = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(directory, $"native-map-{key}.json")));
        var methods = methodsFile.RootElement.GetProperty("methods").EnumerateArray()
            .Select(m => new Method(
                m.GetProperty("start").GetUInt64(),
                m.GetProperty("size").GetUInt64(),
                m.GetProperty("name").GetString() ?? throw new InvalidDataException("Missing method name.")))
            .OrderBy(m => m.Start).ToArray();
        var addresses = methods.Select(m => m.Start).ToArray();
        var frames = ParseFrames(Path.Combine(directory, $"native-{key}.txt"), addresses, methods);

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

        report.WriteLine(FormattableString.Invariant($"{key} {total}"));
        foreach (var (name, count) in exclusive.OrderByDescending(p => p.Value).Take(25))
        {
            report.WriteLine(FormattableString.Invariant($"{count,5} {100.0 * count / total,6:F2}% {name}"));
        }

        return new { total, exclusive, inclusive };
    }

    private static List<Frame> ParseFrames(string samplePath, ulong[] addresses, Method[] methods)
    {
        var frames = new List<Frame>();
        var stack = new Stack<Frame>();
        bool active = false;
        foreach (var line in File.ReadLines(samplePath))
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

            AppendCallFrame(call, addresses, methods, frames, stack);
        }

        return frames;
    }

    private static void AppendCallFrame(Match call, ulong[] addresses, Method[] methods, List<Frame> frames, Stack<Frame> stack)
    {
        var name = ResolveMethodName(call.Groups[3].Value, addresses, methods);
        name = Decorations().Replace(name, string.Empty);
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

    private static string ResolveMethodName(string rawName, ulong[] addresses, Method[] methods)
    {
        if (!rawName.Contains("???", StringComparison.Ordinal) || Address().Match(rawName) is not { Success: true } pc)
        {
            return rawName;
        }

        var address = ulong.Parse(pc.Groups[1].Value, NumberStyles.HexNumber, CultureInfo.InvariantCulture);
        var index = FindMethodIndex(addresses, methods, address);
        if (index < 0 || address - methods[index].Start >= methods[index].Size)
        {
            return rawName;
        }

        return methods[index].Name.Split('(')[0].Split("generic ")[0].Split("instance ")[0];
    }

    private static int FindMethodIndex(ulong[] addresses, Method[] methods, ulong address)
    {
        var index = Array.BinarySearch(addresses, address);
        if (index < 0)
        {
            return ~index - 1;
        }

        while (index + 1 < methods.Length && methods[index + 1].Start == address)
        {
            index++;
        }

        return index;
    }
}
