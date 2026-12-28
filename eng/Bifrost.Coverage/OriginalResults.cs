// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using System.Numerics;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Bifrost.Coverage;

internal static partial class OriginalResults
{
    // The accepted class counts and package names belong to the original coverage receipt format.
    private static readonly string[] Assemblies =
    [
        "Bifrost",
        "Bifrost.Concurrency",
        "Bifrost.Core",
        "Bifrost.HealthChecks",
        "Bifrost.OpenTelemetry",
        "Bifrost.Resilience",
        "Bifrost.Scheduling",
        "Bifrost.Scheduling.Core",
        "Bifrost.Scheduling.Testing",
    ];

    private static readonly Dictionary<string, Dictionary<string, int>> Invariants = new(StringComparer.Ordinal)
    {
        ["Bifrost.Tests"] = new(StringComparer.Ordinal)
        {
            ["HistoryToolsTests"] = 8,
            ["LifecycleInvariantTests"] = 9,
            ["LifecycleIdentityTests"] = 1,
            ["LifecycleOutcomeInvariantTests"] = 3,
            ["PriorityScalingInvariantTests"] = 3,
            ["PriorityVirtualTimePropertyTests"] = 113,
            ["AutoscalingClockInvariantTests"] = 3,
            ["AutoscalingLifecycleInvariantTests"] = 1,
            ["WorkerRetirementTests"] = 18,
            ["HostedTeardownRegressionTests"] = 3,
        },
        ["Bifrost.Tests.Concurrency"] = new(StringComparer.Ordinal)
        {
            ["GeneratedQueueInvariantTests"] = 7,
            ["QueueReplayTests"] = 6,
            ["ObservedEmptyInvariantTests"] = 4,
            ["ComparerClearRefillRegressionTests"] = 1,
        },
        ["Bifrost.Tests.Scheduling"] = new(StringComparer.Ordinal)
        {
            ["CronCoalesceTests"] = 5,
            ["JobMutationGatesTests"] = 3,
            ["CheckpointOrderingTests"] = 5,
            ["IntervalInvariantTests"] = 13,
            ["IntervalDateBoundaryTests"] = 5,
            ["IntervalMutationAdequacyTests"] = 2,
            ["SchedulerReplayTests"] = 2,
            ["SystematicRegistryTests"] = 6,
            ["SystematicRegistryRaceTests"] = 10,
            ["SystematicRegistryRestartTests"] = 14,
            ["SystematicRegistryIdleBarrierTests"] = 1,
            ["SystematicRegistryCheckpointRaceTests"] = 7,
            ["SystematicRegistryRestartReplayTests"] = 6,
        },
    };

    [GeneratedRegex(@"\A(?:0(?:\.[0-9]+)?|1(?:\.0+)?)\z", RegexOptions.CultureInvariant)]
    private static partial Regex Rate();

    internal static void CheckDirectory(string directory)
    {
        var projects = Directory.EnumerateDirectories(directory).Where(p => File.Exists(Path.Combine(p, "tests.trx"))).Order(StringComparer.Ordinal).ToArray();
        var absent = Invariants.Keys.Except(projects.Select(Path.GetFileName), StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        if (absent.Length > 0)
        {
            throw new InvalidDataException("missing test results for " + string.Join(", ", absent));
        }

        foreach (var project in projects)
        {
            var run = Program.CheckProject(Path.Combine(project, "tests.trx"), original: true);
            _ = ReadPackages(Path.Combine(project, "coverage.cobertura.xml"));
            if (!Invariants.TryGetValue(Path.GetFileName(project), out var expected))
            {
                continue;
            }

            var passed = Children(run, "Results").SelectMany(node => Children(node, "UnitTestResult"))
                .Where(node => (string?)node.Attribute("outcome") == "Passed")
                .ToLookup(node => (string?)node.Attribute("testId"), StringComparer.Ordinal);
            var classes = new Dictionary<string, int>(StringComparer.Ordinal);
            foreach (var test in Children(run, "TestDefinitions").SelectMany(node => Children(node, "UnitTest")))
            {
                var method = Children(test, "TestMethod").FirstOrDefault();
                if (method is null)
                {
                    continue;
                }

                var name = ((string?)method.Attribute("className") ?? "").Split('.')[^1];
                classes[name] = classes.GetValueOrDefault(name) + passed[(string?)test.Attribute("id")].Count();
            }

            var missing = expected.Where(p => classes.GetValueOrDefault(p.Key) < p.Value).Select(p => p.Key).Order(StringComparer.Ordinal).ToArray();
            if (missing.Length > 0)
            {
                throw new InvalidDataException($"{Path.GetFileName(project)} is missing required invariant cases: {string.Join(", ", missing)}");
            }
        }

        var rows = ReadPackages(Path.Combine(directory, "Cobertura.xml"));
        var absentAssemblies = Assemblies.Except(rows.Select(row => (string)row.Attribute("name")!), StringComparer.Ordinal).ToArray();
        if (absentAssemblies.Length > 0)
        {
            throw new InvalidDataException("coverage is missing shipping assemblies: " + string.Join(", ", absentAssemblies));
        }

        var failures = new List<string>();
        foreach (var row in rows)
        {
            var name = (string)row.Attribute("name")!;
            var line = Percent(row, "line", failures);
            var branch = Percent(row, "branch", failures);
            Console.WriteLine($"{name}: line {line}%, branch {branch}%");
        }

        if (failures.Count > 0)
        {
            throw new InvalidDataException(string.Join("\n", failures));
        }
    }

    // Original receipts use Python Decimal's 28 significant digits for rate * 100.
    private static string Percent(XElement row, string metric, List<string> failures)
    {
        var name = (string)row.Attribute("name")!;
        var raw = (string?)row.Attribute(metric + "-rate") ?? "";
        if (!Rate().IsMatch(raw))
        {
            throw new InvalidDataException($"{name}: invalid {metric}-rate '{raw}'");
        }

        var digits = raw.Replace(".", "", StringComparison.Ordinal).TrimStart('0');
        var value = digits.Length == 0 ? BigInteger.Zero : BigInteger.Parse(digits, CultureInfo.InvariantCulture);
        var point = raw.IndexOf('.');
        var scale = (point < 0 ? 0 : raw.Length - point - 1) - 2;
        if (digits.Length > 28)
        {
            var discarded = digits.Length - 28;
            value = Round(value, BigInteger.Pow(10, discarded));
            scale -= discarded;
        }

        var divisor = BigInteger.Pow(10, Math.Max(0, scale));
        value *= BigInteger.Pow(10, Math.Max(0, -scale));
        var hundredths = Round(value * 100, divisor);
        var whole = BigInteger.DivRem(hundredths, 100, out var fraction);
        var percent = whole.ToString(CultureInfo.InvariantCulture) + "." + fraction.ToString("D2", CultureInfo.InvariantCulture);
        if (value < 80 * divisor)
        {
            failures.Add($"{name} {metric} {percent}% is below 80%");
        }

        return percent;
    }

    private static BigInteger Round(BigInteger value, BigInteger divisor)
    {
        var quotient = BigInteger.DivRem(value, divisor, out var remainder);
        var comparison = (remainder * 2).CompareTo(divisor);
        return comparison > 0 || (comparison == 0 && !quotient.IsEven) ? quotient + 1 : quotient;
    }

    private static XElement[] ReadPackages(string path)
    {
        var root = XElement.Load(path);
        Program.Require(root.Name.LocalName == "coverage", $"{path}: expected a coverage document");
        _ = Program.CheckCoverage(path, allowEmpty: false, root, original: true);
        return root.Elements("packages").Elements("package").ToArray();
    }

    private static IEnumerable<XElement> Children(XElement node, string name) =>
        node.Elements().Where(child => child.Name.LocalName == name);
}
