// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Numerics;
using System.Xml;
using System.Xml.Linq;

namespace Bifrost.Coverage;

internal static class Program
{
    internal const string TrxOnlyToken = "TRX_ONLY";
    internal static readonly TimeSpan DefaultMaxTestDuration = TimeSpan.FromSeconds(10);
    internal static readonly TimeSpan AllowlistedMaxTestDuration = TimeSpan.FromSeconds(25);
    internal static readonly TimeSpan HardMaxSoakTestDuration = TimeSpan.FromSeconds(120);

    private static readonly string[] ForbiddenNonShippingExact =
    [
        "Bifrost.Analyzers",
        "Bifrost.Benchmarks",
        "Bifrost.Coverage",
        "Bifrost.DbsfOracle",
        "Bifrost.PackageConsumers",
        "Bifrost.QueueMutationProof",
        "Bifrost.Recovery",
        "Bifrost.Recovery.Rehearsal",
        "Bifrost.Release",
        "Bifrost.Release.Verification",
        "Bifrost.Scenarios",
        "Bifrost.AgentFramework",
        "Bifrost.EntityFrameworkCore",
        "Bifrost.IncidentMcp",
        "Bifrost.ManagedWork",
        "Bifrost.PrAssurance",
        "Bifrost.RelaxedDispatch",
        "Bifrost.RuntimeParity",
        "Bifrost.SleepAndSignals",
        "Bifrost.Wolverine",
    ];

    private static readonly string[] ForbiddenThirdPartyPrefixes =
    [
        "JasperFx",
        "Wolverine",
        "Marten",
        "Weasel",
        "Npgsql",
    ];

    private static int Main(string[] args)
    {
        try
        {
            return ResolveCommand(args);
        }
        catch (Exception error) when (error is IOException or InvalidDataException or FormatException or OverflowException or XmlException or UnauthorizedAccessException)
        {
            Console.Error.WriteLine((args.FirstOrDefault() is "trx" or "coverage" ? "error: " : "") + error.Message);
            return 1;
        }
    }

    internal static int ResolveCommand(string[] args)
    {
        switch (args)
        {
            case ["trx", var receipt]:
                _ = CheckProject(receipt, original: true);
                return 0;
            case ["coverage", var directory]:
                OriginalResults.CheckDirectory(directory);
                return 0;
            case ["project", var trx, var cobertura]:
                RunProjectCommand(trx, cobertura, allowlistPath: null);
                return 0;
            case ["project", var trx, var cobertura, "--slow-allowlist", var allowlistPath]:
                RunProjectCommand(trx, cobertura, allowlistPath);
                return 0;
            case ["batch", "--slow-allowlist", var allowlistPath, .. var entries] when entries.Length > 0:
                RunBatchCommand(entries, allowlistPath);
                return 0;
            case ["batch", .. var entries] when entries.Length > 0:
                RunBatchCommand(entries, allowlistPath: null);
                return 0;
            case ["merged", var path, "--threshold", var percent]:
                RunMergedCommand(path, percent);
                return 0;
            default:
                Console.Error.WriteLine("Usage: trx FILE | coverage ORIGINAL_RESULTS_DIRECTORY | project TRX (COBERTURA|TRX_ONLY) [--slow-allowlist FILE] | batch [--slow-allowlist FILE] TRX|(COBERTURA|TRX_ONLY)... | merged COBERTURA --threshold INTEGER");
                return 2;
        }
    }

    internal static XElement CheckProject(
        string path,
        bool original = false,
        IReadOnlyDictionary<string, TimeSpan>? slowAllowlist = null,
        ISet<string>? matchedAllowlist = null,
        List<string>? deferredViolations = null)
    {
        var root = XElement.Load(path);
        if (original)
        {
            Require(root.Name.LocalName == "TestRun", $"{path}: expected a TestRun document");
        }

        var counters = root.Elements().Where(static x => x.Name.LocalName == "ResultSummary")
            .Elements().Where(static x => x.Name.LocalName == "Counters").ToArray();
        Require(counters.Length == 1, original ? $"{path}: expected one result summary" : $"{path}: TRX requires one result summary.");
        var summary = counters[0];
        var receiptPath = original ? path : null;
        var executed = Counter(summary, "executed", receiptPath);
        var passed = Counter(summary, "passed", receiptPath);
        var total = Counter(summary, "total", receiptPath);
        var failed = Counter(summary, "failed", receiptPath);
        Require(passed > 0 && passed == executed && passed <= total && failed == 0, original
            ? $"{path}: {passed} of {executed} executed tests passed and {failed} failed"
            : $"{path}: The selected tests did not all execute and pass.");
        Console.WriteLine($"{path}: {passed} tests passed" + (original ? "" : "."));

        if (!original)
        {
            EnforceTestDurations(path, root, slowAllowlist, matchedAllowlist, deferredViolations);
        }

        return root;
    }

    internal static (string[] Names, BigInteger Valid, BigInteger Covered) CheckCoverage(
        string path,
        bool allowEmpty,
        XElement? document = null,
        bool original = false)
    {
        var root = document ?? XElement.Load(path);
        var names = root.Elements("packages").Elements("package")
            .Select(static p => (string?)p.Attribute("name") ?? string.Empty).ToArray();
        if (allowEmpty && root.Element("packages") != null && names.Length == 0 &&
            ((string?)root.Attribute("lines-valid") ?? "0") == "0" && ((string?)root.Attribute("lines-covered") ?? "0") == "0")
        {
            return (names, 0, 0);
        }

        Require(names.Length > 0 && names.All(static n => n.Length > 0) && names.Distinct(StringComparer.Ordinal).Count() == names.Length,
            original ? $"{path}: coverage needs uniquely named assemblies" : $"{path}: Coverage requires uniquely named assemblies.");
        if (!original)
        {
            ValidateShippingModuleBoundary(path, names);
        }

        var valid = Counter(root, "lines-valid", original ? path : null);
        var covered = Counter(root, "lines-covered", original ? path : null);
        Require(valid > 0 && covered <= valid, original ? $"{path}: coverage has no measurable lines or invalid totals" : $"{path}: Invalid coverage totals.");
        return (names, valid, covered);
    }

    internal static bool IsShippingProductAssembly(string name)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return false;
        }

        if (HasForbiddenPrefix(name) || IsForbiddenExact(name))
        {
            return false;
        }

        if (name.EndsWith(".Tests", StringComparison.Ordinal) || name.EndsWith("Probe", StringComparison.Ordinal))
        {
            return false;
        }

        return name == "Bifrost" || name.StartsWith("Bifrost.", StringComparison.Ordinal);
    }

    internal static Dictionary<string, TimeSpan> LoadSlowAllowlist(string? allowlistPath)
    {
        var entries = new Dictionary<string, TimeSpan>(StringComparer.Ordinal);
        if (string.IsNullOrWhiteSpace(allowlistPath))
        {
            return entries;
        }

        foreach (var rawLine in File.ReadLines(allowlistPath))
        {
            var line = rawLine.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }

            var (testName, ceiling) = ParseAllowlistRow(line);
            Require(entries.TryAdd(testName, ceiling), $"Duplicate slow-test allowlist entry '{testName}'.");
        }

        return entries;
    }

    private static (string TestName, TimeSpan Ceiling) ParseAllowlistRow(string line)
    {
        var columns = line.Split('\t');
        Require(columns.Length >= 2 && !string.IsNullOrWhiteSpace(columns[1]), $"Invalid slow-test allowlist row: '{line}'.");
        var testName = columns[1].Trim();
        if (columns.Length < 4 || string.IsNullOrWhiteSpace(columns[3]))
        {
            return (testName, AllowlistedMaxTestDuration);
        }

        var parsed = double.TryParse(columns[3].Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds);
        Require(
            parsed && seconds > DefaultMaxTestDuration.TotalSeconds && seconds <= HardMaxSoakTestDuration.TotalSeconds,
            $"Invalid slow-test ceiling '{columns[3].Trim()}' for '{testName}': expected ({DefaultMaxTestDuration.TotalSeconds:F0}, {HardMaxSoakTestDuration.TotalSeconds:F0}].");
        return (testName, TimeSpan.FromSeconds(seconds));
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }

    private static void RunProjectCommand(string trx, string coberturaOrToken, string? allowlistPath)
    {
        var allowlist = LoadSlowAllowlist(allowlistPath);
        _ = CheckProject(trx, original: false, allowlist, matchedAllowlist: null);
        if (coberturaOrToken != TrxOnlyToken)
        {
            _ = CheckCoverage(coberturaOrToken, allowEmpty: false);
        }
    }

    private static void RunBatchCommand(string[] entries, string? allowlistPath)
    {
        var allowlist = LoadSlowAllowlist(allowlistPath);
        var matched = new HashSet<string>(StringComparer.Ordinal);
        var durationViolations = new List<string>();
        foreach (var entry in entries)
        {
            var parts = entry.Split('|');
            Require(parts.Length == 2, $"Invalid batch entry '{entry}': expected TRX|COBERTURA or TRX|{TrxOnlyToken}.");
            _ = CheckProject(parts[0], original: false, allowlist, matched, durationViolations);
            if (parts[1] != TrxOnlyToken)
            {
                _ = CheckCoverage(parts[1], allowEmpty: false);
            }
        }

        Require(durationViolations.Count == 0, string.Join(Environment.NewLine, durationViolations));
        if (allowlist.Count == 0)
        {
            return;
        }

        var stale = allowlist.Keys.Where(name => !matched.Contains(name)).Order(StringComparer.Ordinal).ToArray();
        Require(stale.Length == 0, $"Stale slow-test allowlist entries (no matching test executed or exceeded ceiling): {string.Join(", ", stale)}.");
    }

    private static void RunMergedCommand(string path, string percent)
    {
        var (names, valid, covered) = CheckCoverage(path, allowEmpty: false);
        var threshold = int.Parse(percent, CultureInfo.InvariantCulture);
        Require(names.Any(IsShippingProductAssembly), "Coverage has no shipping assembly.");
        Console.WriteLine($"Aggregate line coverage {covered}/{valid}, threshold {threshold}%");
        Require(covered * 100 >= valid * threshold, "Aggregate coverage is below the threshold.");
    }

    private static void ValidateShippingModuleBoundary(string path, string[] names)
    {
        var disallowed = names.Where(static name => !IsShippingProductAssembly(name)).Order(StringComparer.Ordinal).ToArray();
        Require(disallowed.Length == 0, $"{path}: Cobertura contains non-shipping assemblies: {string.Join(", ", disallowed)}.");
    }

    private static void EnforceTestDurations(
        string path,
        XElement root,
        IReadOnlyDictionary<string, TimeSpan>? slowAllowlist,
        ISet<string>? matchedAllowlist,
        List<string>? deferredViolations)
    {
        var durations = ReadTestDurations(path, root);
        PrintTopSlowest(durations);
        var violations = FindDurationViolations(path, durations, slowAllowlist, matchedAllowlist);
        if (deferredViolations is not null)
        {
            deferredViolations.AddRange(violations);
            return;
        }

        Require(violations.Count == 0, string.Join(Environment.NewLine, violations));
    }

    private static List<(string TestName, TimeSpan Duration)> ReadTestDurations(string path, XElement root)
    {
        var results = new List<(string TestName, TimeSpan Duration)>();
        foreach (var node in root.Descendants().Where(static x => x.Name.LocalName == "UnitTestResult"))
        {
            var testName = (string?)node.Attribute("testName");
            var durationText = (string?)node.Attribute("duration");
            if (string.IsNullOrWhiteSpace(testName) || string.IsNullOrWhiteSpace(durationText))
            {
                continue;
            }

            var parsed = TimeSpan.TryParse(durationText, CultureInfo.InvariantCulture, out var duration);
            Require(parsed, $"{path}: invalid duration '{durationText}' for test '{testName}'.");
            results.Add((testName, duration));
        }

        return results;
    }

    private static void PrintTopSlowest(List<(string TestName, TimeSpan Duration)> durations)
    {
        foreach (var item in durations.OrderByDescending(static x => x.Duration).Take(5))
        {
            Console.WriteLine($"  slowest: {item.TestName} ({item.Duration.TotalSeconds:F2}s)");
        }
    }

    private static List<string> FindDurationViolations(
        string path,
        List<(string TestName, TimeSpan Duration)> durations,
        IReadOnlyDictionary<string, TimeSpan>? slowAllowlist,
        ISet<string>? matchedAllowlist)
    {
        var violations = new List<string>();
        foreach (var (testName, duration) in durations)
        {
            var ceiling = DefaultMaxTestDuration;
            if (slowAllowlist is not null && slowAllowlist.TryGetValue(testName, out var allowlistedCeiling))
            {
                matchedAllowlist?.Add(testName);
                ceiling = allowlistedCeiling;
            }

            if (duration > ceiling)
            {
                violations.Add($"{path}: test '{testName}' took {duration.TotalSeconds:F2}s (ceiling {ceiling.TotalSeconds:F1}s).");
            }
        }

        return violations;
    }

    private static bool HasForbiddenPrefix(string name)
    {
        foreach (var prefix in ForbiddenThirdPartyPrefixes)
        {
            if (name.StartsWith(prefix, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsForbiddenExact(string name)
    {
        foreach (var forbidden in ForbiddenNonShippingExact)
        {
            if (string.Equals(name, forbidden, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static BigInteger Counter(XElement element, string name, string? receipt = null)
    {
        var text = (string?)element.Attribute(name);
        Require(!string.IsNullOrEmpty(text) && text.All(char.IsAsciiDigit), receipt is null
            ? $"Invalid report counter {name}." : $"{receipt}: invalid counter {(text is null ? "None" : $"'{text}'")}");
        return BigInteger.Parse(text ?? string.Empty, NumberStyles.None, CultureInfo.InvariantCulture);
    }
}
