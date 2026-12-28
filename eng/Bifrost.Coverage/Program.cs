// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Numerics;
using System.Xml;
using System.Xml.Linq;

namespace Bifrost.Coverage;

internal static class Program
{
    private static int Main(string[] args)
    {
        try
        {
            return ResolveCheckProject(args);
        }
        catch (Exception error) when (error is IOException or InvalidDataException or FormatException or OverflowException or XmlException or UnauthorizedAccessException)
        {
            Console.Error.WriteLine((args.FirstOrDefault() is "trx" or "coverage" ? "error: " : "") + error.Message);
            return 1;
        }

        static int ResolveCheckProject(string[] args)
        {
            switch (args)
            {
                case ["trx", var receipt]:
                    _ = CheckProject(receipt, original: true);
                    break;
                case ["coverage", var directory]:
                    OriginalResults.CheckDirectory(directory);
                    break;
                case ["project", _, _]:
                case ["project", _, _, "--allow-empty"]:
                    CheckProject(args[1]);
                    _ = CheckCoverage(args[2], args.Length == 4);
                    break;
                case ["batch", .. var entries] when entries.Length > 0:
                    foreach (var entry in entries)
                    {
                        var parts = entry.Split('|');
                        Require(parts.Length is 2 or 3 && (parts.Length == 2 || parts[2] == "--allow-empty"), "Invalid batch entry.");
                        CheckProject(parts[0]);
                        _ = CheckCoverage(parts[1], parts.Length == 3);
                    }

                    break;
                case ["merged", var path, "--threshold", var percent]:
                    var (names, valid, covered) = CheckCoverage(path, allowEmpty: false);
                    var threshold = int.Parse(percent, CultureInfo.InvariantCulture);
                    Require(names.Any(name => name.StartsWith("Bifrost", StringComparison.Ordinal) && !name.EndsWith("Tests", StringComparison.Ordinal)), "Coverage has no shipping assembly.");
                    Console.WriteLine($"Aggregate line coverage {covered}/{valid}, threshold {threshold}%");
                    Require(covered * 100 >= valid * threshold, "Aggregate coverage is below the threshold.");
                    break;
                default:
                    Console.Error.WriteLine("Usage: trx FILE | coverage ORIGINAL_RESULTS_DIRECTORY | project TRX COBERTURA [--allow-empty] | batch TRX|COBERTURA[|--allow-empty]... | merged COBERTURA --threshold INTEGER");
                    return 2;
            }

            return 0;
        }
    }

    internal static XElement CheckProject(string path, bool original = false)
    {
        var root = XElement.Load(path);
        if (original)
        {
            Require(root.Name.LocalName == "TestRun", $"{path}: expected a TestRun document");
        }

        var counters = root.Elements().Where(x => x.Name.LocalName == "ResultSummary").Elements().Where(x => x.Name.LocalName == "Counters").ToArray();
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
        return root;
    }

    internal static (string[] Names, BigInteger Valid, BigInteger Covered) CheckCoverage(string path, bool allowEmpty, XElement? document = null, bool original = false)
    {
        var root = document ?? XElement.Load(path);
        var names = root.Elements("packages").Elements("package").Select(p => (string?)p.Attribute("name") ?? "").ToArray();
        if (allowEmpty && root.Element("packages") != null && names.Length == 0 &&
            ((string?)root.Attribute("lines-valid") ?? "0") == "0" && ((string?)root.Attribute("lines-covered") ?? "0") == "0")
        {
            return (names, 0, 0);
        }

        Require(names.Length > 0 && names.All(n => n.Length > 0) && names.Distinct(StringComparer.Ordinal).Count() == names.Length,
            original ? $"{path}: coverage needs uniquely named assemblies" : $"{path}: Coverage requires uniquely named assemblies.");
        var valid = Counter(root, "lines-valid", original ? path : null);
        var covered = Counter(root, "lines-covered", original ? path : null);
        Require(valid > 0 && covered <= valid, original ? $"{path}: coverage has no measurable lines or invalid totals" : $"{path}: Invalid coverage totals.");
        return (names, valid, covered);
    }

    private static BigInteger Counter(XElement element, string name, string? receipt = null)
    {
        var text = (string?)element.Attribute(name);
        Require(!string.IsNullOrEmpty(text) && text.All(char.IsAsciiDigit), receipt is null
            ? $"Invalid report counter {name}." : $"{receipt}: invalid counter {(text is null ? "None" : $"'{text}'")}");
        return BigInteger.Parse(text!, NumberStyles.None, CultureInfo.InvariantCulture);
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }
}
