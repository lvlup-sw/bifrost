// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.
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
            switch (args)
            {
                case ["project", _, _]:
                case ["project", _, _, "--allow-empty"]:
                    CheckProject(args[1]);
                    _ = CheckCoverage(args[2], args.Length == 4);
                    break;
                case ["merged", var path, "--threshold", var percent]:
                    var (names, valid, covered) = CheckCoverage(path, allowEmpty: false);
                    var threshold = int.Parse(percent, CultureInfo.InvariantCulture);
                    Require(names.Any(name => name.StartsWith("Strategos", StringComparison.Ordinal) && !name.EndsWith("Tests", StringComparison.Ordinal)), "Coverage has no shipping assembly.");
                    Console.WriteLine($"Aggregate line coverage {covered}/{valid}, threshold {threshold}%");
                    Require(covered * 100 >= valid * threshold, "Aggregate coverage is below the threshold.");
                    break;
                default:
                    Console.Error.WriteLine("Usage: project TRX COBERTURA [--allow-empty] | merged COBERTURA --threshold INTEGER");
                    return 2;
            }

            return 0;
        }
        catch (Exception error) when (error is IOException or InvalidDataException or FormatException or OverflowException or XmlException or UnauthorizedAccessException)
        {
            Console.Error.WriteLine(error.Message);
            return 1;
        }
    }

    private static void CheckProject(string path)
    {
        var root = XElement.Load(path);
        var counters = root.Elements().Where(x => x.Name.LocalName == "ResultSummary").Elements().Where(x => x.Name.LocalName == "Counters").ToArray();
        Require(counters.Length == 1, $"{path}: TRX requires one result summary.");
        var summary = counters[0];
        var passed = Counter(summary, "passed");
        Require(passed > 0 && passed == Counter(summary, "executed") && passed <= Counter(summary, "total") && Counter(summary, "failed") == 0,
            $"{path}: The selected tests did not all execute and pass.");
        Console.WriteLine($"{path}: {passed} tests passed.");
    }

    private static (string[] Names, BigInteger Valid, BigInteger Covered) CheckCoverage(string path, bool allowEmpty)
    {
        var root = XElement.Load(path);
        var names = root.Elements("packages").Elements("package").Select(p => (string?)p.Attribute("name") ?? "").ToArray();
        if (allowEmpty && root.Element("packages") != null && names.Length == 0 &&
            ((string?)root.Attribute("lines-valid") ?? "0") == "0" && ((string?)root.Attribute("lines-covered") ?? "0") == "0")
        {
            return (names, 0, 0);
        }

        Require(names.Length > 0 && names.All(n => n.Length > 0) && names.Distinct(StringComparer.Ordinal).Count() == names.Length,
            $"{path}: Coverage requires uniquely named assemblies.");
        var valid = Counter(root, "lines-valid");
        var covered = Counter(root, "lines-covered");
        Require(valid > 0 && covered <= valid, $"{path}: Invalid coverage totals.");
        return (names, valid, covered);
    }

    private static BigInteger Counter(XElement element, string name)
    {
        var text = (string?)element.Attribute(name);
        Require(!string.IsNullOrEmpty(text) && text.All(char.IsAsciiDigit), $"Invalid report counter {name}.");
        return BigInteger.Parse(text!, NumberStyles.None, CultureInfo.InvariantCulture);
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }
}
