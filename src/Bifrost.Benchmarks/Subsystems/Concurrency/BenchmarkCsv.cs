// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using Microsoft.VisualBasic.FileIO;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class BenchmarkCsv
{
    internal static IEnumerable<Dictionary<string, string>> Rows(string path, bool allowComments = false)
    {
        using var csv = new TextFieldParser(path) { TextFieldType = FieldType.Delimited, TrimWhiteSpace = false };
        if (allowComments)
        {
            csv.CommentTokens = ["#"];
        }

        csv.SetDelimiters(",");
        var names = csv.ReadFields() ?? throw new InvalidDataException($"Missing CSV header in {path}");
        while (!csv.EndOfData)
        {
            var values = csv.ReadFields();
            if (values?.Length != names.Length)
            {
                throw new InvalidDataException($"Unexpected column count in {path}");
            }

            yield return names.Zip(values).ToDictionary(StringComparer.Ordinal);
        }
    }
}
