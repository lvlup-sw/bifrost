using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Scenarios;

/// <summary>Keeps every README code block that names a scenario snippet equal to the compiled scenario.</summary>
/// <remarks>
/// A Markdown file opts a fenced block in with <c>&lt;!-- snippet: name --&gt;</c> (or several names separated by commas)
/// on the line before the fence. Scenario files mark snippets with <c>#region name</c> and <c>#endregion</c>, a MarkdownSnippets
/// convention that needs no comment inside a method body, so the docs cannot drift from code that compiles and runs.
/// </remarks>
public sealed partial class ReadmeSnippetTests
{
    private static readonly string Root = FindRoot();

    [Test]
    public async Task InvoiceExampleCoversBothTransactionModesAndReconnect()
    {
        var snippets = File.ReadLines(Path.Combine(Root, "docs", "src", "content", "docs", "examples", "invoice-payment.md"))
            .Select(line => Marker().Match(line))
            .Where(marker => marker.Success)
            .SelectMany(marker => marker.Groups[1].Value.Split(',', StringSplitOptions.TrimEntries))
            .ToHashSet(StringComparer.Ordinal);
        string[] required = ["payments-declare", "payments-start", "payments-resume", "payments-stage"];
        await Assert.That(required.Except(snippets, StringComparer.Ordinal)).IsEmpty();
    }

    [Test]
    public async Task EveryMarkedReadmeBlockMatchesItsScenario()
    {
        var snippets = ReadSnippets();
        var mismatches = new List<string>();
        int checkedBlocks = 0;
        foreach (var file in MarkdownFiles())
        {
            ProcessFile(snippets, mismatches, ref checkedBlocks, file);
        }

        await Assert.That(mismatches).IsEmpty();
        await Assert.That(checkedBlocks).IsGreaterThan(0);

        static void ProcessFile(Dictionary<string, string>? snippets, List<string> mismatches, ref int checkedBlocks, string file)
        {
            var lines = File.ReadAllLines(file);
            for (int index = 0; index < lines.Length; index++)
            {
                var marker = Marker().Match(lines[index]);
                if (!marker.Success)
                {
                    continue;
                }

                string where = $"{Path.GetRelativePath(Root, file)}:{index + 1}";
                var names = marker.Groups[1].Value.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
                if (names.FirstOrDefault(name => !snippets.ContainsKey(name)) is { } unknown)
                {
                    mismatches.Add($"{where}: no scenario defines snippet '{unknown}'.");
                    continue;
                }

                if (index + 1 >= lines.Length || !lines[index + 1].StartsWith("```", StringComparison.Ordinal))
                {
                    mismatches.Add($"{where}: a snippet marker must be followed by a fenced code block.");
                    continue;
                }

                int end = Array.FindIndex(lines, index + 2, line => line.StartsWith("```", StringComparison.Ordinal));
                string actual = string.Join('\n', lines[(index + 2)..end]);
                string expected = string.Join("\n\n", names.Select(name => snippets[name]));
                checkedBlocks++;
                if (!(actual != expected))
                {
                    continue;
                }

                mismatches.Add($"{where}: the block differs from snippet(s) {string.Join(", ", names)}. Expected:\n{expected}");
            }
        }
    }

    /// <summary>Packages whose README may skip a compiled scenario, each mapped to the reason. Every package has one today.</summary>
    private static readonly Dictionary<string, string> PackagesWithoutScenario = new(StringComparer.Ordinal);

    [Test]
    public async Task EveryPackageReadmeQuotesACompiledScenario()
    {
        using var roster = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "eng", "release", "roster.json")));
        var packages = roster.RootElement.GetProperty("product").EnumerateArray()
            .Where(entry => entry.GetProperty("kind").GetString() == "nuget")
            .Select(entry => entry.GetProperty("id").GetString()!)
            .ToHashSet(StringComparer.Ordinal);
        var missing = new List<string>();
        foreach (var project in Directory.EnumerateFiles(Path.Combine(Root, "src"), "*.csproj", SearchOption.AllDirectories))
        {
            var text = File.ReadAllText(project);
            var id = PackageId().Match(text) is { Success: true } match ? match.Groups[1].Value : null;
            if (id is null || !packages.Contains(id) || PackagesWithoutScenario.ContainsKey(id))
            {
                continue;
            }

            var readme = PackedReadme().Match(text) is { Success: true } include
                ? Path.GetFullPath(Path.Combine(Path.GetDirectoryName(project)!, include.Groups[1].Value.Replace('\\', '/')))
                : null;
            if (readme is null || !File.Exists(readme) || !File.ReadLines(readme).Any(line => Marker().IsMatch(line)))
            {
                missing.Add($"{id}: {(readme is null ? "packs no README" : Path.GetRelativePath(Root, readme))}");
            }
        }

        await Assert.That(missing).IsEmpty();
    }

    private static Dictionary<string, string> ReadSnippets()
    {
        var snippets = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(Path.Combine(Root, "tests", "Bifrost.Scenarios"), "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)))
        {
            ProcessFile(snippets, file);
        }

        return snippets;

        static void ProcessFile(Dictionary<string, string> snippets, string file)
        {
            var lines = File.ReadAllLines(file);
            for (int index = 0; index < lines.Length; index++)
            {
                var begin = Begin().Match(lines[index]);
                if (!begin.Success)
                {
                    continue;
                }

                int end = Array.FindIndex(lines, index + 1, line => line.Trim() == "#endregion");
                var body = lines[(index + 1)..end];
                int indent = body.Where(line => line.Trim().Length > 0).Min(line => line.Length - line.TrimStart().Length);
                snippets.Add(begin.Groups[1].Value, string.Join('\n', body.Select(line => line.Length >= indent ? line[indent..] : line.Trim())).Trim('\n'));
            }
        }
    }

    private static IEnumerable<string> MarkdownFiles() =>
        Directory.EnumerateFiles(Root, "*.md", SearchOption.AllDirectories)
            .Where(path => !path.Contains("node_modules", StringComparison.Ordinal) &&
                !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal) &&
                !path.Contains($"{Path.DirectorySeparatorChar}.git{Path.DirectorySeparatorChar}", StringComparison.Ordinal));

    private static string FindRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new InvalidOperationException("The repository root was not found.");
    }

    [GeneratedRegex(@"^<!-- snippet: ([\w\-, ]+) -->$")]
    private static partial Regex Marker();

    [GeneratedRegex(@"<PackageId>([^<]+)</PackageId>")]
    private static partial Regex PackageId();

    [GeneratedRegex(@"<None Include=""([^""]*README\.md)"" Pack=""true""")]
    private static partial Regex PackedReadme();

    [GeneratedRegex(@"^\s*#region ([\w\-]+)\s*$")]
    private static partial Regex Begin();
}
