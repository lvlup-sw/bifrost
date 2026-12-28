
using System.Globalization;
using System.Xml.Linq;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Tests;

public sealed class ZzScratchGeneratorProbe
{
    [Test]
    [Arguments("src/Bifrost.Generators", "Bifrost.Generators")]
    [Arguments("src/Bifrost.Ontology.Generators", "Bifrost.Ontology.Generators")]
    public async Task Probe(string relative, string assembly)
    {
        var directory = Path.Combine(RepoRoot.Path, relative);
        var project = XDocument.Load(Path.Combine(directory, assembly + ".csproj"));
        var linked = project.Descendants("Compile").Select(item => item.Attribute("Include")?.Value).OfType<string>()
            .Where(include => !include.Contains('*'))
            .Select(include => Path.GetFullPath(Path.Combine(directory, include.Replace('\\', Path.DirectorySeparatorChar))));
        var sources = Directory.EnumerateFiles(directory, "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Contains("/obj/") && !path.Contains("/bin/"))
            .Concat(linked).Distinct()
            .Select(path => (Path.GetRelativePath(RepoRoot.Path, path), File.ReadAllText(path))).ToList();
        var scope = "{ \"rules\": { \"" + BfiCatalog.Bfi025 + "\": { \"projects\": [\"" + assembly + "\"], \"owners\": [\"Bifrost.Analyzers.Shared.RoslynSymbols\", \"Bifrost.Analyzers.Shared.RoslynUnwrap\"] } } }";
        var result = await AnalyzerHarness.RunAsync(
            "global using System; global using System.Collections.Generic; global using System.IO; global using System.Linq; global using System.Threading; global using System.Threading.Tasks;",
            scope, sourcePath: relative + "/obj/G.g.cs", others: sources, assemblyName: assembly, productReferences: true);
        var lines = result.Diagnostics.Select(d => d.Id + " " + d.Location.GetLineSpan().Path + "(" + (d.Location.GetLineSpan().StartLinePosition.Line + 1) + "): " + d.GetMessage(CultureInfo.InvariantCulture)).Order(StringComparer.Ordinal).ToList();
        lines.Insert(0, "compiler errors: " + result.CompilerErrors.Length + " distinct: " + string.Join(",", result.CompilerErrors.Select(e => e.Id).Distinct()) + " files: " + sources.Count);
        File.WriteAllLines("/tmp/claude-0/s/249023665523/scratchpad/bfi025-probe-" + assembly + ".txt", lines);
        await Assert.That(result.Ids).DoesNotContain("AD0001");
    }
}
