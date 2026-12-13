using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Bifrost.Architecture.Tests;

/// <summary>Keep the research compiler and its authoring types outside the release build.</summary>
public sealed class ImperativeIsolationTests
{
    private const string Generator = "src/Bifrost.Generators/";
    private const string Pipeline = Generator + "Services/ServiceDeclarationPipeline.cs";
    private const string Research = Generator + "Services/Imperative/";
    private const string Probe = "tests/bifrost-imperative-probe/";
    private const string ExperimentalGenerator = Probe + "Packaging/ExperimentalGenerator.csproj";

    private static readonly Regex ProbeReference = new(
        @"\b(Bifrost\.(Experimental|ImperativeProbe|Probe)|DurableBody(Attribute)?|PersistedResult(Attribute)?|" +
        @"WorkflowContext|WorkflowTask|DeclarationBuilder|SignalResult|BuildExperimentalOutput|IMPERATIVE_(PROBE|BODY)|" +
        @"PackImperativeProbe|Experimental(Generator|Authoring)|InvoiceProbe|OrderProbe|bifrost-imperative-probe)\b",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    [Test]
    public async Task OnlyTheProbeCompilesTheExperimentalLowering()
    {
        var shipping = XDocument.Load(RepoTree.RequireFile(Generator + "Bifrost.Generators.csproj"));
        var exclusion = shipping.Descendants("Compile").Single(item => item.Attribute("Remove")?.Value == "Services/Imperative/**/*.cs");
        await Assert.That(exclusion.AncestorsAndSelf().Attributes("Condition")).IsEmpty();
        await Assert.That(RepoTree.Files(Research, "*.cs")).IsNotEmpty();

        var probe = XDocument.Load(RepoTree.RequireFile(ExperimentalGenerator));
        await Assert.That(probe.Descendants("DefineConstants").Single().Value.Split(';')).Contains("IMPERATIVE_PROBE");
        await Assert.That(probe.Descendants("Compile").Attributes("Include").Select(a => a.Value))
            .Contains("$(SourceRootPath)/Bifrost.Generators/**/*.cs");

        var pipeline = SourceText.StripCSharpCommentsAndStrings(File.ReadAllText(RepoTree.RequireFile(Pipeline)));
        var selector = new Regex(
            @"#if\s+IMPERATIVE_PROBE\s+\.Select\([^\n]+=>\s*BuildExperimentalOutput\(\s*" +
            @"#else\s+\.Select\([^\n]+=>\s*BuildOutput\(\s*#endif\b", RegexOptions.CultureInvariant);
        await Assert.That(selector.Matches(pipeline).Count).IsEqualTo(1);
        await Assert.That(ProbeReference.IsMatch(selector.Replace(pipeline, ""))).IsFalse();
    }

    [Test]
    public async Task CompilerComparisonRunsSeparatelyFromShippingGeneratorTests()
    {
        var product = XDocument.Load(RepoTree.RequireFile("tests/Bifrost.Generators.Tests/Bifrost.Generators.Tests.csproj"));
        await Assert.That(product.Descendants().Attributes("Include").Any(a => a.Value.Contains("bifrost-imperative-probe", StringComparison.Ordinal))).IsFalse();
        const string suite = "tests/Bifrost.Imperative.Tests/Bifrost.Imperative.Tests.csproj";
        var research = XDocument.Load(RepoTree.RequireFile(suite));
        await Assert.That(research.Descendants("IsTestProject").Single().Value).IsEqualTo("true");
        await Assert.That(research.Descendants("IsPackable").Single().Value).IsEqualTo("false");
        await Assert.That(research.Descendants("ProjectReference").Attributes("Include").Select(a => a.Value))
            .Contains("../bifrost-imperative-probe/Packaging/ExperimentalGenerator.csproj");
        var solution = XDocument.Load(RepoTree.RequireFile("bifrost.slnx"));
        await Assert.That(solution.Descendants("Project").Attributes("Path").Select(a => a.Value)).Contains(suite);
    }

    [Test]
    public async Task ProductionRegistrationsAndPublicContractsHaveNoProbeDependency()
    {
        var sources = RepoTree.Files(["src", "contracts"], "*.cs", "PublicAPI.*.txt")
            .Where(file => RepoTree.Relative(file) != Pipeline && !RepoTree.Relative(file).StartsWith(Research, StringComparison.Ordinal))
            .ToHashSet(StringComparer.Ordinal);
        foreach (var product in new[] { "Bifrost", "Bifrost.Durable" })
        {
            foreach (var target in new[] { "net10.0", "net11.0" })
            {
                foreach (var baseline in new[] { "Shipped", "Unshipped" })
                {
                    await Assert.That(sources).Contains(RepoTree.RequireFile($"src/{product}/PublicAPI/{target}/PublicAPI.{baseline}.txt"));
                }
            }
        }

        var hits = RepoTree.Grep(RepoTree.WhereContent(sources, ProbeReference), ProbeReference);
        await Assert.That(hits).IsEmpty().Because(RepoTree.Format(hits));
    }

    [Test]
    public async Task ReleaseInputsBundleOnlyTheProductionWorkflowGenerator()
    {
        var core = XDocument.Load(RepoTree.RequireFile("src/Bifrost/Bifrost.csproj"));
        await Assert.That(core.Descendants("BundleAnalyzer").Attributes("Include").Select(a => a.Value.Replace('\\', '/')))
            .IsEquivalentTo(["../Bifrost.Generators/Bifrost.Generators.csproj"]);
        string[] sharedInputs = ["Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props", "eng/release/roster.json", "bifrost.slnx"];
        var inputs = RepoTree.Files(["src", "contracts", "eng/packaging"], "*.csproj", "*.props", "*.targets", "*.nuspec")
            .Concat(sharedInputs.Select(RepoTree.RequireFile)).ToList();
        var hits = RepoTree.Grep(inputs, ProbeReference, SourceText.StripXmlComments);
        await Assert.That(hits).IsEmpty().Because(RepoTree.Format(hits));
        var lowering = RepoTree.Grep(inputs, new Regex(@"Services[/\\]Imperative[/\\]", RegexOptions.CultureInvariant), SourceText.StripXmlComments);
        await Assert.That(lowering.Select(hit => hit.Path)).IsEquivalentTo([Generator + "Bifrost.Generators.csproj"]);
    }

    [Test]
    [Arguments(ExperimentalGenerator, "Bifrost.Probe.Generator")]
    [Arguments(Probe + "Authoring/ExperimentalAuthoring.csproj", "Bifrost.Probe.Authoring")]
    public async Task LocalPackagesRequireExplicitOptIn(string path, string id)
    {
        var project = XDocument.Load(RepoTree.RequireFile(path));
        await Assert.That(project.Descendants("PackageId").Single().Value).IsEqualTo(id);
        var packable = project.Descendants("IsPackable").Single();
        await Assert.That(packable.Value).IsEqualTo("false");
        await Assert.That(packable.Attribute("Condition")?.Value).IsEqualTo("'$(PackImperativeProbe)' != 'true'");
    }
}
