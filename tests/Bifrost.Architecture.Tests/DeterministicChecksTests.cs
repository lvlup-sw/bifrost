// =============================================================================
// <copyright file="DeterministicChecksTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Runs the mechanically expressible checks of
/// <c>docs/architecture/invariants/deterministic-checks.md</c> against the repository
/// tree, one test per check id. Each scan is anchored at the repo root and requires
/// its target directory or file to exist, so a renamed path or a rotted deny-list
/// fails naming what went missing instead of returning zero hits.
/// </summary>
/// <remarks>
/// Ported: 1.1, 1.2, 1.3, 1.4, 2.1, 2.2, 2.3, 3.2, 3.3, 3.4, 3.5, 4.1, 5.1, 5.1b, 6.1, 6.2,
/// 7.1, 7.2, 8.3, 9.1, 9.2, 9.3, 9.4. Not ported, per the doc: 5.2 is an informational id-gap listing
/// with no pass/fail; 5.3 diffs against the last release tag (needs git history and
/// a tag to name); 8.1 and 8.2 need the context around each hit (a preceding null
/// check, a <c>ClrType is not null</c> guard) that a line scan cannot see, so they
/// stay manual under U-8's audit prompt. 3.1 (every *Result/*Response record
/// mentions <c>_meta</c>) is a file-level scan like 3.2 and 3.4, but it reports
/// <c>SemanticQueryResult.cs</c>, whose <c>Meta</c> member is inherited from
/// <c>QueryResult</c>; a scan cannot see inheritance, so 3.1 stays manual.
/// Build output (<c>bin/</c>, <c>obj/</c>) is always skipped; tracked
/// <c>Generated/</c> sources are scanned like the bash scans them.
/// </remarks>
public class DeterministicChecksTests
{
    private const string PublicApiRulePattern = @"\bRS00(16|17|26|27|36|37|41)\b";
    private const string BfCatalogPath = "eng/diagnostics/bf-catalog.json";

    private static readonly string[] SealedByDefaultDirectories =
    [
        "src/Bifrost/Builders",
        "src/Bifrost/Definitions",
        "src/Bifrost.Ontology/Descriptors",
    ];

    private static readonly string[] WorkflowDslDirectories =
    [
        "src/Bifrost/Builders",
        "src/Bifrost/Abstractions",
        "src/Bifrost/Definitions",
    ];

    private static readonly string[] McpDirectories =
    [
        "src/Bifrost.Ontology.MCP",
        "src/Bifrost.Ontology.MCP.Hosting",
        "src/Bifrost.Agents.Mcp",
    ];

    private static readonly string[] StateDirectories = ["src/Bifrost", "samples"];

    private static readonly Regex SagaBase = new(@":\s*Saga\b", RegexOptions.CultureInvariant);
    private static readonly Regex RuntimePackageReference = new(@"<PackageReference\s+Include=""(Wolverine|Marten)", RegexOptions.CultureInvariant);
    private static readonly Regex MartenPackageEntry = new(@"<Package(?:Reference|Version)\s+Include=""Marten", RegexOptions.CultureInvariant);
    private static readonly Regex WolverinePackageReference = new(@"<PackageReference\s+Include=""Wolverine", RegexOptions.CultureInvariant);
    private static readonly Regex WolverineAdapterProjectReference = new(@"<ProjectReference\s+Include=""[^""]*Bifrost\.Durable\.(Wolverine|RabbitMQ)\.csproj", RegexOptions.CultureInvariant);
    private static readonly string[] WolverineAdapterProjects =
    [
        "src/Bifrost.Durable.Wolverine/Bifrost.Durable.Wolverine.csproj",
        "src/Bifrost.Durable.RabbitMQ/Bifrost.Durable.RabbitMQ.csproj",
    ];
    private static readonly Regex SagaStorage = new(@"class\s+\w*Saga(Store|Repository|Persistence)\b", RegexOptions.CultureInvariant);
    private static readonly Regex WorkflowKernelStorage = new(@"\bbifrost_server\.|\bWorkflowKernel\b", RegexOptions.CultureInvariant);
    private static readonly Regex WorkflowKernelSubclass = new(@":\s*(?:[\w.]+\.)?WorkflowKernel\b", RegexOptions.CultureInvariant);
    private static readonly Regex PlatformContractsReference = new(@"Bifrost\.Platform\.Contracts", RegexOptions.CultureInvariant);
    private static readonly Regex WolverineOrMarten = new(@"\b(Wolverine|Marten)", RegexOptions.CultureInvariant);
    private static readonly Regex SourceGeneratorMarker = new(@"IIncrementalGenerator|ISourceGenerator|\[Generator\b", RegexOptions.CultureInvariant);
    private static readonly Regex RoslynComponent = new(@"<IsRoslynComponent>\s*true\s*</IsRoslynComponent>", RegexOptions.CultureInvariant);
    private static readonly Regex GeneratorProjectMetadata = new(@"<OutputItemType>|<ReferenceOutputAssembly>", RegexOptions.CultureInvariant);
    private static readonly Regex ToolDescriptorMention = new(@"OntologyToolDescriptor|McpToolDescriptor", RegexOptions.CultureInvariant);
    private static readonly Regex OutputSchema = new(@"OutputSchema", RegexOptions.CultureInvariant);
    private static readonly Regex DeprecatedProtocolRevision = new(@"2024-11-05|2025-03-26|2025-06-18|2025-11-25", RegexOptions.CultureInvariant);
    private static readonly Regex CallToolResult = new(@"CallToolResult", RegexOptions.CultureInvariant);
    private static readonly Regex ResultType = new(@"ResultType", RegexOptions.CultureInvariant);
    private static readonly Regex GraphTheoryTerm = new(@"\b(graph|node|edge|vertex)\w*", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);
    private static readonly Regex DiagnosticIdLiteral = new(@"""(AGWF|AONT|BFI)[0-9]{3,}""", RegexOptions.CultureInvariant);
    private static readonly Regex BfLiteral = new(@"""(BF[0-9]{3,})""", RegexOptions.CultureInvariant);
    private static readonly Regex AgwfLiteral = new(@"""AGWF[0-9]{3,}""", RegexOptions.CultureInvariant);
    private static readonly Regex PublicClass = new(@"^\s*public\s+(?:\w+\s+)*class\s+\w", RegexOptions.CultureInvariant);
    private static readonly Regex AllowedClassModifier = new(@"\b(sealed|static|abstract|partial)\b", RegexOptions.CultureInvariant);
    private static readonly Regex PublicVirtual = new(@"^\s*public virtual ", RegexOptions.CultureInvariant);
    private static readonly Regex ImplementsWorkflowState = new(@":\s*IWorkflowState\b", RegexOptions.CultureInvariant);
    private static readonly Regex MutableSetter = new(@"\{\s*get;\s*set;\s*\}", RegexOptions.CultureInvariant);
    private static readonly Regex MutableCollection = new(@"\b(List|Dictionary|HashSet)<", RegexOptions.CultureInvariant);
    private static readonly Regex SymbolKeyAssignment = new(@"SymbolKey\s*=", RegexOptions.CultureInvariant);
    private static readonly Regex ConfigureAwaitFalse = new(@"\.ConfigureAwait\(\s*false\s*\)", RegexOptions.CultureInvariant);
    private static readonly Regex NotPackable = new(@"<IsPackable>\s*false\s*</IsPackable>|<PackAsTool>\s*true\s*</PackAsTool>", RegexOptions.CultureInvariant);
    private static readonly Regex PublicApiAnalyzersReference = new(@"<PackageReference\s+Include=""Microsoft\.CodeAnalysis\.PublicApiAnalyzers""", RegexOptions.CultureInvariant);
    private static readonly Regex PublicApiRuleId = new(PublicApiRulePattern, RegexOptions.CultureInvariant);
    private static readonly Regex SilencedPublicApiRule = new(
        $@"<NoWarn>.*{PublicApiRulePattern}|dotnet_diagnostic\.{PublicApiRulePattern}\.severity\s*=\s*(none|silent|suggestion)|#pragma\s+warning\s+disable\b.*{PublicApiRulePattern}|SuppressMessage\(.*{PublicApiRulePattern}",
        RegexOptions.CultureInvariant);
    private static readonly Regex PublicJsonContext = new(@"^\s*public\s+(?:\w+\s+)*class\s+\w+\s*:\s*(?:System\.Text\.Json\.Serialization\.)?JsonSerializerContext\b", RegexOptions.CultureInvariant);
    private static readonly Regex ObliviousBaselineLine = new(@"^~", RegexOptions.CultureInvariant);
    private static readonly Regex MisnamedCancellationToken = new(@"System\.Threading\.CancellationToken (?!cancellationToken\b)\w+", RegexOptions.CultureInvariant);
    private static readonly Regex CancellationTokenBeforeAnotherParameter = new(@"System\.Threading\.CancellationToken \w+(?: = [^,)]*)?, (?!params )", RegexOptions.CultureInvariant);
    private static readonly Regex RegistrationExtension = new(@"^static [\w.]+\.(?:Add|Use)\w*(?:<[^>]*>)?\(this (?:Microsoft\.Extensions\.DependencyInjection\.IServiceCollection|Wolverine\.WolverineOptions)! ", RegexOptions.CultureInvariant);
    private static readonly Regex OptionsInstanceParameter = new(@", Bifrost[\w.]*Options[!?] \w+", RegexOptions.CultureInvariant);
    private static readonly Regex ConfiguredOptionsType = new(@"System\.Action<(?:System\.IServiceProvider!, )?(Bifrost[\w.]*Options)!>", RegexOptions.CultureInvariant);
    private static readonly Regex ConnectionStringMethod = new(@"^(?:static )?([\w.<>]+)\(.*\bstring! connectionString\b", RegexOptions.CultureInvariant);
    private static readonly Regex DataSourceFactoryParameter = new(@"System\.Func<System\.IServiceProvider!, Npgsql\.NpgsqlDataSource!>! \w+", RegexOptions.CultureInvariant);
    private static readonly Regex ExtensionReceiver = new(@"^static [\w.]+(?:<[^>]*>)?\(this ([\w.]+)", RegexOptions.CultureInvariant);
    private static readonly Regex CallerInfoParameter = new(
        @"\bstring!? (?:file|filePath|callerFilePath|sourceFilePath|memberName|callerMemberName) = """"|\bint (?:line|lineNumber|callerLineNumber|sourceLineNumber) = 0\b",
        RegexOptions.CultureInvariant);
    private static readonly Regex ConfigurationConstructor = new(
        @"^[\w.]+\.(?<type>\w+(?:Options|Limits|Policy|Settings|Capacity|Watermarks))\.\k<type>\((?<parameters>[^)]*)\) -> void$",
        RegexOptions.CultureInvariant);
    private static readonly Regex ExtensionMethod = new(
        @"^static (?<method>[\w.]+)(?:<[^>]*>)?\(this [^,)]+(?:, (?<parameters>.*))?\) -> ",
        RegexOptions.CultureInvariant);
    private static readonly Regex PrimitiveParameterType = new(
        @"^(?:int|long|double|float|decimal|bool|string[!?]|System\.TimeSpan|System\.Guid)\??$", RegexOptions.CultureInvariant);

    /// <summary>
    /// Every project under <c>src/</c> and <c>tests/</c> except the three that necessarily
    /// contain the pattern: <c>src/Bifrost.Generators</c> authors the emitted saga's base
    /// list, <c>tests/Bifrost.Generators*</c> assert on that list as string literals, and
    /// this project quotes every pattern it scans for. Written as a skip list rather than a
    /// scan list, so a project added later is covered by default — naming the projects to
    /// scan is what lets a gate like this go blind.
    /// </summary>
    private static IReadOnlyList<string> ProjectsThatMayNotDeclareASaga =>
        RepoTree.DirectoriesStartingWith("src", string.Empty)
            .Concat(RepoTree.DirectoriesStartingWith("tests", string.Empty))
            .Where(directory =>
                !directory.StartsWith("src/Bifrost.Generators", StringComparison.Ordinal)
                && !directory.StartsWith("tests/Bifrost.Generators", StringComparison.Ordinal)
                && !directory.Equals("tests/Bifrost.Architecture.Tests", StringComparison.Ordinal))
            .ToList();

    /// <summary>U-1 / 1.1: no class derives from Wolverine's Saga.</summary>
    [Test]
    public async Task Check_1_1_NoHandAuthoredSagasOutsideTheEmitter()
    {
        var hits = RepoTree.Grep(RepoTree.Files(ProjectsThatMayNotDeclareASaga, "*.cs"), SagaBase);

        await AssertNoHits("1.1", "workflows run on DurableCoordinator; no ': Saga' base", hits);
    }

    /// <summary>U-1 / 1.2: no src/ project or central package props references Marten, and only the opt-in Wolverine adapters take Wolverine. An adapter stays a leaf: a product project that referenced one would take Wolverine transitively.</summary>
    [Test]
    public async Task Check_1_2_CoreAuthoringProjectDoesNotReferenceWolverineOrMarten()
    {
        var coreCsproj = RepoTree.RequireFile("src/Bifrost/Bifrost.csproj");
        var durableCsproj = RepoTree.RequireFile("src/Bifrost.Durable/Bifrost.Durable.csproj");
        var centralProps = RepoTree.RequireFile("Directory.Packages.props");
        var allSrcCsprojs = RepoTree.Files("src", "*.csproj");

        var coreHits = RepoTree.Grep([coreCsproj, durableCsproj], RuntimePackageReference, SourceText.StripXmlComments);
        await AssertNoHits("1.2", "src/Bifrost and src/Bifrost.Durable must take zero Wolverine or Marten PackageReferences", coreHits);

        var martenHits = RepoTree.Grep([.. allSrcCsprojs, centralProps], MartenPackageEntry, SourceText.StripXmlComments);
        await AssertNoHits("1.2", "Marten is removed from Bifrost product projects and Directory.Packages.props", martenHits);

        var nonWolverineAdapterCsprojs = allSrcCsprojs
            .Where(file => !WolverineAdapterProjects.Contains(RepoTree.Relative(file), StringComparer.Ordinal))
            .ToList();
        var wolverineHits = RepoTree.Grep(nonWolverineAdapterCsprojs, WolverinePackageReference, SourceText.StripXmlComments);
        await AssertNoHits("1.2", "Wolverine PackageReferences under src/ are isolated to the opt-in adapters src/Bifrost.Durable.Wolverine and src/Bifrost.Durable.RabbitMQ", wolverineHits);

        var adapterReferenceHits = RepoTree.Grep(nonWolverineAdapterCsprojs, WolverineAdapterProjectReference, SourceText.StripXmlComments);
        await AssertNoHits("1.2", "no product project references a Wolverine adapter project", adapterReferenceHits);
    }

    /// <summary>U-1 / 1.3: no ad-hoc saga storage type in non-generator code.</summary>
    [Test]
    public async Task Check_1_3_NoAdHocSagaStorageOutsideTheGenerator()
    {
        var hits = RepoTree.Grep(RepoTree.Files(ProjectsThatMayNotDeclareASaga, "*.cs"), SagaStorage);

        await AssertNoHits("1.3", "saga persistence is Marten's, wired by the generator; no *SagaStore/*SagaRepository/*SagaPersistence class", hits);
    }

    /// <summary>U-1 / 1.4: workflow-kernel storage stays inside Bifrost.Schema, Bifrost.Durable (Workflow/), and Bifrost.Server.</summary>
    [Test]
    public async Task Check_1_4_WorkflowKernelStorageStaysInsideAuthorizedProjects()
    {
        var unauthorizedProjects = RepoTree.DirectoriesStartingWith("src", string.Empty)
            .Where(directory =>
                !directory.Equals("src/Bifrost.Schema", StringComparison.Ordinal)
                && !directory.Equals("src/Bifrost.Durable", StringComparison.Ordinal)
                && !directory.Equals("src/Bifrost.Server", StringComparison.Ordinal))
            .ToList();
        await Assert.That(unauthorizedProjects).IsNotEmpty()
            .Because("Check 1.4: src/ scan must cover product projects outside the kernel owners");

        var projectLeakHits = RepoTree.Grep(RepoTree.Files(unauthorizedProjects, "*.cs"), WorkflowKernelStorage, SourceText.StripCSharpComments);
        await AssertNoHits("1.4", "bifrost_server tables and WorkflowKernel belong only to Bifrost.Schema, Bifrost.Durable, and Bifrost.Server", projectLeakHits);

        var durableNonWorkflowFiles = RepoTree.Files("src/Bifrost.Durable", "*.cs")
            .Where(file => !RepoTree.Relative(file).StartsWith("src/Bifrost.Durable/Workflow/", StringComparison.Ordinal))
            .ToList();
        var bypassHits = RepoTree.Grep(durableNonWorkflowFiles, WorkflowKernelSubclass, SourceText.StripCSharpCommentsAndStrings);
        await AssertNoHits("1.4", "embedded WorkflowKernel adapters must live under src/Bifrost.Durable/Workflow/ behind DurableCoordinator", bypassHits);

        var durableCsproj = RepoTree.RequireFile("src/Bifrost.Durable/Bifrost.Durable.csproj");
        var contractsHits = RepoTree.Grep([durableCsproj], PlatformContractsReference, SourceText.StripXmlComments);
        await AssertNoHits("1.4", "src/Bifrost.Durable/Bifrost.Durable.csproj must not reference Bifrost.Platform.Contracts", contractsHits);
    }

    /// <summary>
    /// U-2 / 2.1: no Wolverine or Marten coupling in any Bifrost.Ontology* project.
    /// The doc's grep also matches XML-doc prose ("no Marten/Wolverine") and test
    /// strings asserting their absence, so the port scans code only: C# with comments
    /// and string literals blanked, csproj with XML comments blanked.
    /// </summary>
    [Test]
    public async Task Check_2_1_NoWolverineOrMartenCouplingInOntologyProjects()
    {
        var ontologyDirectories = RepoTree.DirectoriesStartingWith("src", "Bifrost.Ontology");
        await Assert.That(ontologyDirectories).IsNotEmpty()
            .Because("Check 2.1: no src/Bifrost.Ontology* directory found; the scan would be empty");

        var codeHits = RepoTree.Grep(
            RepoTree.Files(ontologyDirectories, "*.cs"),
            WolverineOrMarten,
            SourceText.StripCSharpCommentsAndStrings);
        var projectHits = RepoTree.Grep(
            RepoTree.Files(ontologyDirectories, "*.csproj"),
            WolverineOrMarten,
            SourceText.StripXmlComments);

        await AssertNoHits("2.1", "the ontology is self-contained: no Wolverine/Marten using, type, or PackageReference in src/Bifrost.Ontology*/", [.. codeHits, .. projectHits]);
    }

    /// <summary>U-2 / 2.2: the ontology generators project stays analyzer-only.</summary>
    [Test]
    public async Task Check_2_2_NoSourceGeneratorInOntologyGeneratorsProject()
    {
        var files = RepoTree.Files("src/Bifrost.Ontology.Generators", "*.cs");
        var hits = RepoTree.Grep(files, SourceGeneratorMarker);

        await AssertNoHits("2.2", "src/Bifrost.Ontology.Generators is analyzers only; no IIncrementalGenerator, ISourceGenerator or [Generator]", hits);
    }

    /// <summary>U-2 / 2.3: the ontology generators csproj keeps analyzer-style metadata.</summary>
    [Test]
    public async Task Check_2_3_OntologyGeneratorsProjectRoleHasNotDrifted()
    {
        var csproj = RepoTree.RequireFile("src/Bifrost.Ontology.Generators/Bifrost.Ontology.Generators.csproj");
        var roslynComponent = RepoTree.Grep([csproj], RoslynComponent);
        var drift = RepoTree.Grep([csproj], GeneratorProjectMetadata);

        await Assert.That(roslynComponent).IsNotEmpty()
            .Because("Check 2.3: src/Bifrost.Ontology.Generators/Bifrost.Ontology.Generators.csproj must declare <IsRoslynComponent>true</IsRoslynComponent>");
        await AssertNoHits("2.3", "generator-style MSBuild metadata (<OutputItemType>, <ReferenceOutputAssembly>) in the analyzer project flags role drift", drift);
    }

    /// <summary>U-3 / 3.2: every file that mentions a tool descriptor mentions OutputSchema.</summary>
    [Test]
    public async Task Check_3_2_ToolDescriptorFilesMentionOutputSchema()
    {
        var files = RepoTree.Files("src/Bifrost.Ontology.MCP", "*.cs");
        var subjects = RepoTree.WhereContent(files, ToolDescriptorMention);
        await Assert.That(subjects).IsNotEmpty()
            .Because("Check 3.2: no file under src/Bifrost.Ontology.MCP mentions OntologyToolDescriptor or McpToolDescriptor; the check has lost its subject");

        var offenders = subjects
            .Where(file => !OutputSchema.IsMatch(File.ReadAllText(file)))
            .Select(RepoTree.Relative)
            .ToList();

        await Assert.That(offenders).IsEmpty()
            .Because("Check 3.2: every tool descriptor carries an OutputSchema (2026-07-28 wire shape). Offending files:\n" + string.Join("\n", offenders));
    }

    /// <summary>U-3 / 3.3: no pre-2026-07-28 protocol revision string in MCP code or package READMEs.</summary>
    [Test]
    public async Task Check_3_3_NoDeprecatedProtocolRevisionStrings()
    {
        var files = RepoTree.Files(McpDirectories, "*.cs", "*.md");
        var hits = RepoTree.Grep(files, DeprecatedProtocolRevision);

        await AssertNoHits("3.3", "MCP targets protocol revision 2026-07-28 only; older revision strings must not reappear", hits);
    }

    /// <summary>U-3 / 3.4: every Hosting file that constructs CallToolResult assigns ResultType.</summary>
    [Test]
    public async Task Check_3_4_CallToolResultConstructionsAssignResultType()
    {
        var files = RepoTree.Files("src/Bifrost.Ontology.MCP.Hosting", "*.cs");
        var subjects = RepoTree.WhereContent(files, CallToolResult);
        await Assert.That(subjects).IsNotEmpty()
            .Because("Check 3.4: no file under src/Bifrost.Ontology.MCP.Hosting mentions CallToolResult; the check has lost its subject");

        var offenders = subjects
            .Where(file => !ResultType.IsMatch(File.ReadAllText(file)))
            .Select(RepoTree.Relative)
            .ToList();

        await Assert.That(offenders).IsEmpty()
            .Because("Check 3.4: a CallToolResult without ResultType is the pre-2026-07-28 shape. Offending files:\n" + string.Join("\n", offenders));
    }

    /// <summary>U-3 / 3.5: the tool descriptor keeps its optional Icons property.</summary>
    [Test]
    public async Task Check_3_5_ToolDescriptorCarriesIcons()
    {
        var descriptor = RepoTree.RequireFile("src/Bifrost.Ontology.MCP/OntologyToolDescriptor.cs");
        var mentionsIcons = File.ReadAllText(descriptor).Contains("Icons", StringComparison.Ordinal);

        await Assert.That(mentionsIcons).IsTrue()
            .Because("Check 3.5: src/Bifrost.Ontology.MCP/OntologyToolDescriptor.cs must expose the optional Icons property (null when unset)");
    }

    /// <summary>U-4 / 4.1: no graph-theory term on the workflow DSL surface, comments excluded.</summary>
    [Test]
    public async Task Check_4_1_NoGraphTheoryTermsInWorkflowDslSurface()
    {
        var files = RepoTree.Files(WorkflowDslDirectories, "*.cs");
        var hits = RepoTree.Grep(files, GraphTheoryTerm, lineFilter: line => !IsCommentLine(line));

        await AssertNoHits("4.1", "the workflow DSL never says Graph/Node/Edge/Vertex; use the words a workflow author thinks in", hits);
    }

    /// <summary>
    /// U-5 / 5.1: no duplicate diagnostic id in the authoritative catalogs. The
    /// <c>BF</c> ids have their catalog in <c>eng/diagnostics/bf-catalog.json</c>:
    /// one entry for each id, with one meaning and the files that may report it.
    /// The check reads every <c>"BF###"</c> literal under <c>src</c>, so it covers
    /// each id that the compiler, the analyzers and the generators report, also
    /// the ones that are created at run time from a compiler code.
    /// </summary>
    [Test]
    public async Task Check_5_1_NoDuplicateDiagnosticIdsInTheCatalogs()
    {
        var catalogs = new[]
        {
            RepoTree.RequireFile("src/Bifrost.Platform.Contracts/Generated/AgwfCodes.g.cs"),
            RepoTree.RequireFile("src/Bifrost.Ontology.Generators/Diagnostics/OntologyDiagnosticIds.cs"),
            RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"),
        };
        var ids = catalogs
            .SelectMany(file => DiagnosticIdLiteral.Matches(File.ReadAllText(file)))
            .Select(m => m.Value)
            .ToList();

        var bfCatalog = ReadBfCatalog(File.ReadAllText(RepoTree.RequireFile(BfCatalogPath)));
        var bfReports = BfReports();
        await Assert.That(bfReports).IsNotEmpty()
            .Because("Check 5.1: no \"BF###\" literal found under src; the check has lost its subject");

        var bfFaults = BfCatalogFaults(bfCatalog, bfReports);
        await Assert.That(bfFaults).IsEmpty()
            .Because("Check 5.1: each BF id has one meaning, in " + BfCatalogPath + ": " + string.Join("; ", bfFaults));

        ids.AddRange(bfCatalog.Select(entry => $"\"{entry.Id}\""));

        await Assert.That(ids).IsNotEmpty()
            .Because("Check 5.1: no \"AGWF###\"/\"AONT###\"/\"BFI###\" literal found in the catalogs; the check has lost its subject");

        var duplicates = FindDuplicates(ids);

        await Assert.That(duplicates).IsEmpty()
            .Because("Check 5.1: consumers suppress by id, so a duplicated diagnostic id is a contract violation: " + string.Join(", ", duplicates));
    }

    /// <summary>
    /// Control for 5.1: the <c>BF</c> catalog check reports an id that two catalog
    /// entries declare, an id under <c>src</c> that the catalog does not know, a
    /// file that reports an id it is not listed for, and a listed file that no
    /// longer reports its id. The BF120 collision of 4.2.0-dev is the third case:
    /// <c>GraphValidator.cs</c> reported BF120 for operation dependencies, while
    /// BF120 means a direct call of a durable body.
    /// </summary>
    [Test]
    public async Task Check_5_1_BfCatalogFaultsAreDetected()
    {
        var catalog = ReadBfCatalog("""
            { "ids": [
              { "id": "BF120", "meaning": "A durable body is called directly.", "sites": ["src/Analyzer.cs"] },
              { "id": "BF127", "meaning": "Operation dependencies are invalid.", "sites": ["src/GraphValidator.cs"] }
            ] }
            """);
        (string Id, string File)[] fixedReports = [("BF120", "src/Analyzer.cs"), ("BF127", "src/GraphValidator.cs")];
        await Assert.That(BfCatalogFaults(catalog, fixedReports)).IsEmpty();

        (string Id, string File)[] collision = [.. fixedReports, ("BF120", "src/GraphValidator.cs")];
        await Assert.That(BfCatalogFaults(catalog, collision))
            .IsEquivalentTo(["src/GraphValidator.cs reports BF120, which the catalog does not list for that file"]);

        (string Id, string File)[] unknown = [.. fixedReports, ("BF999", "src/Analyzer.cs")];
        await Assert.That(BfCatalogFaults(catalog, unknown)).IsEquivalentTo(["BF999 is reported under src and has no catalog entry"]);

        (string Id, string File)[] stale = [("BF120", "src/Analyzer.cs")];
        await Assert.That(BfCatalogFaults(catalog, stale)).IsEquivalentTo(["BF127 lists src/GraphValidator.cs, which does not report it"]);

        var repeated = ReadBfCatalog("""
            { "ids": [
              { "id": "BF120", "meaning": "One meaning.", "sites": ["src/Analyzer.cs"] },
              { "id": "BF120", "meaning": "Another meaning.", "sites": ["src/GraphValidator.cs"] }
            ] }
            """);
        (string Id, string File)[] both = [("BF120", "src/Analyzer.cs"), ("BF120", "src/GraphValidator.cs")];
        await Assert.That(BfCatalogFaults(repeated, both)).Contains("BF120 has 2 catalog entries");
    }

    private static List<string> FindDuplicates(IEnumerable<string> ids) =>
        ids.GroupBy(id => id, StringComparer.Ordinal)
            .Where(g => g.Count() > 1)
            .Select(g => $"{g.Key} (x{g.Count()})")
            .ToList();

    /// <summary>Reads the entries of a <c>BF</c> catalog document.</summary>
    private static List<(string Id, string Meaning, string[] Sites)> ReadBfCatalog(string json)
    {
        using var document = System.Text.Json.JsonDocument.Parse(json);
        return document.RootElement.GetProperty("ids").EnumerateArray()
            .Select(entry => (
                entry.GetProperty("id").GetString()!,
                entry.GetProperty("meaning").GetString()!,
                entry.GetProperty("sites").EnumerateArray().Select(site => site.GetString()!).ToArray()))
            .ToList();
    }

    /// <summary>Each <c>"BF###"</c> literal under <c>src</c>, as the id and the repository path of its file.</summary>
    private static List<(string Id, string File)> BfReports() =>
        RepoTree.Files("src", "*.cs")
            .SelectMany(file => BfLiteral.Matches(File.ReadAllText(file))
                .Select(m => (m.Groups[1].Value, RepoTree.Relative(file).Replace('\\', '/'))))
            .Distinct()
            .ToList();

    /// <summary>
    /// Lists each fault of a <c>BF</c> catalog against the reports under <c>src</c>:
    /// an id with more than one entry or without a meaning, an id that is reported
    /// and has no entry, a file that reports an id it is not listed for, and a
    /// listed file that does not report its id.
    /// </summary>
    private static List<string> BfCatalogFaults(
        IReadOnlyList<(string Id, string Meaning, string[] Sites)> catalog,
        IReadOnlyCollection<(string Id, string File)> reports)
    {
        var faults = new List<string>();
        faults.AddRange(catalog.GroupBy(entry => entry.Id, StringComparer.Ordinal)
            .Where(group => group.Count() > 1)
            .Select(group => $"{group.Key} has {group.Count()} catalog entries"));
        faults.AddRange(catalog.Where(entry => string.IsNullOrWhiteSpace(entry.Meaning) || entry.Sites.Length == 0)
            .Select(entry => $"{entry.Id} has no meaning or no site"));

        var sites = catalog.GroupBy(entry => entry.Id, StringComparer.Ordinal)
            .ToDictionary(group => group.Key, group => group.SelectMany(entry => entry.Sites).ToHashSet(StringComparer.Ordinal), StringComparer.Ordinal);
        foreach (var (id, file) in reports.OrderBy(r => r.Id, StringComparer.Ordinal).ThenBy(r => r.File, StringComparer.Ordinal))
        {
            if (!sites.TryGetValue(id, out var listed))
            {
                faults.Add($"{id} is reported under src and has no catalog entry");
            }
            else if (!listed.Contains(file))
            {
                faults.Add($"{file} reports {id}, which the catalog does not list for that file");
            }
        }

        faults.AddRange(catalog.SelectMany(entry => entry.Sites.Select(site => (entry.Id, Site: site)))
            .Where(pair => !reports.Contains((pair.Id, pair.Site)))
            .Select(pair => $"{pair.Id} lists {pair.Site}, which does not report it"));
        return faults.Distinct(StringComparer.Ordinal).ToList();
    }

    /// <summary>
    /// U-5 / 5.1b: no hand-quoted AGWF literal in production diagnostics. The doc's
    /// command ends in <c>uniq -d</c>, which only reports duplicated literals; the
    /// prose ("must consume AgwfCodes.*, not quote AGWF0xx") is the gate, so any
    /// literal fails.
    /// </summary>
    [Test]
    public async Task Check_5_1b_NoHandAuthoredAgwfLiteralsInProductionDiagnostics()
    {
        var files = RepoTree.Files("src/Bifrost.Generators/Diagnostics", "*.cs");
        var hits = RepoTree.Grep(files, AgwfLiteral);

        await AssertNoHits("5.1b", "workflow diagnostics consume AgwfCodes.* from the generated catalog, never a quoted \"AGWF###\"", hits);
    }

    /// <summary>U-6 / 6.1: no public non-sealed concrete class in DSL/descriptor namespaces.</summary>
    [Test]
    public async Task Check_6_1_NoPublicNonSealedConcreteClassesInSealedByDefaultSurfaces()
    {
        var files = RepoTree.Files(SealedByDefaultDirectories, "*.cs");
        var hits = RepoTree.Grep(files, PublicClass)
            .Where(hit => !AllowedClassModifier.IsMatch(hit.Text))
            .ToList();

        await AssertNoHits("6.1", "DSL and descriptor classes are sealed (or static/abstract/partial with a sealed emitted half); extension goes through interfaces and extension methods", hits);
    }

    /// <summary>U-6 / 6.2: no public virtual member in sealed-by-default surfaces.</summary>
    [Test]
    public async Task Check_6_2_NoPublicVirtualMembersInSealedByDefaultSurfaces()
    {
        var files = RepoTree.Files(SealedByDefaultDirectories, "*.cs");
        var hits = RepoTree.Grep(files, PublicVirtual);

        await AssertNoHits("6.2", "a public virtual member advertises an extension point the generator does not know about", hits);
    }

    /// <summary>U-7 / 7.1: no settable property in an IWorkflowState type.</summary>
    [Test]
    public async Task Check_7_1_NoMutableSettersInStateTypes()
    {
        var hits = RepoTree.Grep(await StateFilesAsync(), MutableSetter);

        await AssertNoHits("7.1", "IWorkflowState properties are init-only; steps return a new record through StepResult", hits);
    }

    /// <summary>U-7 / 7.2: no mutable collection type in an IWorkflowState type.</summary>
    [Test]
    public async Task Check_7_2_NoMutableCollectionTypesInStateTypes()
    {
        var hits = RepoTree.Grep(await StateFilesAsync(), MutableCollection);

        await AssertNoHits("7.2", "IWorkflowState collections are ImmutableList/ImmutableDictionary (or another frozen type), never List/Dictionary/HashSet", hits);
    }

    /// <summary>U-8 / 8.3: the ontology tests exercise the SymbolKey-only identity path.</summary>
    [Test]
    public async Task Check_8_3_OntologyTestsCoverSymbolKeyIdentity()
    {
        var files = RepoTree.Files("tests/Bifrost.Ontology.Tests", "*.cs");
        var hits = RepoTree.Grep(files, SymbolKeyAssignment);

        await Assert.That(hits).IsNotEmpty()
            .Because("Check 8.3: no 'SymbolKey =' in tests/Bifrost.Ontology.Tests; the polyglot identity path is unexercised by tests");
    }

    /// <summary>
    /// U-9 / 9.1: every packable <c>src/</c> library has net10.0 and net11.0 PublicAPI baselines
    /// and gets its analyzer from Lvlup.Build. Projects are found by scanning, so a new
    /// package is covered by default; only <c>IsPackable=false</c> projects and dotnet tools are skipped.
    /// </summary>
    [Test]
    public async Task Check_9_1_EveryPackableProjectTracksItsPublicApi()
    {
        var projects = RepoTree.Files("src", "*.csproj")
            .Where(csproj => !NotPackable.IsMatch(File.ReadAllText(csproj)))
            .ToList();
        await Assert.That(projects).IsNotEmpty()
            .Because("Check 9.1: no packable project found under src/; the scan has lost its subject");

        var problems = new List<string>();
        foreach (var csproj in projects)
        {
            ProcessCsproj(problems, csproj);
        }

        await Assert.That(problems).IsEmpty()
            .Because("Check 9.1: every packable library tracks its whole public surface in PublicAPI/<tfm>/PublicAPI.{Shipped,Unshipped}.txt:\n" + string.Join("\n", problems));

        static void ProcessCsproj(List<string> problems, string csproj)
        {
            var directory = Path.GetDirectoryName(csproj)!;
            if (PublicApiAnalyzersReference.IsMatch(File.ReadAllText(csproj)))
            {
                problems.Add($"{RepoTree.Relative(csproj)}: Lvlup.Build already provides PublicApiAnalyzers");
            }

            foreach (var tfm in (string[])["net10.0", "net11.0"])
            {
                foreach (var file in (string[])["PublicAPI.Shipped.txt", "PublicAPI.Unshipped.txt"])
                {
                    var baseline = Path.Combine(directory, "PublicAPI", tfm, file);
                    if (File.Exists(baseline))
                    {
                        continue;
                    }

                    problems.Add($"{RepoTree.Relative(baseline)}: missing");
                }
            }
        }
    }

    /// <summary>
    /// U-9 / 9.2: no project silences a PublicAPI tracking or overload rule (RS0016, RS0017, RS0026,
    /// RS0027, RS0036, RS0037, RS0041) through NoWarn, an analyzer config, a pragma or a SuppressMessage.
    /// </summary>
    [Test]
    public async Task Check_9_2_NoPublicApiTrackingRuleIsSilenced()
    {
        var files = RepoTree.Files("src", "*.csproj", "*.props", "*.targets", "*.globalconfig", ".editorconfig", "*.cs")
            .Concat([
                RepoTree.RequireFile("Directory.Build.props"),
                RepoTree.RequireFile("Directory.Build.targets"),
                RepoTree.RequireFile("eng/analyzers/api-conventions.globalconfig"),
                RepoTree.RequireFile(".editorconfig"),
            ]);
        var hits = RepoTree.Grep(files, SilencedPublicApiRule, lineFilter: PublicApiRuleId.IsMatch);

        await AssertNoHits("9.2", "public API tracking and optional overload rules must stay on throughout src/", hits);
    }

    /// <summary>
    /// U-9 / 9.3: no public <c>JsonSerializerContext</c>. Its members are source-generated, and
    /// generated code stays out of the public surface; cross-assembly use goes through InternalsVisibleTo.
    /// </summary>
    [Test]
    public async Task Check_9_3_NoPublicSourceGeneratedJsonContexts()
    {
        var hits = RepoTree.Grep(RepoTree.Files("src", "*.cs"), PublicJsonContext);

        await AssertNoHits("9.3", "JsonSerializerContext types are internal so their generated members stay out of the PublicAPI baselines", hits);
    }

    /// <summary>U-9 / 9.4: no oblivious (<c>~</c>) member in the current public API (a removed one may stay in Shipped).</summary>
    [Test]
    public async Task Check_9_4_NoObliviousPublicApiEntries()
    {
        var baselines = RepoTree.Files("src", "PublicAPI.*.txt");
        await Assert.That(baselines).IsNotEmpty()
            .Because("Check 9.4: no PublicAPI baseline found under src/; the scan has lost its subject");
        var hits = CurrentPublicApi().Where(hit => ObliviousBaselineLine.IsMatch(hit.Text)).ToList();

        await AssertNoHits("9.4", "every public member carries nullable annotations; a '~' line means it was compiled nullable-oblivious", hits);
    }

    /// <summary>
    /// U-9 / 9.5: a public <c>CancellationToken</c> parameter is named <c>cancellationToken</c> and is the last
    /// parameter, or comes just before a <c>params</c> array.
    /// </summary>
    [Test]
    public async Task Check_9_5_CancellationTokenIsNamedAndPlacedByConvention()
    {
        var hits = CurrentPublicApi()
            .Where(hit => MisnamedCancellationToken.IsMatch(hit.Text) || CancellationTokenBeforeAnotherParameter.IsMatch(hit.Text))
            .ToList();

        await AssertNoHits("9.5", "name the token cancellationToken and make it the last parameter, or the one before a params array", hits);
    }

    /// <summary>
    /// U-9 / 9.6: an <c>Add*</c> or <c>Use*</c> registration on <c>IServiceCollection</c> or <c>WolverineOptions</c>
    /// takes its options through <c>Action&lt;TOptions&gt;</c>, never as an instance, and every options type configured
    /// that way has a public parameterless constructor and no init-only property, so the callback can set it.
    /// </summary>
    /// <remarks>
    /// Each baseline pair that declares the type must list its parameterless constructor, unless it lists no constructor
    /// at all: the analyzer omits a record's implicit one, so an unlisted constructor is the default. That implicit
    /// constructor exists only when the source declares none of its own, so for such a pair the check scans the type's
    /// source for a non-public constructor. The scan reads lines, not syntax: it expects the modifier and the name on one
    /// line, as the repository's style writes them.
    /// </remarks>
    [Test]
    public async Task Check_9_6_RegistrationOptionsAreConfiguredThroughCallbacks()
    {
        var api = CurrentPublicApi();
        var registrations = api.Where(hit => RegistrationExtension.IsMatch(hit.Text)).ToList();
        var hits = registrations.Where(hit => OptionsInstanceParameter.IsMatch(hit.Text)).ToList();

        var configured = registrations
            .SelectMany(hit => ConfiguredOptionsType.Matches(hit.Text).Select(match => match.Groups[1].Value))
            .ToHashSet(StringComparer.Ordinal);
        await Assert.That(configured).IsNotEmpty()
            .Because("Check 9.6: no registration configures an options type through a callback; the scan has lost its subject");
        var sources = RepoTree.Files("src", "*.cs");
        foreach (var type in configured)
        {
            ProcessType(api, registrations, hits, sources, type);
        }

        await AssertNoHits("9.6", "registrations take Action<TOptions>, and each configured options type has a parameterless constructor and settable properties", hits);

        static void ProcessType(
            IReadOnlyList<Hit> api,
            List<Hit> registrations,
            List<Hit> hits,
            IReadOnlyList<string> sources,
            string type)
        {
            var simpleName = type[(type.LastIndexOf('.') + 1)..];
            var parameterless = $"{type}.{simpleName}() -> void";
            var initOnly = new Regex($@"^{Regex.Escape(type)}\.\w+\.init -> void$", RegexOptions.CultureInvariant);
            var declaring = api.Where(hit => hit.Text.StartsWith(type + ".", StringComparison.Ordinal))
                .GroupBy(hit => Path.GetDirectoryName(hit.Path), StringComparer.Ordinal)
                .ToList();
            if (declaring.Count == 0)
            {
                hits.Add(registrations.First(hit => hit.Text.Contains(type + "!>", StringComparison.Ordinal)));
            }

            var anyConstructor = type + "." + simpleName + "(";
            hits.AddRange(declaring
                .Where(members => !members.Any(hit => hit.Text.Equals(parameterless, StringComparison.Ordinal))
                    && members.Any(hit => hit.Text.StartsWith(anyConstructor, StringComparison.Ordinal)))
                .Select(members => members.First(hit => hit.Text.StartsWith(anyConstructor, StringComparison.Ordinal))));

            if (declaring.Any(members => !members.Any(hit => hit.Text.StartsWith(anyConstructor, StringComparison.Ordinal))))
            {
                var ns = type[..type.LastIndexOf('.')];
                var declaration = new Regex($@"namespace {Regex.Escape(ns)}\b[\s\S]*\b(?:class|record)\s+{Regex.Escape(simpleName)}\b", RegexOptions.CultureInvariant);
                var hidden = new Regex($@"^\s*(?:private|internal|protected)\b[^=;(]*\b{Regex.Escape(simpleName)}\s*\(", RegexOptions.CultureInvariant);
                hits.AddRange(RepoTree.Grep(RepoTree.WhereContent(sources, declaration), hidden));
            }

            hits.AddRange(api.Where(hit => initOnly.IsMatch(hit.Text)));
        }
    }

    /// <summary>The non-Bifrost receivers check 9.7 allows, each with the reason it was reviewed in.</summary>
    private static readonly Dictionary<string, string> DesignatedReceivers = new(StringComparer.Ordinal)
    {
        ["Microsoft.Extensions.DependencyInjection.IServiceCollection"] = "registration",
        ["Microsoft.Extensions.DependencyInjection.IHealthChecksBuilder"] = "health checks",
        ["Microsoft.Extensions.DependencyInjection.IHttpClientBuilder"] = "HTTP client resilience",
        ["Microsoft.Extensions.DependencyInjection.IMcpServerBuilder"] = "MCP server builder",
        ["Microsoft.AspNetCore.Routing.IEndpointRouteBuilder"] = "endpoint mapping",
        ["Microsoft.AspNetCore.Http.HttpContext"] = "ingress from a request, like SignInAsync",
        ["Wolverine.WolverineOptions"] = "durable host registration",
        ["Npgsql.NpgsqlDataSourceBuilder"] = "the Bifrost data-source defaults that a host applies to its own builder",
        ["Aspire.Hosting.ApplicationModel.IResourceBuilder"] = "Aspire resources",
        ["Aspire.Hosting.IDistributedApplicationBuilder"] = "Aspire AppHost composition, as AddPostgres, AddDotnetProject and AddBifrostServer",
        ["System.IServiceProvider"] = "startup migrations and operator actions on a built host",
        ["Microsoft.Extensions.AI.ChatClientBuilder"] = "chat client middleware",
        ["Microsoft.Extensions.AI.IChatClient"] = "CreateDurableAIAgent, as Agent Framework's own CreateAIAgent",
        ["Microsoft.Extensions.AI.AITool"] = "per-tool memoization wrapper",
        ["System.Collections.Generic.IEnumerable"] = "the same wrapper over a tool list",
    };

    /// <summary>
    /// U-9 / 9.7: public extension methods extend Bifrost types or a reviewed set of host and framework seams. A new
    /// receiver type is a design decision: add it to <see cref="DesignatedReceivers"/> in the same change, with the reason.
    /// </summary>
    [Test]
    public async Task Check_9_7_ExtensionMethodsExtendDesignatedReceivers()
    {
        var api = CurrentPublicApi();
        var usedReceivers = new HashSet<string>(StringComparer.Ordinal);
        var hits = new List<Hit>();
        foreach (var hit in api)
        {
            if (ExtensionReceiver.Match(hit.Text) is not { Success: true } match)
            {
                continue;
            }

            var receiver = match.Groups[1].Value;
            if (receiver.StartsWith("Bifrost.", StringComparison.Ordinal))
            {
                continue;
            }

            if (!DesignatedReceivers.ContainsKey(receiver))
            {
                hits.Add(hit);
            }
            else
            {
                usedReceivers.Add(receiver);
            }
        }

        await AssertNoHits("9.7", "extension methods extend Bifrost types or a designated receiver listed in this check", hits);
        await Assert.That(DesignatedReceivers.Keys.Except(usedReceivers, StringComparer.Ordinal)).IsEmpty()
            .Because("Check 9.7: remove stale allowlist receivers that no public extension method uses");
    }

    /// <summary>
    /// U-9 / 9.8: a public method that takes a <c>connectionString</c> has an overload of the same name that takes a
    /// <c>Func&lt;IServiceProvider, NpgsqlDataSource&gt;</c>, so a host can hand Bifrost a data source it already owns
    /// (Aspire, a managed-identity token, a shared pool). Seams are keyed by baseline directory too, so an overload in
    /// one target framework never covers another's seam.
    /// </summary>
    [Test]
    public async Task Check_9_8_ConnectionStringSeamsAcceptADataSource()
    {
        var api = CurrentPublicApi();
        static string Seam(Hit hit) => Path.GetDirectoryName(hit.Path) + "|" + hit.Text[..hit.Text.IndexOf('(', StringComparison.Ordinal)];
        var withFactory = api
            .Where(hit => DataSourceFactoryParameter.IsMatch(hit.Text))
            .Select(Seam)
            .ToHashSet(StringComparer.Ordinal);
        var hits = api
            .Where(hit => ConnectionStringMethod.IsMatch(hit.Text))
            .Where(hit => !withFactory.Contains(Seam(hit)))
            .ToList();

        await AssertNoHits("9.8", "add an overload that takes Func<IServiceProvider, NpgsqlDataSource> beside every connection-string seam", hits);
    }

    /// <summary>The public members check 9.9 allows to capture caller information, each with the reason.</summary>
    private static readonly Dictionary<string, string> CallerCaptureMembers = new(StringComparer.Ordinal)
    {
        ["static Bifrost.Services.Compilation.HostConfigurationSource.CSharp("] = "its purpose is to capture the declaring file and line",
    };

    /// <summary>
    /// U-9 / 9.9: no public member takes <c>[CallerFilePath]</c>, <c>[CallerLineNumber]</c> or <c>[CallerMemberName]</c>
    /// parameters, except a member whose purpose is to capture the caller. On a registration method they add optional
    /// positional parameters a caller can fill by mistake (#441 finding 5); pass a <c>HostConfigurationSource</c> instead.
    /// </summary>
    [Test]
    public async Task Check_9_9_NoPublicCallerInfoParameters()
    {
        var usedMembers = new HashSet<string>(StringComparer.Ordinal);
        var hits = new List<Hit>();
        foreach (var hit in CurrentPublicApi().Where(hit => CallerInfoParameter.IsMatch(hit.Text)))
        {
            var allowed = CallerCaptureMembers.Keys.FirstOrDefault(member => hit.Text.StartsWith(member, StringComparison.Ordinal));
            if (allowed is null)
            {
                hits.Add(hit);
            }
            else
            {
                usedMembers.Add(allowed);
            }
        }

        await AssertNoHits("9.9", "take a HostConfigurationSource instead of caller-info parameters on public API", hits);
        await Assert.That(CallerCaptureMembers.Keys.Except(usedMembers, StringComparer.Ordinal)).IsEmpty()
            .Because("Check 9.9: remove stale CallerCaptureMembers allowlist entries");
    }

    /// <summary>
    /// Configuration types check 9.10 accepts with positional constructors, each with the reason. A type here is an
    /// always-valid value whose constructor enforces invariants across its arguments; review it again when it changes.
    /// </summary>
    private static readonly Dictionary<string, string> PositionalConfigurationTypes = new(StringComparer.Ordinal)
    {
        ["LocalScheduleRestartPolicy"] = "always-valid value: the constructor bounds the window and backoff",
    };

    /// <summary>
    /// U-9 / 9.10: a configuration input (a type named *Options, *Limits, *Policy, *Settings, *Capacity or *Watermarks)
    /// has no public constructor with two adjacent parameters of the same primitive type. Swapping them still compiles
    /// (#441 findings 1 and 6); use required init properties instead.
    /// </summary>
    [Test]
    public async Task Check_9_10_ConfigurationTypesAreNotPositional()
    {
        var usedTypes = new HashSet<string>(StringComparer.Ordinal);
        var hits = new List<Hit>();
        foreach (var hit in CurrentPublicApi())
        {
            if (ConfigurationConstructor.Match(hit.Text) is not { Success: true } match
                || !HasAdjacentPrimitives(match.Groups["parameters"].Value))
            {
                continue;
            }

            var typeName = match.Groups["type"].Value;
            if (!PositionalConfigurationTypes.ContainsKey(typeName))
            {
                hits.Add(hit);
            }
            else
            {
                usedTypes.Add(typeName);
            }
        }

        await AssertNoHits("9.10", "configuration types use named init properties, not adjacent same-typed constructor parameters", hits);
        await Assert.That(PositionalConfigurationTypes.Keys.Except(usedTypes, StringComparer.Ordinal)).IsEmpty()
            .Because("Check 9.10: remove stale PositionalConfigurationTypes allowlist entries");
    }

    private static readonly Dictionary<string, string> PositionalExtensionMethods = new(StringComparer.Ordinal)
    {
        ["Bifrost.Aspire.BifrostAspireExtensions.WithBifrostInspector"] =
            "follows Aspire's resource-builder convention of optional parameters passed by name, as WithHttpEndpoint(port, targetPort, name) does",
        ["Bifrost.Agents.AgentFramework.BifrostAgentFrameworkExtensions.CreateDurableAIAgent"] =
            "mirrors Agent Framework's ChatClientAgent factory (instructions, name, description), which callers already know",
    };

    /// <summary>
    /// U-9 / 9.11: a public extension method, the shape every registration and getting-started call takes, has no two
    /// adjacent parameters of the same primitive type. <c>UseBifrostDurableWorkflow(connection, "docs", "messages",
    /// "queues", ...)</c> compiled with any order of the three schemas (#441 audit); group them in a named type instead.
    /// </summary>
    [Test]
    public async Task Check_9_11_ExtensionMethodsTakeNoAdjacentPrimitives()
    {
        var usedMethods = new HashSet<string>(StringComparer.Ordinal);
        var hits = new List<Hit>();
        foreach (var hit in CurrentPublicApi())
        {
            if (ExtensionMethod.Match(hit.Text) is not { Success: true } match
                || !HasAdjacentPrimitives(match.Groups["parameters"].Value))
            {
                continue;
            }

            var methodName = match.Groups["method"].Value;
            if (!PositionalExtensionMethods.ContainsKey(methodName))
            {
                hits.Add(hit);
            }
            else
            {
                usedMethods.Add(methodName);
            }
        }

        await AssertNoHits("9.11", "public extension methods take no adjacent same-typed primitive parameters", hits);
        await Assert.That(PositionalExtensionMethods.Keys.Except(usedMethods, StringComparer.Ordinal)).IsEmpty()
            .Because("Check 9.11: remove stale PositionalExtensionMethods allowlist entries");
    }

    private static bool HasAdjacentPrimitives(string parameters)
    {
        var types = new List<string>();
        var depth = 0;
        var start = 0;
        for (var index = 0; index <= parameters.Length; index++)
        {
            if (index < parameters.Length && parameters[index] is '<' or '(')
            {
                depth++;
            }
            else if (index < parameters.Length && parameters[index] is '>' or ')')
            {
                depth--;
            }
            else if (index == parameters.Length || (parameters[index] == ',' && depth == 0))
            {
                var parameter = parameters[start..index].Trim().Split(" = ")[0];
                types.Add(parameter.Contains(' ', StringComparison.Ordinal) ? parameter[..parameter.LastIndexOf(' ')] : parameter);
                start = index + 1;
            }
        }

        for (int i = 0; i + 1 < types.Count; i++)
        {
            if (types[i] == types[i + 1] && PrimitiveParameterType.IsMatch(types[i]))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The public API each baseline pair declares today: Shipped and Unshipped lines, less the Shipped lines that
    /// Unshipped marks <c>*REMOVED*</c>.
    /// </summary>
    private static IReadOnlyList<Hit> CurrentPublicApi()
    {
        const string Removed = "*REMOVED*";
        var api = new List<Hit>();
        foreach (var unshipped in RepoTree.Files("src", "PublicAPI.Unshipped.txt"))
        {
            var shipped = unshipped.Replace("PublicAPI.Unshipped.txt", "PublicAPI.Shipped.txt", StringComparison.Ordinal);
            var lines = ReadBaseline(shipped).Concat(ReadBaseline(unshipped)).ToList();
            var removed = lines
                .Where(hit => hit.Text.StartsWith(Removed, StringComparison.Ordinal))
                .Select(hit => hit.Text[Removed.Length..])
                .ToHashSet(StringComparer.Ordinal);
            api.AddRange(lines.Where(hit =>
                hit.Text.Length > 0 && hit.Text[0] != '#'
                && !hit.Text.StartsWith(Removed, StringComparison.Ordinal) && !removed.Contains(hit.Text)));
        }

        return api;
    }

    private static IEnumerable<Hit> ReadBaseline(string path) =>
        File.Exists(path)
            ? File.ReadAllLines(path).Select((text, index) => new Hit(RepoTree.Relative(path), index + 1, text.Trim()))
            : [];

    /// <summary>
    /// Lvlup.Build configures plain awaits and direct <c>WithCancellation</c> loops
    /// to avoid capturing the synchronization context.
    /// </summary>
    [Test]
    public async Task NoRedundantConfigureAwaitFalseCalls()
    {
        var files = RepoTree.Files(["src", "samples", "tests", "benchmarks/micro"], "*.cs");
        var hits = RepoTree.Grep(files, ConfigureAwaitFalse)
            .Where(hit =>
                !hit.Path.StartsWith("tests/Bifrost.Architecture.Tests/", StringComparison.Ordinal)
                && !IsCommentLine(hit.Text))
            .ToList();

        await AssertNoHits(
            "ConfigureAwait",
            "Remove redundant .ConfigureAwait(false) calls. Keep the cancellation token on WithCancellation loops.",
            hits);
    }

    /// <summary>
    /// Check 22.1 (U-22): <c>WorkflowResultDocument</c> holds <c>JsonElement Payload</c>
    /// directly with no parallel double-encoded <c>string Json</c> property or <c>JsonbPreserves</c> shim.
    /// </summary>
    [Test]
    public async Task Check22_1_WorkflowResultDocumentHasNoDoubleEncodedJsonShim()
    {
        var shim = new Regex(@"\bJsonbPreserves\b|\brecord\s+(?:(?:class|struct)\s+)?WorkflowResultDocument\s*\([^)]*\bstring\s+Json\b", RegexOptions.CultureInvariant);
        await Assert.That(shim.IsMatch("record WorkflowResultDocument(\n    string Json,\n    int Version);")).IsTrue();

        var hits = new List<Hit>();
        foreach (var file in RepoTree.Files("src", "*.cs"))
        {
            var source = File.ReadAllText(file);
            if (!source.Contains("WorkflowResultDocument", StringComparison.Ordinal) && !source.Contains("JsonbPreserves", StringComparison.Ordinal))
            {
                continue;
            }

            var code = SourceText.StripCSharpCommentsAndStrings(source);
            foreach (Match match in shim.Matches(code))
            {
                var line = code.AsSpan(0, match.Index).Count('\n') + 1;
                hits.Add(new Hit(RepoTree.Relative(file), line, match.Value.Trim()));
            }
        }

        await AssertNoHits(
            "22.1",
            "WorkflowResultDocument must carry JsonElement Payload directly without string Json or JsonbPreserves",
            hits);
    }

    /// <summary>
    /// Check 22.2 (U-22): compile-time manifest digests remove runtime <c>CarriesOwnDigest</c>
    /// verification fallback flags across <c>Bifrost</c> and <c>Bifrost.Generators</c>.
    /// </summary>
    [Test]
    public async Task Check22_2_NoCarriesOwnDigestRuntimeRehashFallback()
    {
        var files = RepoTree.Files(["src/Bifrost", "src/Bifrost.Generators"], "*.cs");
        var hits = RepoTree.Grep(files, new Regex(@"\bCarriesOwnDigest\b", RegexOptions.CultureInvariant))
            .Where(hit => !IsCommentLine(hit.Text))
            .ToList();

        await AssertNoHits(
            "22.2",
            "Manifest digests are baked at compile time; do not reintroduce CarriesOwnDigest",
            hits);
    }

    /// <summary>
    /// Check 22.3 (U-22): <c>WorkflowBudget</c> uses <c>EnumMap</c> rather than cloning
    /// <c>Dictionary&lt;TEnum, TValue&gt;</c> during budget transitions.
    /// </summary>
    [Test]
    public async Task Check22_3_WorkflowBudgetUsesEnumMapWithoutDictionaryCloning()
    {
        var budgetPath = RepoTree.RequireFile("src/Bifrost.Infrastructure/Budget/WorkflowBudget.cs");
        var content = File.ReadAllText(budgetPath);

        await Assert.That(content.Contains("EnumMap<", StringComparison.Ordinal)).IsTrue()
            .Because("Check 22.3: WorkflowBudget must store resource usage in EnumMap<,>");

        var hits = RepoTree.Grep([budgetPath], new Regex(@"\bnew\s+Dictionary<", RegexOptions.CultureInvariant))
            .Where(hit => !IsCommentLine(hit.Text))
            .ToList();

        await AssertNoHits(
            "22.3",
            "WorkflowBudget must not clone Dictionary<,> instances; use EnumMap<,>",
            hits);
    }

    /// <summary>
    /// Check 22.4 (U-22): active PostgreSQL workflow kernel functions run on pooled
    /// <c>NoResetOnClose=true</c> connections and must never issue <c>CREATE TEMP TABLE</c>.
    /// </summary>
    [Test]
    public async Task Check22_4_NoTempTablesInWorkflowSchemaMigrations()
    {
        var files = RepoTree.Files("src/Bifrost.Schema/Workflow/Migrations", "*.cs");
        await Assert.That(files).IsNotEmpty()
            .Because("Check 22.4: workflow schema migrations directory must exist");

        var hits = RepoTree.Grep(files, new Regex(@"\bCREATE\s+(?:TEMP|TEMPORARY)\s+TABLE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase))
            .ToList();

        await AssertNoHits(
            "22.4",
            "Workflow kernel SQL functions must not create session temp tables under NoResetOnClose=true",
            hits);
    }

    /// <summary>
    /// Check 22.5 (U-22): <c>BFI029</c>–<c>BFI031</c> and <c>BFI036</c> are registered in <c>BfiCatalog.cs</c>
    /// bound to <c>U-22</c>, activated in <c>scopes.json</c>, and <c>exceptions.json</c> is empty.
    /// </summary>
    [Test]
    public async Task Check22_5_U22AnalyzersAreRegisteredAndExceptionsRemainEmpty()
    {
        var catalogText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"));
        var scopesText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json"));
        var exceptionsText = File.ReadAllText(RepoTree.RequireFile("eng/conventions/exceptions.json"));

        foreach (var id in new[] { "BFI029", "BFI030", "BFI031", "BFI036" })
        {
            await Assert.That(catalogText.Contains($"\"{id}\"", StringComparison.Ordinal)).IsTrue()
                .Because($"Check 22.5: BfiCatalog.cs must define {id}");
            await Assert.That(scopesText.Contains($"\"{id}\"", StringComparison.Ordinal)).IsTrue()
                .Because($"Check 22.5: scopes.json must activate {id}");
        }

        await Assert.That(catalogText.Contains("\"U-22\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 22.5: BfiCatalog.cs must bind U-22 rules to U-22");
        await Assert.That(exceptionsText.Contains("\"exceptions\": []", StringComparison.Ordinal)).IsTrue()
            .Because("Check 22.5: eng/conventions/exceptions.json must remain empty");
    }

    /// <summary>
    /// Check 23.1 (U-23): <c>BFI032</c> and <c>BFT009</c> are registered against <c>U-23</c>,
    /// activated across Rings 1–3, and no <c>[Obsolete]</c> or <c>@deprecated</c> symbol exists.
    /// </summary>
    [Test]
    public async Task Check23_1_CleanBreakAnalyzersRegisteredAndZeroObsoleteOrDeprecated()
    {
        var catalogText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"));
        var scopesText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json"));
        var tsRulesText = File.ReadAllText(RepoTree.RequireFile("tools/conventions/bifrost-ts-rules.mjs"));
        var exceptionsText = File.ReadAllText(RepoTree.RequireFile("eng/conventions/exceptions.json"));

        await Assert.That(catalogText.Contains("\"BFI032\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.1: BfiCatalog.cs must define BFI032");
        await Assert.That(catalogText.Contains("\"U-23\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.1: BfiCatalog.cs must bind U-23 rules to U-23");
        await Assert.That(scopesText.Contains("\"BFI032\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.1: scopes.json must activate BFI032");
        await Assert.That(tsRulesText.Contains("\"BFT009\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.1: bifrost-ts-rules.mjs must register BFT009");
        await Assert.That(exceptionsText.Contains("\"exceptions\": []", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.1: eng/conventions/exceptions.json must remain empty");

        var csFiles = RepoTree.Files(["src", "tests", "eng"], "*.cs");
        var obsoleteHits = RepoTree.Grep(csFiles, new Regex(@"^\s*\[(?:System\.)?Obsolete(?:Attribute)?\b", RegexOptions.CultureInvariant))
            .Where(hit => !hit.Path.Equals("tests/Bifrost.Analyzers.Tests/CleanBreakRuleTests.cs", StringComparison.Ordinal))
            .ToList();
        await AssertNoHits("23.1", "no C# declaration may carry [Obsolete]; delete superseded APIs as clean breaks", obsoleteHits);
    }

    /// <summary>
    /// Check 23.2 (U-23): wire and platform contracts do not retain orphaned <c>LegacyWork*</c>,
    /// superseded <c>JobAttemptHistoryV1</c>, <c>ActionPropertyReferenceV2</c>, or <c>StepRuntime</c>.
    /// </summary>
    [Test]
    public async Task Check23_2_SingleGenerationWireAndPlatformContracts()
    {
        var tspFiles = RepoTree.Files(["contracts", "src/Bifrost.Platform.Contracts"], "*.tsp");
        await Assert.That(tspFiles).IsNotEmpty()
            .Because("Check 23.2: TypeSpec contract sources must exist");

        var hits = RepoTree.Grep(
                tspFiles,
                new Regex(@"\b(?:LegacyWork\w+|JobAttemptHistoryV1|JobAttemptEventV1|JobAttemptEventKindV1|ActionPropertyReferenceV2|StepRuntime)\b", RegexOptions.CultureInvariant))
            .Where(hit => !IsCommentLine(hit.Text))
            .ToList();

        await AssertNoHits(
            "23.2",
            "TypeSpec contracts must keep one live generation per contract stem without orphaned LegacyWork* or forward-compat StepRuntime slots",
            hits);
    }

    /// <summary>
    /// Check 23.3 (U-23): binary envelopes, expression evaluation, and sleep serialization contain
    /// no legacy JSON sniffing (<c>IsLegacyJsonStart</c>), duplicate expression fallbacks (<c>ApplyExpressionLegacy</c>),
    /// or dummy <c>TimeSpan.Zero</c> sleep duration emissions.
    /// </summary>
    [Test]
    public async Task Check23_3_NoLegacyCodecOrSleepUntilDummyFallbacks()
    {
        var codecFile = RepoTree.RequireFile("src/Shared/Compression/VersionedBlobCodec.cs");
        var objectSetFile = RepoTree.RequireFile("src/Bifrost.Ontology/ObjectSets/InMemoryObjectSetProvider.cs");
        var writerFile = RepoTree.RequireFile("src/Bifrost/Services/Compilation/PortableServiceWriter.cs");

        var hits = RepoTree.Grep(
                [codecFile, objectSetFile, writerFile],
                new Regex(@"\b(?:IsLegacyJsonStart|ApplyExpressionLegacy)\b|WriteDurationLiteral\(json,\s*TimeSpan\.Zero\)", RegexOptions.CultureInvariant))
            .Where(hit => !IsCommentLine(hit.Text))
            .ToList();

        await AssertNoHits(
            "23.3",
            "Remove legacy JSON format sniffing, duplicate legacy expression evaluators, and dummy TimeSpan.Zero sleep durations",
            hits);
    }

    /// <summary>
    /// Check 23.4 (U-23): <c>BFI033</c> is registered against <c>U-23</c> and enrolled across all Ring 1
    /// product assemblies, <c>PG017</c> enforces SQL function reachability, and every <c>internal</c>
    /// method in <c>src/Shared/</c> has at least one caller in <c>src/</c> (or <c>[TestSeam]</c>).
    /// </summary>
    [Test]
    public async Task Check23_4_LiveProductionWiringEnrolledAndSharedHelpersWired()
    {
        var catalogText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"));
        var scopesText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json"));
        var pgGatesText = File.ReadAllText(RepoTree.RequireFile("tests/Bifrost.Architecture.Tests/PlPgSqlProtocolChecksTests.ConservationGates.cs"));

        await Assert.That(catalogText.Contains("\"BFI033\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.4: BfiCatalog.cs must define BFI033");
        await Assert.That(scopesText.Contains("\"BFI033\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.4: scopes.json must activate BFI033 across Ring 1");
        await Assert.That(pgGatesText.Contains("Pg017_AllActiveSchemaFunctions_AreReachableFromProductionCodeOrTriggers_WithBrokenControl", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.4: PlPgSqlProtocolChecksTests must enforce PG017");

        var sharedFiles = RepoTree.Files("src/Shared", "*.cs").ToList();
        var candidates = CollectSharedMethodCandidates(sharedFiles);
        var wordCounts = CountIdentifiersAcrossSrc(candidates);
        var unwiredShared = FindUnwiredSharedInternalMethods(sharedFiles, wordCounts);
        await Assert.That(unwiredShared).IsEmpty()
            .Because("Check 23.4: every internal method in src/Shared/ must have a live caller in src/ or a read-only [TestSeam]:\n" + string.Join("\n", unwiredShared));
    }

    /// <summary>
    /// Check 23.5 (U-23): <c>BFI034</c> is registered against <c>U-23</c> and enrolled across all Ring 1
    /// product assemblies, and <c>DefaultConfigurationParityTests</c> enforces out-of-the-box runtime
    /// defaults and benchmark configuration parity.
    /// </summary>
    [Test]
    public async Task Check23_5_OptimalDefaultsAndBenchmarkParityEnrolled()
    {
        var catalogText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"));
        var scopesText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json"));
        var parityTestsText = File.ReadAllText(RepoTree.RequireFile("tests/Bifrost.Architecture.Tests/DefaultConfigurationParityTests.cs"));

        await Assert.That(catalogText.Contains("\"BFI034\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.5: BfiCatalog.cs must define BFI034");
        await Assert.That(scopesText.Contains("\"BFI034\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.5: scopes.json must activate BFI034 across Ring 1");
        await Assert.That(parityTestsText.Contains("DefaultConstructedOptions_SatisfyOptimalRuntimeInvariants", StringComparison.Ordinal)).IsTrue()
            .Because("Check 23.5: DefaultConfigurationParityTests must verify zero-config runtime option defaults");
    }

    /// <summary>
    /// Checks 24.1–24.6 (U-24): <c>BFI035</c> is bound to <c>U-24</c> and enrolled across Rings 2–3,
    /// <c>BFI013</c> bans raw <c>WebApplication.StopAsync</c>, dynamic coverage settings exclude static
    /// rewriting, and the architecture and pipeline verification-cost test suites are present.
    /// </summary>
    [Test]
    public async Task Check24_BoundedVerificationCostAndAmortizedCiEnrolled()
    {
        var catalogText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/BfiCatalog.cs"));
        var scopesText = File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json"));
        var coverageSettingsText = File.ReadAllText(RepoTree.RequireFile("scripts/ci/coverage-settings.xml"));
        var pipelineTestsText = File.ReadAllText(RepoTree.RequireFile("scripts/ci/test_local_pipeline.py"));

        await Assert.That(catalogText.Contains("\"U-24\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 24: BfiCatalog.cs must bind BFI035 to U-24");
        await Assert.That(catalogText.Contains("\"BFI035\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 24: BfiCatalog.cs must define BFI035");
        await Assert.That(scopesText.Contains("\"BFI035\"", StringComparison.Ordinal)).IsTrue()
            .Because("Check 24: scopes.json must activate BFI035 across Rings 2 and 3");
        await Assert.That(coverageSettingsText.Contains("<EnableStaticManagedInstrumentation>False</EnableStaticManagedInstrumentation>", StringComparison.Ordinal)).IsTrue()
            .Because("Check 24.6: coverage-settings.xml must disable static Mono.Cecil rewriting");
        await Assert.That(pipelineTestsText.Contains("class PipelineCostGuardTests", StringComparison.Ordinal)).IsTrue()
            .Because("Check 24.5: scripts/ci/test_local_pipeline.py must define PipelineCostGuardTests");
    }

    private static readonly Regex SharedInternalMethodPattern = new(
        @"^[ \t]*internal\s+(?:static\s+|async\s+|sealed\s+|override\s+|virtual\s+|unsafe\s+|readonly\s+|new\s+|partial\s+)*(?:[A-Za-z0-9_<>,.?\[\]() ]+?)\s+(?<name>[A-Za-z_][A-Za-z0-9_]*)\s*(?:<[A-Za-z0-9_,\s]+>)?\s*\(",
        RegexOptions.CultureInvariant | RegexOptions.Multiline);

    private static readonly Regex SharedTypeDeclPattern = new(
        @"\b(?:class|record|struct|interface|delegate|enum)\s+(?<name>[A-Za-z_][A-Za-z0-9_]*)",
        RegexOptions.CultureInvariant);

    private static readonly HashSet<string> SkippedSharedMethodNames = new(StringComparer.Ordinal)
    {
        "if",
        "for",
        "foreach",
        "while",
        "switch",
        "catch",
        "using",
        "lock",
        "return",
        "new",
        "nameof",
        "typeof",
        "sizeof",
        "Dispose",
        "DisposeAsync",
        "GetEnumerator",
        "MoveNext",
        "MoveNextAsync",
        "Deconstruct",
        "ToString",
        "Equals",
        "GetHashCode",
    };

    private static HashSet<string> CollectSharedMethodCandidates(IEnumerable<string> sharedFiles)
    {
        var candidates = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in sharedFiles)
        {
            CollectSharedMethodCandidatesInFile(File.ReadAllText(file), candidates);
        }

        return candidates;
    }

    private static void CollectSharedMethodCandidatesInFile(string text, HashSet<string> candidates)
    {
        foreach (Match match in SharedInternalMethodPattern.Matches(text))
        {
            string name = match.Groups["name"].Value;
            if (!SkippedSharedMethodNames.Contains(name))
            {
                candidates.Add(name);
            }
        }
    }

    private static Dictionary<string, int> CountIdentifiersAcrossSrc(HashSet<string> candidates)
    {
        var counts = new Dictionary<string, int>(candidates.Count, StringComparer.Ordinal);
        foreach (string name in candidates)
        {
            counts[name] = 0;
        }

        var lookup = counts.GetAlternateLookup<ReadOnlySpan<char>>();
        foreach (var file in RepoTree.Files("src", "*.cs"))
        {
            AddIdentifierCounts(File.ReadAllText(file).AsSpan(), lookup);
        }

        return counts;
    }

    private static void AddIdentifierCounts(
        ReadOnlySpan<char> text,
        Dictionary<string, int>.AlternateLookup<ReadOnlySpan<char>> counts)
    {
        int index = 0;
        while (index < text.Length)
        {
            if (!IsIdentifierStart(text[index]))
            {
                index++;
                continue;
            }

            int start = index++;
            index = AdvanceIdentifierEnd(text, index);
            ReadOnlySpan<char> word = text[start..index];
            if (counts.TryGetValue(word, out int current))
            {
                counts[word] = current + 1;
            }
        }
    }

    private static int AdvanceIdentifierEnd(ReadOnlySpan<char> text, int index)
    {
        while (index < text.Length && IsIdentifierPart(text[index]))
        {
            index++;
        }

        return index;
    }

    private static bool IsIdentifierStart(char ch) =>
        (uint)(ch - 'A') <= ('Z' - 'A') || (uint)(ch - 'a') <= ('z' - 'a') || ch == '_';

    private static bool IsIdentifierPart(char ch) =>
        IsIdentifierStart(ch) || (uint)(ch - '0') <= ('9' - '0');

    private static List<string> FindUnwiredSharedInternalMethods(
        IEnumerable<string> sharedFiles,
        Dictionary<string, int> wordCounts)
    {
        var unwired = new List<string>();
        foreach (var file in sharedFiles)
        {
            CollectUnwiredSharedMethodsInFile(file, wordCounts, unwired);
        }

        return unwired;
    }

    private static void CollectUnwiredSharedMethodsInFile(
        string file,
        Dictionary<string, int> wordCounts,
        List<string> unwired)
    {
        string text = File.ReadAllText(file);
        var declaredTypes = CollectDeclaredTypeNames(text);
        foreach (Match match in SharedInternalMethodPattern.Matches(text))
        {
            if (IsUnwiredSharedMethodMatch(text, match, declaredTypes, wordCounts, out string name))
            {
                unwired.Add($"{RepoTree.Relative(file)}: internal method '{name}' has zero callers in src/.");
            }
        }
    }

    private static HashSet<string> CollectDeclaredTypeNames(string text)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (Match match in SharedTypeDeclPattern.Matches(text))
        {
            set.Add(match.Groups["name"].Value);
        }

        return set;
    }

    private static bool IsUnwiredSharedMethodMatch(
        string text,
        Match match,
        HashSet<string> declaredTypes,
        Dictionary<string, int> wordCounts,
        out string name)
    {
        name = match.Groups["name"].Value;
        if (SkippedSharedMethodNames.Contains(name)
            || declaredTypes.Contains(name)
            || SharedTypeDeclPattern.IsMatch(match.Value))
        {
            return false;
        }

        int prefixStart = Math.Max(0, match.Index - 240);
        string prefix = text.Substring(prefixStart, match.Index - prefixStart);
        return !prefix.Contains("TestSeam", StringComparison.Ordinal)
            && wordCounts.GetValueOrDefault(name) <= 1;
    }

    private static bool IsCommentLine(string line)
    {
        var trimmed = line.TrimStart();
        return trimmed.StartsWith("//", StringComparison.Ordinal) || trimmed.StartsWith('*');
    }

    private static async Task<IReadOnlyList<string>> StateFilesAsync()
    {
        var files = RepoTree.Files(StateDirectories, "*.cs");
        var stateFiles = RepoTree.WhereContent(files, ImplementsWorkflowState);
        await Assert.That(stateFiles).IsNotEmpty()
            .Because("Check 7.x: no file under src/Bifrost or samples mentions ': IWorkflowState'; the check has lost its subject");
        return stateFiles;
    }

    private static async Task AssertNoHits(string checkId, string expectation, IReadOnlyList<Hit> hits)
    {
        await Assert.That(hits).IsEmpty()
            .Because($"Check {checkId}: {expectation}. Offending lines:\n{RepoTree.Format(hits)}");
    }
}
