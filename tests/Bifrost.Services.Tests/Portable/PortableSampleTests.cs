using System.Collections.Immutable;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Execution.Continuation;
using Bifrost.Contracts;
using Bifrost.Execution.Portable;
using Bifrost.PrAssurance;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Services.Tests.Portable;

/// <summary>
/// The samples that opt in to portable workflows (task 2.10, DR-6). Each converted sample has a golden format 4 document
/// that its build must write again, byte for byte, and the functions of that document give the results of its C# bindings.
/// Each sample that is not converted is listed here with its reason, and the test fails when a list is stale.
/// </summary>
public sealed class PortableSampleTests
{
    /// <summary>The samples that opt in with <c>Portable = true</c>, by the name of their assembly.</summary>
    private static readonly string[] Converted =
    [
        "Bifrost.ManagedWork",
        "Bifrost.PrAssurance",
        "Bifrost.RelaxedDispatch",
        "ContentPipeline",
        "MultiModelRouter",
        "OrderExport",
    ];

    /// <summary>The samples that keep their present format, by the name of their directory, each with its reason.</summary>
    private static readonly Dictionary<string, string> NotConverted = new(StringComparer.Ordinal)
    {
        ["AgenticCoder"] =
            "The bindings 'coder.needs-refinement', 'coder.mark-rejected' and 'coder.mark-approved' read a member of a nested record "
            + "with a null-conditional access and update it with a nested 'with'. The portable language has no form for them.",
        ["Bifrost.AgentFramework"] =
            "The binding 'escalation.build-turn' calls a static factory, and the reducers read the members of an agent outcome that no pinned schema holds.",
        ["Bifrost.EntityFrameworkCore"] =
            "The binding 'document-id' formats an integer with a culture. The portable language has no number formatting.",
        ["Bifrost.RuntimeParity"] =
            "The schedule 'daily-report' starts one hour after the installation. A document has no installation anchor, so it cannot write that instant. "
            + "The generator reports it as AGWF054 for a catalog that opts in.",
        ["Bifrost.SleepAndSignals"] =
            "The binding 'invoice.select-cooldown' computes a duration from data with TimeSpan.FromDays. A portable duration is a literal or a state member.",
    };

    /// <summary>The golden documents, by sample.</summary>
    private static JsonElement Golden()
    {
        using var stream = typeof(PortableSampleTests).Assembly.GetManifestResourceStream("portable:sample-documents.json")!;
        return JsonDocument.Parse(stream).RootElement.Clone();
    }

    private sealed record Built(string Document, CompiledService? Legacy, IContinuationBindings? Adapter);

    private static Built Build(string assemblyName)
    {
        var assembly = System.Reflection.Assembly.Load(assemblyName);
        var holder = assembly.GetTypes().Single(type => type.Name.EndsWith("PortableExpressions", StringComparison.Ordinal));
        var document = (string)holder.GetProperty("Document", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
        var all = BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;
        var catalog = assembly.GetTypes().FirstOrDefault(type => type.GetProperty("CompiledService", all) is not null);
        var legacy = (CompiledService?)catalog?.GetProperty("CompiledService", all)!.GetValue(null);
        var options = new JsonSerializerOptions(JsonSerializerOptions.Web);
        options.Converters.Add(new PortableInstantConverter());
        options.Converters.Add(new PortableDurationConverter());
        var adapterType = catalog is null ? null : assembly.GetType(catalog.FullName + "ContinuationBindings");
        return new(document, legacy, adapterType is null ? null : (IContinuationBindings)Activator.CreateInstance(adapterType, options)!);
    }

    /// <summary>A converted sample writes its golden document again. A change of the document is a new digest, so it changes the golden file.</summary>
    [Test]
    public async Task EachConvertedSampleWritesItsGoldenDocument()
    {
        var actual = new JsonObject();
        foreach (var name in Converted)
        {
            var built = Build(name);
            actual[name] = new JsonObject
            {
                ["digest"] = PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(built.Document)),
                ["document"] = JsonNode.Parse(built.Document),
            };
        }

        if (Environment.GetEnvironmentVariable("BIFROST_GOLDEN_OUT") is { Length: > 0 } output)
        {
            File.WriteAllText(output, actual.ToJsonString(new JsonSerializerOptions { WriteIndented = true }) + "\n");
        }

        var golden = Golden();
        await Assert.That(golden.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal)).IsEquivalentTo(Converted.Order(StringComparer.Ordinal));
        foreach (var name in Converted)
        {
            var built = Build(name);
            var expected = golden.GetProperty(name);
            await Assert.That(PortableDifferential.Canonical(JsonSerializer.SerializeToElement(actual[name]))).IsEqualTo(PortableDifferential.Canonical(expected)).Because(name);
            await Assert.That(expected.GetProperty("digest").GetString()).IsEqualTo(PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(built.Document)));
        }
    }

    /// <summary>Each document is a valid format 4 program, and its functions give the results of the C# bindings of the sample.</summary>
    [Test]
    [MethodDataSource(nameof(ConvertedNames))]
    public async Task TheDocumentOfAConvertedSampleCompilesAndGivesTheResultsOfItsBindings(string name)
    {
        var built = Build(name);
        var compiled = ServiceCompiler.CompileJson(built.Document);
        await Assert.That(compiled.Diagnostics).IsEmpty();
        await Assert.That(compiled.Service!.Graph.FormatVersion).IsEqualTo(4);
        if (built.Adapter is null)
        {
            await Assert.That(PortableDifferential.Evaluate(name, compiled.Service)).IsEmpty();
            return;
        }

        var outcome = PortableDifferential.Compare(name, built.Legacy!.Graph, built.Adapter, compiled.Service);
        await Assert.That(outcome.Differences).IsEmpty();
    }

    /// <summary>Both implementations must produce the same evidence, and the terminal codec must refuse forged authority.</summary>
    [Test]
    public async Task AssuranceProjectionsRequireTheWinningGrantAndVerifiedArtifact()
    {
        var sample = Build("Bifrost.PrAssurance");
        var program = ServiceCompiler.CompileJson(sample.Document).Service!;
        var functions = new PortableFunctions(program);
        var snapshot = new ReviewSnapshot("tenant", 12, "owner/repo", 7, "head", "base", "policy", 1);
        var artifact = new ArtifactRefV1(1, "patch", new string('a', 64), "application/json", 42);
        var instant = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var apply = new TerminalApproval(Guid.NewGuid(), "approve-patch", "assurance.repair.apply",
            Guid.NewGuid(), "Approved", "reviewer", instant);
        var receipt = new CompletionReceipt(Guid.NewGuid(), Guid.NewGuid(), snapshot.Tenant, "scope", 1,
            new("repair-finding", 1), program.Digest, "activation", "publication-authorized", 3, apply, null, null, null, null);
        var state = JsonSerializer.SerializeToElement(new
        {
            snapshot,
            summary = "patch",
            deadline = "2027-01-15T08:00:00.000Z",
            operation = "repair.test",
            candidate = new { artifact },
        }, JsonSerializerOptions.Web);

        BindingReference Projection(CompiledService service, string end) => service.Graph.Workflows
            .SelectMany(flow => flow.Nodes).Single(node => node.Key == end).Emit!.Projection;

        JsonElement Project(string end, JsonElement input, TerminalApproval? decision) =>
            functions.Invoke(Projection(program, end), [input, PortableInputs.Receipt(receipt with { End = end, Approval = decision })]);

        var expected = sample.Adapter!.Invoke(Projection(sample.Legacy!, receipt.End), [state, PortableInputs.Receipt(receipt)]);
        var actual = Project(receipt.End, state, apply);
        await Assert.That(PortableDifferential.Canonical(actual)).IsEqualTo(PortableDifferential.Canonical(expected));
        await Assert.That(actual.Deserialize<PatchAuthorized>(JsonSerializerOptions.Web))
            .IsEqualTo(new PatchAuthorized(receipt.EmissionId, snapshot, artifact, apply));

        foreach (var invalid in new TerminalApproval?[]
        {
            null,
            apply with { Actor = null },
            apply with { Grant = "assurance.repair.spend" },
            apply with { Node = "authorize-repair" },
            apply with { Outcome = "Rejected" },
        })
        {
            var denied = Project(receipt.End, state, invalid);
            await Assert.That(() => denied.Deserialize<PatchAuthorized>(JsonSerializerOptions.Web)).Throws<JsonException>();
        }

        var empty = JsonSerializer.SerializeToElement(new { snapshot }, JsonSerializerOptions.Web);
        var missing = Project(receipt.End, empty, apply);
        await Assert.That(() => missing.Deserialize<PatchAuthorized>(JsonSerializerOptions.Web)).Throws<JsonException>();
        var unverified = Project("done", empty, null);
        await Assert.That(() => unverified.Deserialize<ReviewAssessed>(JsonSerializerOptions.Web)).Throws<JsonException>();
        var approved = Project("closed-without-change", state, apply);
        await Assert.That(() => approved.Deserialize<RepairClosed>(JsonSerializerOptions.Web)).Throws<JsonException>();
        foreach (var outcome in new[] { "Rejected", "TimedOut" })
        {
            var closed = Project("closed-without-change", state, apply with { Outcome = outcome });
            await Assert.That(closed.Deserialize<RepairClosed>(JsonSerializerOptions.Web)!.Decision!.Outcome).IsEqualTo(outcome);
        }
    }

    /// <summary>Every sample that declares a service is converted or listed with its reason. A list entry that is stale fails.</summary>
    [Test]
    public async Task EachSampleIsConvertedOrListedWithItsReason()
    {
        var root = AppContext.BaseDirectory;
        while (!File.Exists(Path.Combine(root, "bifrost.slnx")))
        {
            root = Path.GetDirectoryName(root) ?? throw new InvalidOperationException("The repository root was not found.");
        }

        var declared = new Dictionary<string, bool>(StringComparer.Ordinal);
        foreach (var directory in Directory.EnumerateDirectories(Path.Combine(root, "samples")))
        {
            var sources = Directory.EnumerateFiles(directory, "*.cs", SearchOption.AllDirectories)
                .Where(path => !path.Contains(Path.DirectorySeparatorChar + "obj" + Path.DirectorySeparatorChar, StringComparison.Ordinal))
                .Select(File.ReadAllText).ToArray();
            var catalogs = sources.SelectMany(text => System.Text.RegularExpressions.Regex.Matches(text, @"^\[Service\([^\]\r\n]*\)\]", System.Text.RegularExpressions.RegexOptions.Multiline).Select(m => m.Value)).ToArray();
            if (catalogs.Length > 0)
            {
                declared[Path.GetFileName(directory)] = catalogs.Length > 0 && catalogs.All(text => text.Contains("Portable = true", StringComparison.Ordinal));
            }
        }

        foreach (var (sample, portable) in declared)
        {
            await Assert.That(portable == Converted.Contains(sample)).IsTrue().Because(sample);
            await Assert.That(portable || NotConverted.ContainsKey(sample)).IsTrue().Because(sample + " is neither converted nor listed");
        }

        await Assert.That(NotConverted.Keys.Except(declared.Where(pair => !pair.Value).Select(pair => pair.Key))).IsEmpty();
        await Assert.That(NotConverted.Values.All(reason => reason.Length > 20)).IsTrue();
    }

    /// <summary>The names of the converted samples, for the data source.</summary>
    public static IEnumerable<Func<string>> ConvertedNames() => Converted.Select<string, Func<string>>(name => () => name);
}
