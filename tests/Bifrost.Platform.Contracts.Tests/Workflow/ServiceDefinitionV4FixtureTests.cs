// =============================================================================
// <copyright file="ServiceDefinitionV4FixtureTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Workflow;

/// <summary>
/// The published fixtures of the format 4 contract (DR-1, DR-2, DR-3). They are
/// one file, <c>cases.json</c>: a JSON array with one entry for each document.
/// An entry states its name, its verdict (<c>valid</c>), its schema verdict
/// (<c>schemaValid</c>), its position metadata, the document, the RFC 8785
/// text of the document and the SHA-256 of that text. A wrong-type entry also
/// states the <c>error</c> that the type checker reports: its id and its path.
/// Each function position has a valid and a wrong-type document. A wrong-type
/// document is valid by schema, so only the type checker refuses it. The three
/// arms (JSON Schema, Zod and C#) give the schema verdict, the reference type
/// checker gives the type verdict, each digest is true, and both archives ship
/// the file.
/// </summary>
/// <remarks>
/// The TypeScript SDK checks the same stated bytes and digests with its own
/// canonicalizer, and <c>contracts/sdk/test/fixtures/canonical/oracle.py</c>
/// wrote them. This class checks them with a third, small canonicalizer for
/// the integer-only program profile.
/// </remarks>
[Property("Category", "WorkflowIr")]
[NotInParallel("tsp-compile")]
public sealed partial class ServiceDefinitionV4FixtureTests
{
    private const string FixtureFolder = "service-definition-v4";

    private const string FixtureFile = "cases.json";

    /// <summary>The position of the cases that test the header of the root, not an expression.</summary>
    private const string HeaderPosition = "Header";

    /// <summary>The position of the cases that pin the limits of the string forms of instants, durations and decimals.</summary>
    private const string ValueFormPosition = "Value form";

    /// <summary>The rows of the DR-3 position table, by name.</summary>
    private static readonly string[] Positions =
    [
        "Step",
        "Branch case, loop guard",
        "Sleep",
        "Dispatch request, operation key, deadline",
        "Outcome reducer",
        "Signal reducer, signal timeout",
        "Approval",
        "Subworkflow input, completion",
        "First-child selection",
        "Join merge",
        "Compensation reducer and dispatch",
        "Terminal emission",
        "Pool tenant and fairness selectors",
        "Schedule input",
        "Schema adapter",
        "Run migration",
    ];

    /// <summary>The members that each entry must have. A reader in the runtime tests reads the first five.</summary>
    private static readonly string[] RequiredMembers =
        ["name", "valid", "schemaValid", "document", "canonical", "digest", "case", "position", "pointer", "inputs", "result", "root"];

    /// <summary>
    /// The declared shape of each result that the fixtures name: a scalar, a
    /// closed model of the expression family, or the slots of format 4 that
    /// pin its schema.
    /// </summary>
    private static readonly Dictionary<string, string[]> ResultShapes = new(StringComparer.Ordinal)
    {
        ["state"] = ["ServiceWorkflowV4.stateSchema"],
        ["child state"] = ["ServiceWorkflowV4.stateSchema"],
        ["boolean"] = [],
        ["duration"] = [],
        ["string"] = [],
        ["instant"] = [],
        ["none"] = [],
        ["request"] = ["ServiceJobV4.inputSchema"],
        ["job input or state"] = ["ServiceJobV4.inputSchema", "ServiceWorkflowV4.stateSchema"],
        ["message"] = ["WorkflowEmissionV4.messageSchema"],
        ["payload"] = ["ServiceSchemaAdapterV4.target"],
        ["child selection"] = ["PortableChildSelectionV1"],
    };

    /// <summary>The slots of format 4 that pin the schema of each input that carries application data.</summary>
    private static readonly Dictionary<string, string[]> ApplicationInputSlots = new(StringComparer.Ordinal)
    {
        ["state"] = ["ServiceWorkflowV4.stateSchema"],
        ["result"] = ["ServiceJobV4.resultSchema"],
        ["payload"] = ["WorkflowSignalDefinitionV4.payloadSchema", "ServiceSchemaAdapterV4.source"],
        ["input"] = ["ServicePoolRoutingV4.inputSchema"],
    };

    private static string FixtureDir => Path.Combine(RepoLayout.ContractsProjectDir, "fixtures", FixtureFolder);

    /// <summary>
    /// The directory holds only <c>cases.json</c>. Every position of the table
    /// has a case with a valid and a wrong-type document, every entry has the
    /// required members and a unique name, and the gap check reports a
    /// position without a case, a case without its wrong-type document, an
    /// unknown position, a missing member and a repeated name.
    /// </summary>
    [Test]
    public async Task EveryPosition_HasAValidAndAWrongTypeDocument()
    {
        await Assert.That(Directory.EnumerateFiles(FixtureDir, "*", SearchOption.AllDirectories).Select(path => Path.GetFileName(path)).ToArray())
            .IsEquivalentTo(new[] { FixtureFile });

        var entries = ReadEntries();
        await Assert.That(Gaps(entries)).IsEmpty();

        var withoutPosition = Clone(entries);
        foreach (var node in withoutPosition.Where(e => (string?)e!["position"] == "Join merge").ToArray())
        {
            withoutPosition.Remove(node);
        }

        await Assert.That(Gaps(withoutPosition)).Contains("no case with a valid and a wrong-type document for the position 'Join merge'");

        var withoutInvalid = Clone(entries);
        foreach (var node in withoutInvalid.Where(e => (string?)e!["position"] == "Step" && !(bool)e!["valid"]!).ToArray())
        {
            withoutInvalid.Remove(node);
        }

        await Assert.That(Gaps(withoutInvalid)).Contains("no case with a valid and a wrong-type document for the position 'Step'");

        var foreign = Clone(entries);
        foreign[0]!["position"] = "Multiplication";
        await Assert.That(Gaps(foreign)).IsNotEmpty();

        var missingMember = Clone(entries);
        missingMember[0]!.AsObject().Remove("canonical");
        await Assert.That(Gaps(missingMember)).IsNotEmpty();

        var repeated = Clone(entries);
        repeated[1]!["name"] = (string)repeated[0]!["name"]!;
        await Assert.That(Gaps(repeated)).IsNotEmpty();

        var shapeError = Clone(entries);
        shapeError.First(e => (string?)e!["name"] == "step-expression/wrong-type")!["schemaValid"] = false;
        await Assert.That(Gaps(shapeError)).Contains("step-expression/wrong-type: a wrong-type document is valid by schema and states its error");

        var noError = Clone(entries);
        noError.First(e => (string?)e!["name"] == "join-merge/wrong-type")!.AsObject().Remove("error");
        await Assert.That(Gaps(noError)).Contains("join-merge/wrong-type: a wrong-type document is valid by schema and states its error");
    }

    /// <summary>
    /// A wrong-type document equals the valid document of its case except at
    /// the pointer of the case, and the value there differs.
    /// </summary>
    [Test]
    public async Task WrongTypeDocument_DiffersFromTheValidOneOnlyAtThePointer()
    {
        var pairs = 0;
        foreach (var group in ReadEntries().GroupBy(e => (string)e!["case"]!))
        {
            var valid = group.SingleOrDefault(e => (bool)e!["valid"]!);
            var invalid = group.SingleOrDefault(e => !(bool)e!["valid"]!);
            if (valid is null || invalid is null)
            {
                continue;
            }

            pairs++;
            var pointer = (string)invalid["pointer"]!;
            await Assert.That((string)valid["pointer"]!).IsEqualTo(pointer).Because($"{group.Key}: one pointer for the case.");

            var validDocument = valid["document"]!.DeepClone();
            var invalidDocument = invalid["document"]!;
            var slot = Resolve(invalidDocument, pointer);
            await Assert.That(JsonNode.DeepEquals(slot, Resolve(validDocument, pointer))).IsFalse().Because($"{group.Key}: the slot changes.");

            Replace(validDocument, pointer, slot?.DeepClone());
            await Assert.That(JsonNode.DeepEquals(validDocument, invalidDocument)).IsTrue().Because($"{group.Key}: nothing else changes.");
        }

        await Assert.That(pairs).IsGreaterThanOrEqualTo(Positions.Length);
    }

    /// <summary>
    /// Each entry states the RFC 8785 text of its document and the SHA-256 of
    /// that text. A changed document, a changed text and a changed digest each
    /// fail the check.
    /// </summary>
    [Test]
    public async Task EveryEntry_StatesTheCanonicalBytesAndTheDigestOfItsDocument()
    {
        var entries = ReadEntries();
        foreach (var entry in entries)
        {
            await Assert.That(CanonicalFault(entry!)).IsNull();
        }

        var changedDocument = entries[0]!.DeepClone();
        changedDocument["document"]!["serviceKey"] = "other";
        await Assert.That(CanonicalFault(changedDocument)).IsNotNull();

        var changedText = entries[0]!.DeepClone();
        changedText["canonical"] = ((string)changedText["canonical"]!).Replace("\"formatVersion\":4", "\"formatVersion\": 4", StringComparison.Ordinal);
        await Assert.That(CanonicalFault(changedText)).IsNotNull();

        var changedDigest = entries[0]!.DeepClone();
        changedDigest["digest"] = new string('0', 64);
        await Assert.That(CanonicalFault(changedDigest)).IsNotNull();
    }

    /// <summary>
    /// Each digest inside a document is true: a pinned schema states the
    /// SHA-256 of the RFC 8785 bytes of its shape, a schema reference states
    /// the digest of the schema with that id, and a run migration names the
    /// digest of a fixture program that declares its source workflow. A digest
    /// that no rule covers fails, and so does each broken copy.
    /// </summary>
    [Test]
    public async Task EveryDigestInsideADocument_IsTrue()
    {
        var entries = ReadEntries();
        await Assert.That(InnerDigestFaults(entries)).IsEmpty();

        var wrongSchema = Clone(entries);
        wrongSchema.First(e => (string)e!["root"]! == "ServiceDefinitionV4")!["document"]!["schemas"]![0]!["digest"] =
            "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c";
        await Assert.That(InnerDigestFaults(wrongSchema)).IsNotEmpty();

        var wrongReference = Clone(entries);
        wrongReference.First(e => (string)e!["root"]! == "ServiceSchemaAdapterV4")!["document"]!["target"]!["digest"] = new string('0', 64);
        await Assert.That(InnerDigestFaults(wrongReference)).IsNotEmpty();

        var wrongSource = Clone(entries);
        var migrated = wrongSource.First(e => (string)e!["case"]! == "run-migration")!["document"]!;
        migrated["workflows"]![1]!["migrations"]![0]!["source"]!["graphDigest"] = new string('0', 64);
        await Assert.That(InnerDigestFaults(wrongSource)).IsNotEmpty();
    }

    /// <summary>
    /// JSON Schema, the emitted Zod module and the generated C# records give
    /// the schema verdict of each entry. They accept each document that is
    /// valid by schema, which includes each wrong-type document, and refuse
    /// each header document that is not. The C# records do not check string
    /// patterns, so a value-form document is refused by JSON Schema and Zod
    /// here, and its pattern by .NET in
    /// <see cref="ValueForms_HaveOneReadingInEveryRuntime"/>.
    /// </summary>
    [Test]
    public async Task ThreeArms_GiveTheSchemaVerdictOfTheFixture()
    {
        var build = await Cli.RunAsync("npm", "run build:package", RepoLayout.ContractsProjectDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);

        const string script = """
            import fs from "node:fs";
            import path from "node:path";
            import Ajv2020 from "ajv/dist/2020.js";
            import { ServiceDefinitionV4Schema, ServiceSchemaAdapterV4Schema } from "./dist/index.js";

            const ajv = new Ajv2020({ strict: false, allErrors: true });
            for (const file of fs.readdirSync("./schemas/json-schema").filter((name) => name.endsWith(".json"))) {
              ajv.addSchema(JSON.parse(fs.readFileSync(path.join("./schemas/json-schema", file), "utf8")), file);
            }

            const roots = {
              ServiceDefinitionV4: [ajv.getSchema("ServiceDefinitionV4.json"), ServiceDefinitionV4Schema],
              ServiceSchemaAdapterV4: [ajv.getSchema("ServiceDefinitionV4.json#/$defs/ServiceSchemaAdapterV4"), ServiceSchemaAdapterV4Schema],
            };
            const at = (document, pointer) => pointer.split("/").slice(1).reduce((node, key) => node?.[key], document);
            const entries = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
            const verdicts = entries.map((entry) => {
              const [ajvSchema, zodSchema] = roots[entry.root];
              const value = at(entry.document, entry.pointer);
              const instant = typeof value === "string" && /^[0-9]{4}-/.test(value) ? value : null;
              return {
                name: entry.name,
                ajv: ajvSchema(entry.document) === true,
                zod: zodSchema.safeParse(entry.document).success,
                jsInstant: instant === null ? null : !Number.isNaN(Date.parse(instant)) && new Date(instant).toISOString() === instant,
              };
            });
            console.log("verdicts " + JSON.stringify(verdicts));
            """;

        var tempScript = Path.Combine(RepoLayout.ContractsProjectDir, $".verify-fixtures-v4-{Guid.NewGuid():N}.mjs");
        CliResult run;
        try
        {
            await File.WriteAllTextAsync(tempScript, script);
            run = await Cli.RunAsync(
                "node", $"{Path.GetFileName(tempScript)} \"{Path.Combine(FixtureDir, FixtureFile)}\"", RepoLayout.ContractsProjectDir);
        }
        finally
        {
            File.Delete(tempScript);
        }

        await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);
        var line = run.Output.Split('\n').Single(l => l.StartsWith("verdicts ", StringComparison.Ordinal));
        var verdicts = JsonNode.Parse(line["verdicts ".Length..])!.AsArray();
        var entries = ReadEntries();
        await Assert.That(verdicts.Count).IsEqualTo(entries.Count);

        for (int index = 0; index < verdicts.Count; index++)
        {
            await ProcessVerdictsAsync(verdicts, entries, index);
        }

        static async ValueTask ProcessVerdictsAsync(JsonArray verdicts, JsonArray entries, int index)
        {
            var verdict = verdicts[index];
            var entry = entries[index];
            var name = (string)entry!["name"]!;
            var schemaValid = (bool)entry["schemaValid"]!;
            await Assert.That((string)verdict!["name"]!).IsEqualTo(name);
            await Assert.That((bool)verdict["ajv"]!).IsEqualTo(schemaValid).Because($"{name}: JSON Schema gives the stated verdict.");
            await Assert.That((bool)verdict["zod"]!).IsEqualTo(schemaValid).Because($"{name}: Zod gives the stated verdict.");
            if ((string)entry["position"]! == ValueFormPosition && verdict["jsInstant"] is not null && (bool)entry["valid"]!)
            {
                await Assert.That((bool)verdict["jsInstant"]!).IsTrue().Because($"{name}: JavaScript Date reads the instant as written.");
            }

            var text = entry["document"]!.ToJsonString();
            var adapter = (string)entry["root"]! == "ServiceSchemaAdapterV4";
            if (schemaValid)
            {
                var bound = adapter
                    ? JsonSerializer.Serialize(JsonSerializer.Deserialize<ServiceSchemaAdapterV4>(text, ContractsJson.Options), ContractsJson.Options)
                    : JsonSerializer.Serialize(JsonSerializer.Deserialize<ServiceDefinitionV4>(text, ContractsJson.Options), ContractsJson.Options);
                await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(bound), entry["document"])).IsTrue()
                    .Because($"{name}: the document round-trips through the C# records.");
            }
            else if ((string)entry["position"]! == HeaderPosition)
            {
                await Assert.That(() => JsonSerializer.Deserialize<ServiceDefinitionV4>(text, ContractsJson.Options))
                    .Throws<JsonException>().Because($"{name}: C# refuses the document.");
            }
        }
    }

    /// <summary>
    /// The reference type checker gives the type verdict of each entry that is
    /// valid by schema: no fault for a valid document, and for a wrong-type
    /// document exactly the error that the entry states. The named inputs of
    /// each entry are the inputs that the contract gives its slot. A broken
    /// document and a broken error each fail the check.
    /// </summary>
    [Test]
    public async Task TypeChecker_GivesTheTypeVerdictOfTheFixture()
    {
        var entries = ReadEntries();
        var checker = Checker(entries);
        foreach (var entry in entries.Where(e => (bool)e!["schemaValid"]!))
        {
            await Assert.That(TypeFault(checker, entry!)).IsNull();
        }

        var broken = entries.First(e => (string)e!["name"]! == "first-child-select/valid")!.DeepClone();
        broken["document"]!["workflows"]![1]!["steps"]![0]!["subworkflow"]!["select"]!["members"]!.AsObject().Remove("complete");
        await Assert.That(TypeFault(checker, broken)).IsNotNull().Because("a selection without the completion flag is not a valid document.");

        var wrongPath = entries.First(e => (string)e!["name"]! == "join-merge/wrong-type")!.DeepClone();
        wrongPath["error"]!["path"] = "/workflows/1/steps/0/expression";
        await Assert.That(TypeFault(checker, wrongPath)).IsNotNull().Because("the error names the slot of the fault.");

        var wrongInputs = entries.First(e => (string)e!["name"]! == "compensation-on-success/valid")!.DeepClone();
        wrongInputs["inputs"] = new JsonArray("state", "compensation");
        await Assert.That(TypeFault(checker, wrongInputs)).IsNotNull().Because("the inputs are the inputs of the slot.");
    }

    /// <summary>
    /// Each named input of the expression language and each result of a
    /// position has one declared wire shape. <c>PortableInputShapesV1</c> has
    /// one member for each value of <c>PortableInputV1</c>. A member is a
    /// closed model of the family, an array of one, or application data whose
    /// pinned schema a slot of format 4 names. Each result of the fixtures is
    /// a scalar, a closed model or a pinned schema slot. A new input without a
    /// shape fails the check, and so does a result that nothing declares.
    /// </summary>
    [Test]
    public async Task EveryInputAndResult_HasADeclaredShape()
    {
        var expressions = JsonNode.Parse(await File.ReadAllTextAsync(SchemaPath("PortableExpressionV1.json")))!;
        var services = JsonNode.Parse(await File.ReadAllTextAsync(SchemaPath("ServiceDefinitionV4.json")))!;
        var results = ReadEntries().Select(e => (string)e!["result"]!).Distinct(StringComparer.Ordinal).ToArray();
        await Assert.That(ShapeFaults(expressions, services, results)).IsEmpty();

        var newInput = expressions.DeepClone();
        newInput["$defs"]!["PortableInputV1"]!["enum"]!.AsArray().Add("verdict");
        await Assert.That(ShapeFaults(newInput, services, results)).Contains("the input 'verdict' has no member in PortableInputShapesV1");

        var openModel = expressions.DeepClone();
        openModel["$defs"]!["PortableFailureV1"]!.AsObject().Remove("additionalProperties");
        await Assert.That(ShapeFaults(openModel, services, results)).Contains("the input 'failure' is not a closed model or a pinned schema");

        var lostSlot = services.DeepClone();
        lostSlot["$defs"]!["WorkflowEmissionV4"]!["properties"]!.AsObject().Remove("messageSchema");
        await Assert.That(ShapeFaults(expressions, lostSlot, results)).Contains("the result 'message' names WorkflowEmissionV4.messageSchema, which does not exist");

        await Assert.That(ShapeFaults(expressions, services, [.. results, "starts and eligible keys"]))
            .Contains("the result 'starts and eligible keys' has no declared shape");

        var read = ReadEntries().Where(e => (bool)e!["valid"]!)
            .SelectMany(e => InputsRead(e!["document"]))
            .ToHashSet(StringComparer.Ordinal);
        var declared = expressions["$defs"]!["PortableInputV1"]!["enum"]!.AsArray().Select(v => (string)v!).ToArray();
        await Assert.That(declared.Where(input => !read.Contains(input)).ToArray()).IsEmpty()
            .Because("each input is read by a valid fixture, so the type checker types each declared shape.");
    }

    /// <summary>
    /// Each value-form case pins one limit of a string form. The pattern of the
    /// scalar, run by .NET, refuses the wrong form and accepts the valid one,
    /// as JSON Schema and Zod do. A valid instant reads to the same instant in
    /// .NET, and a refused one names a date that .NET does not read.
    /// </summary>
    [Test]
    public async Task ValueForms_HaveOneReadingInEveryRuntime()
    {
        var expressions = JsonNode.Parse(await File.ReadAllTextAsync(SchemaPath("PortableExpressionV1.json")))!["$defs"]!;
        var cases = 0;
        foreach (var entry in ReadEntries().Where(e => (string)e!["position"]! == ValueFormPosition))
        {
            cases++;
            var name = (string)entry!["name"]!;
            var pointer = (string)entry["pointer"]!;
            var value = (string)Resolve(entry["document"]!, pointer)!;
            var type = (string)Resolve(entry["document"]!, pointer[..pointer.LastIndexOf('/')] + "/type")!;
            var scalar = type switch
            {
                "instant" => "PortableInstantV1",
                "duration" => "PortableDurationV1",
                _ => "PortableDecimalV1",
            };
            var pattern = new Regex((string)expressions[scalar]!["pattern"]!, RegexOptions.CultureInvariant);
            var valid = (bool)entry["valid"]!;
            await Assert.That(pattern.IsMatch(value)).IsEqualTo(valid).Because($"{name}: .NET reads the pattern of {scalar} as JSON Schema does.");
            if (type != "instant")
            {
                continue;
            }

            var parsed = DateTimeOffset.TryParseExact(
                value, "yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var instant);
            await Assert.That(parsed).IsEqualTo(valid).Because($"{name}: .NET reads exactly the instants that the pattern accepts.");
            if (parsed)
            {
                await Assert.That(instant.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture)).IsEqualTo(value);
            }
        }

        await Assert.That(cases).IsGreaterThanOrEqualTo(12);
    }

    /// <summary>The NuGet package and the npm package both contain <c>cases.json</c>.</summary>
    [Test]
    [Property("Category", "Pack")]
    public async Task BothArchives_ContainTheFixtures()
    {
        var contractsDir = Path.Combine(RepoLayout.RepoRoot, "contracts");

        var outputDir = Directory.CreateTempSubdirectory("contracts-pack-fixtures-").FullName;
        try
        {
            var pack = await Cli.RunAsync(
                "dotnet", $"pack \"{Path.Combine(RepoLayout.RepoRoot, "src", "Bifrost.Contracts", "Bifrost.Contracts.csproj")}\" -c Release -o \"{outputDir}\"");
            await Assert.That(pack.ExitCode).IsEqualTo(0).Because(pack.Output);

            var nupkg = Directory.GetFiles(outputDir, "LevelUp.Bifrost.Contracts.*.nupkg")
                .Single(p => !p.EndsWith(".symbols.nupkg", StringComparison.Ordinal));
            using var archive = ZipFile.OpenRead(nupkg);
            string[] entries = [.. archive.Entries.Select(e => e.FullName)];
            await Assert.That(entries).Contains($"contentFiles/any/any/{FixtureFolder}-fixtures/{FixtureFile}")
                .Because("the NuGet package ships the fixtures.");
        }
        finally
        {
            Directory.Delete(outputDir, recursive: true);
        }

        var build = await Cli.RunAsync("npm", "run build", contractsDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);
        var npmPack = await Cli.RunAsync("npm", "pack --dry-run --json --ignore-scripts", contractsDir);
        await Assert.That(npmPack.ExitCode).IsEqualTo(0).Because(npmPack.Output);
        var json = npmPack.Output[npmPack.Output.IndexOf('[', StringComparison.Ordinal)..npmPack.Output.LastIndexOf(']')];
        var packed = JsonNode.Parse(json + "]")![0]!["files"]!.AsArray().Select(f => (string)f!["path"]!).ToArray();
        await Assert.That(packed).Contains($"dist/platform/fixtures/{FixtureFolder}/{FixtureFile}")
            .Because("the npm package ships the fixtures.");
        await Assert.That(packed.Where(p => p.StartsWith($"dist/platform/fixtures/{FixtureFolder}/", StringComparison.Ordinal)).Count())
            .IsEqualTo(1)
            .Because("the npm package ships one fixture file.");
    }

    /// <summary>
    /// Lists what is wrong with a list of entries: a missing member, a
    /// repeated name, an unknown position, and a DR-3 position without a case
    /// that has both a valid and a wrong-type document.
    /// </summary>
    private static List<string> Gaps(JsonArray entries)
    {
        var gaps = new List<string>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var entry in entries.Select(e => e!.AsObject()))
        {
            var name = (string?)entry["name"] ?? "?";
            gaps.AddRange(RequiredMembers.Where(m => !entry.ContainsKey(m)).Select(m => $"{name}: no member {m}"));
            if (!names.Add(name))
            {
                gaps.Add($"{name}: the name is repeated");
            }

            var position = (string?)entry["position"];
            if (position != HeaderPosition && position != ValueFormPosition && !Positions.Contains(position))
            {
                gaps.Add($"{name}: unknown position");
            }

            if (Positions.Contains(position) && entry.ContainsKey("valid") && entry.ContainsKey("schemaValid")
                && !(bool)entry["valid"]! && (!(bool)entry["schemaValid"]! || entry["error"] is null))
            {
                gaps.Add($"{name}: a wrong-type document is valid by schema and states its error");
            }
        }

        var complete = entries
            .Select(e => e!.AsObject())
            .Where(e => e.ContainsKey("case") && e.ContainsKey("valid") && e.ContainsKey("schemaValid") && (bool)e["schemaValid"]!)
            .GroupBy(e => ((string?)e["position"], (string?)e["case"]))
            .Where(g => g.Any(e => (bool)e["valid"]!) && g.Any(e => !(bool)e["valid"]!))
            .Select(g => g.Key.Item1)
            .ToHashSet();
        gaps.AddRange(Positions.Where(p => !complete.Contains(p))
            .Select(p => $"no case with a valid and a wrong-type document for the position '{p}'"));
        return gaps;
    }

    /// <summary>Gives why an entry does not state the canonical text and digest of its document, or null.</summary>
    private static string? CanonicalFault(JsonNode entry)
    {
        var name = (string?)entry["name"];
        var canonical = (string)entry["canonical"]!;
        var digest = (string)entry["digest"]!;
        if (!DigestPattern().IsMatch(digest))
        {
            return $"{name}: the digest is not 64 lowercase hex characters.";
        }

        if (Canonical(entry["document"]) != canonical)
        {
            return $"{name}: canonical is not the RFC 8785 text of the document.";
        }

        return Sha256(canonical) == digest ? null : $"{name}: digest is not the SHA-256 of canonical.";
    }

    /// <summary>
    /// Lists each digest inside a document that is false or that no rule
    /// covers. A pinned schema states the digest of its shape. A schema
    /// reference of an adapter states the digest of a schema with that id that
    /// a fixture program pins. A run migration names the digest of a valid
    /// fixture program that declares its source workflow.
    /// </summary>
    private static List<string> InnerDigestFaults(JsonArray entries)
    {
        var faults = new List<string>();
        var pinned = new Dictionary<string, string>(StringComparer.Ordinal);
        var programs = entries
            .Where(e => (bool)e!["valid"]! && (string)e["root"]! == "ServiceDefinitionV4")
            .Select(e => (Digest: (string)e!["digest"]!, Document: e["document"]!))
            .ToArray();
        var covered = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var entry in entries)
        {
            CollectPinnedSchemas(faults, pinned, programs, covered, entry);
        }

        foreach (var entry in entries.Where(e => (string)e!["root"]! == "ServiceSchemaAdapterV4"))
        {
            var name = (string)entry!["name"]!;
            foreach (var side in new[] { "source", "target" })
            {
                var reference = entry["document"]![side]!;
                var id = (string)reference["id"]!;
                covered[name].Add($"/{side}/digest");
                if (!(!pinned.TryGetValue(id, out var digest) || digest != (string)reference["digest"]!))
                {
                    continue;
                }

                faults.Add($"{name}: the {side} schema {id} is not pinned with that digest in a fixture program.");
            }
        }

        foreach (var entry in entries)
        {
            var name = (string)entry!["name"]!;
            faults.AddRange(DigestStrings(entry["document"], string.Empty)
                .Where(d => !covered[name].Contains(d.Path))
                .Select(d => $"{name}: the digest {d.Digest} at {d.Path} is covered by no rule."));
        }

        return faults;

        static void CollectPinnedSchemas(
            List<string> faults,
            Dictionary<string, string> pinned,
            (string Digest, JsonNode Document)[] programs,
            Dictionary<string, HashSet<string>> covered,
            JsonNode? entry)
        {
            var name = (string)entry!["name"]!;
            var paths = covered[name] = new HashSet<string>(StringComparer.Ordinal);
            var document = entry["document"]!;
            var schemas = document["schemas"]?.AsArray() ?? [];
            for (var index = 0; index < schemas.Count; index++)
            {
                var id = (string)schemas[index]!["id"]!;
                var digest = (string)schemas[index]!["digest"]!;
                var actual = Sha256(Canonical(schemas[index]!["shape"]));
                paths.Add($"/schemas/{index}/digest");
                if (digest != actual)
                {
                    faults.Add($"{name}: schema {id} states {digest}, its shape has {actual}.");
                }
                else if (!pinned.TryAdd(id, digest) && pinned[id] != digest)
                {
                    faults.Add($"{name}: schema {id} has two digests in the fixtures.");
                }
            }

            var workflows = document["workflows"]?.AsArray() ?? [];
            for (var w = 0; w < workflows.Count; w++)
            {
                var migrations = workflows[w]!["migrations"]?.AsArray() ?? [];
                for (var m = 0; m < migrations.Count; m++)
                {
                    ProcessMigrations(faults, programs, name, paths, w, migrations, m);
                }
            }

            static void ProcessMigrations(
                List<string> faults,
                (string Digest, JsonNode Document)[] programs,
                string name,
                HashSet<string> paths,
                int w,
                JsonArray migrations,
                int m)
            {
                var source = migrations[m]!["source"]!;
                var digest = (string)source["graphDigest"]!;
                paths.Add($"/workflows/{w}/migrations/{m}/source/graphDigest");
                if (programs.Any(p => p.Digest == digest && DeclaresWorkflow(p.Document, source["workflow"]!)))
                {
                    return;
                }

                faults.Add($"{name}: the run migration names {digest}, which is no fixture program that declares its source workflow.");
            }
        }
    }

    private static bool DeclaresWorkflow(JsonNode program, JsonNode key) =>
        (program["workflows"]?.AsArray() ?? []).Any(w => JsonNode.DeepEquals(w!["key"], key));

    /// <summary>Each string of 64 lowercase hex characters in a document, with its JSON pointer.</summary>
    private static IEnumerable<(string Path, string Digest)> DigestStrings(JsonNode? node, string path)
    {
        if (node is JsonValue value && value.TryGetValue<string>(out var text) && DigestPattern().IsMatch(text))
        {
            yield return (path, text);
            yield break;
        }

        foreach (var (segment, child) in Children(node))
        {
            foreach (var found in DigestStrings(child, $"{path}/{segment}"))
            {
                yield return found;
            }
        }
    }

    private static IEnumerable<(string Segment, JsonNode? Child)> Children(JsonNode? node)
    {
        if (node is JsonObject obj)
        {
            foreach (var (key, child) in obj)
            {
                yield return (key, child);
            }

            yield break;
        }

        if (node is not JsonArray array)
        {
            yield break;
        }

        for (var index = 0; index < array.Count; index++)
        {
            yield return (index.ToString(CultureInfo.InvariantCulture), array[index]);
        }
    }

    /// <summary>
    /// The RFC 8785 text of a value of the program profile: members sorted by
    /// their UTF-16 code units, integers only, and strings with the minimal
    /// escapes of RFC 8785.
    /// </summary>
    private static string Canonical(JsonNode? node)
    {
        var builder = new StringBuilder();
        Write(node, builder);
        return builder.ToString();
    }

    private static void Write(JsonNode? node, StringBuilder builder)
    {
        switch (node)
        {
            case null:
                builder.Append("null");
                break;
            case JsonObject obj:
                builder.Append('{');
                var first = true;
                foreach (var (key, child) in obj.OrderBy(p => p.Key, StringComparer.Ordinal))
                {
                    builder.Append(first ? string.Empty : ",");
                    first = false;
                    WriteString(key, builder);
                    builder.Append(':');
                    Write(child, builder);
                }

                builder.Append('}');
                break;
            case JsonArray array:
                builder.Append('[');
                for (var index = 0; index < array.Count; index++)
                {
                    builder.Append(index == 0 ? string.Empty : ",");
                    Write(array[index], builder);
                }

                builder.Append(']');
                break;
            default:
                var value = node.AsValue();
                switch (value.GetValueKind())
                {
                    case JsonValueKind.String:
                        WriteString(value.GetValue<string>(), builder);
                        break;
                    case JsonValueKind.Number:
                        builder.Append(value.GetValue<long>().ToString(CultureInfo.InvariantCulture));
                        break;
                    case JsonValueKind.True:
                        builder.Append("true");
                        break;
                    case JsonValueKind.False:
                        builder.Append("false");
                        break;
                    default:
                        builder.Append("null");
                        break;
                }

                break;
        }
    }

    private static void WriteString(string text, StringBuilder builder)
    {
        builder.Append('"');
        foreach (var c in text)
        {
            builder.Append(c switch
            {
                '"' => "\\\"",
                '\\' => "\\\\",
                '\b' => "\\b",
                '\f' => "\\f",
                '\n' => "\\n",
                '\r' => "\\r",
                '\t' => "\\t",
                < ' ' => "\\u" + ((int)c).ToString("x4", CultureInfo.InvariantCulture),
                _ => c.ToString(),
            });
        }

        builder.Append('"');
    }

    private static string Sha256(string text) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    [GeneratedRegex("^[0-9a-f]{64}$")]
    private static partial Regex DigestPattern();

    /// <summary>The checker over the expression schema and the valid fixture programs.</summary>
    private static PortableTypeChecker Checker(JsonArray entries) =>
        new(
            JsonNode.Parse(File.ReadAllText(SchemaPath("PortableExpressionV1.json")))!,
            entries.Where(e => (bool)e!["valid"]! && (string)e["root"]! == "ServiceDefinitionV4")
                .Select(e => ((string)e!["digest"]!, e["document"]!)));

    /// <summary>
    /// Gives why the type verdict of an entry differs from the entry, or null.
    /// A valid entry has no fault. A wrong-type entry has exactly its stated
    /// error. The inputs of an entry at an expression slot are the inputs of
    /// that slot.
    /// </summary>
    private static string? TypeFault(PortableTypeChecker checker, JsonNode entry)
    {
        var name = (string)entry["name"]!;
        var faults = checker.Check(entry["document"]!, (string)entry["root"]!);
        var expected = (bool)entry["valid"]!
            ? []
            : new List<(string Id, string Path)> { ((string)entry["error"]!["id"]!, (string)entry["error"]!["path"]!) };
        if (!faults.SequenceEqual(expected))
        {
            return $"{name}: the checker reports [{string.Join(", ", faults)}], the entry states [{string.Join(", ", expected)}].";
        }

        var position = (string)entry["position"]!;
        if (position == HeaderPosition || position == ValueFormPosition)
        {
            return null;
        }

        var stated = entry["inputs"]!.AsArray().Select(i => (string)i!).Order(StringComparer.Ordinal).ToArray();
        var slot = checker.Slots.TryGetValue((string)entry["pointer"]!, out var inputs) ? inputs.Order(StringComparer.Ordinal).ToArray() : [];
        return stated.SequenceEqual(slot) ? null : $"{name}: the entry states the inputs [{string.Join(", ", stated)}], the slot has [{string.Join(", ", slot)}].";
    }

    /// <summary>Lists each input or result without a declared shape.</summary>
    private static List<string> ShapeFaults(JsonNode expressions, JsonNode services, IEnumerable<string> results)
    {
        var faults = new List<string>();
        var definitions = expressions["$defs"]!;
        var shapes = definitions["PortableInputShapesV1"]!["properties"]!.AsObject();
        bool Closed(string? reference) =>
            reference is not null && (bool?)definitions[reference[(reference.LastIndexOf('/') + 1)..]]?["additionalProperties"] == false;
        bool Slot(string slot)
        {
            var parts = slot.Split('.');
            return parts.Length == 1
                ? Closed("#/$defs/" + parts[0])
                : services["$defs"]![parts[0]]?["properties"]?[parts[1]] is not null;
        }

        foreach (var input in definitions["PortableInputV1"]!["enum"]!.AsArray().Select(v => (string)v!))
        {
            if (shapes[input] is not { } shape)
            {
                faults.Add($"the input '{input}' has no member in PortableInputShapesV1");
                continue;
            }

            var reference = (string?)shape["$ref"] ?? (string?)shape["items"]?["$ref"];
            if (Closed(reference))
            {
                continue;
            }

            if (shape.AsObject().Count != 0 || !ApplicationInputSlots.TryGetValue(input, out var slots))
            {
                faults.Add($"the input '{input}' is not a closed model or a pinned schema");
                continue;
            }

            faults.AddRange(slots.Where(slot => !Slot(slot)).Select(slot => $"the input '{input}' names {slot}, which does not exist"));
        }

        foreach (var result in results)
        {
            if (!ResultShapes.TryGetValue(result, out var slots))
            {
                faults.Add($"the result '{result}' has no declared shape");
                continue;
            }

            faults.AddRange(slots.Where(slot => !Slot(slot)).Select(slot => $"the result '{result}' names {slot}, which does not exist"));
        }

        return faults;
    }

    /// <summary>Each input name that a <c>field</c> expression of a document reads.</summary>
    private static IEnumerable<string> InputsRead(JsonNode? node) => node switch
    {
        JsonObject obj when (string?)obj["kind"] == "field" && obj["input"] is JsonValue input => [(string)input!],
        JsonObject obj => obj.SelectMany(p => InputsRead(p.Value)),
        JsonArray array => array.SelectMany(InputsRead),
        _ => [],
    };

    private static string SchemaPath(string file) => Path.Combine(RepoLayout.ContractsProjectDir, "schemas", "json-schema", file);

    private static JsonArray ReadEntries() =>
        JsonNode.Parse(File.ReadAllText(Path.Combine(FixtureDir, FixtureFile)))!.AsArray();

    private static JsonArray Clone(JsonArray entries) => entries.DeepClone().AsArray();

    private static JsonNode? Resolve(JsonNode root, string pointer) => Walk(root, Segments(pointer));

    private static JsonNode? Walk(JsonNode root, IEnumerable<string> segments)
    {
        var node = root;
        foreach (var segment in segments)
        {
            node = node is JsonArray array ? array[int.Parse(segment, CultureInfo.InvariantCulture)] : node![segment];
        }

        return node;
    }

    private static void Replace(JsonNode root, string pointer, JsonNode? value)
    {
        var segments = Segments(pointer);
        var parent = Walk(root, segments[..^1]);
        if (parent is JsonArray array)
        {
            array[int.Parse(segments[^1], CultureInfo.InvariantCulture)] = value;
        }
        else
        {
            parent![segments[^1]] = value;
        }
    }

    private static string[] Segments(string pointer) =>
        pointer.Split('/').Skip(1).Select(s => s.Replace("~1", "/", StringComparison.Ordinal).Replace("~0", "~", StringComparison.Ordinal)).ToArray();
}
