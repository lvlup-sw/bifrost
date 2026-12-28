// =============================================================================
// <copyright file="ContractFamilyBundleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace Bifrost.Contracts.Tests.Pipeline;

/// <summary>
/// A namespace marked <c>@family</c> gives one JSON Schema document, one C#
/// file and one Zod module, and the output of every other contract does not
/// change (DR-1, bundled output). A family without a root type
/// (<c>root: false</c>) gives the same three files, and its document has no
/// <c>$ref</c>.
/// </summary>
/// <remarks>
/// The pipeline test runs the real codegen steps (<c>tsp compile</c>,
/// <c>bundle-families.mjs</c>, the C# emitter and <c>emit-zod.mjs</c>) over the
/// committed schemas plus a fixture family with a recursive <c>anyOf</c> union.
/// It then compiles and runs the C# file and the Zod module, and validates the
/// family schema with a JSON Schema validator. A test that only counts files
/// would pass on output that does not compile.
/// </remarks>
[Property("Category", "Pipeline")]
[NotInParallel("tsp-compile")]
public sealed class ContractFamilyBundleTests
{
    private const string Family = "ProbeExpression";

    private static readonly string[] Members = ["ProbeAll", "ProbeAny", "ProbeExpression", "ProbeLiteral"];

    private const string RootlessFamily = "ProbeBodies";

    private static readonly string[] RootlessMembers = ["ProbeReceipt", "ProbeRequest"];

    private static readonly string[] Outside = ["ProbeAnchor", "ProbeHolder"];

    private static readonly string[] NewFiles = ["ProbeAnchor", "ProbeBodies", "ProbeExpression", "ProbeHolder"];

    private const string FixtureSource = """
        import "@typespec/json-schema";
        import "./family.tsp";

        using JsonSchema;
        using LevelUp.Bifrost.Contracts;

        @jsonSchema
        namespace FamilyFixture {
          /** A type outside the family that a member refers to. */
          model ProbeAnchor {
            label: string;
          }

          /** A type outside the family that refers to the root of the family. */
          model ProbeHolder {
            expression: Probe.ProbeExpression;
          }

          @family("ProbeExpression")
          namespace Probe {
            /** A recursive expression. */
            union ProbeExpression {
              literal: ProbeLiteral,
              all: ProbeAll,
              any: ProbeAny,
            }

            model ProbeLiteral {
              kind: "literal";
              value: string;
              anchor?: ProbeAnchor;
            }

            model ProbeAll {
              kind: "all";
              operands: ProbeExpression[];
            }

            model ProbeAny {
              kind: "any";
              operands: ProbeExpression[];
            }
          }

          /** Independent bodies: a family without a root type. */
          @family("ProbeBodies", #{ root: false })
          namespace Bodies {
            model ProbeRequest {
              name: string;
              expression?: Probe.ProbeExpression;
            }

            model ProbeReceipt {
              accepted: boolean;
            }
          }
        }
        """;

    private const string RecursiveDocument =
        "{\"kind\":\"all\",\"operands\":[{\"kind\":\"literal\",\"value\":\"x\",\"anchor\":{\"label\":\"a\"}},"
        + "{\"kind\":\"any\",\"operands\":[{\"kind\":\"all\",\"operands\":[]}]}]}";

    private static string CommittedSchemas => Path.Combine(RepoLayout.ContractsProjectDir, "schemas", "json-schema");

    private static string CommittedGenerated => Path.Combine(RepoLayout.ContractsProjectDir, "Generated");

    private static string CommittedZod => Path.Combine(CommittedGenerated, "zod");

    /// <summary>
    /// The fixture family gives one schema, one C# file and one Zod module.
    /// Each committed schema, C# file and Zod module is written again with the
    /// same bytes, and the barrel gains one line for the family.
    /// </summary>
    [Test]
    public async Task FamilyWithRecursiveAnyOf_GivesOneSchemaOneCSharpFileAndOneZodModule()
    {
        await TspToolchain.EnsureRestoredAsync();
        var root = Directory.CreateTempSubdirectory("contract-family-").FullName;
        var cache = Path.Combine(
            RepoLayout.ContractsProjectDir, "node_modules", ".cache", $"contract-family-{Guid.NewGuid():N}");
        try
        {
            var emitted = await CompileFixtureAsync(root);
            foreach (var member in Members)
            {
                var text = await File.ReadAllTextAsync(Path.Combine(emitted, member + ".json"));
                await Assert.That(text).Contains($"\"x-bifrost-family-v1\": \"{Family}\"")
                    .Because($"@family must mark {member}, which its namespace declares.");
            }

            foreach (var member in RootlessMembers)
            {
                var text = await File.ReadAllTextAsync(Path.Combine(emitted, member + ".json"));
                await Assert.That(text).Contains($"\"x-bifrost-family-v1\": \"{RootlessFamily}\"")
                    .Because($"@family must mark {member}, which its namespace declares.");
            }

            foreach (var outside in Outside)
            {
                var text = await File.ReadAllTextAsync(Path.Combine(emitted, outside + ".json"));
                await Assert.That(text).DoesNotContain("x-bifrost-family-v1")
                    .Because($"{outside} is outside the family namespace.");
            }

            var schemas = Path.Combine(root, "schemas");
            CopyFiles(CommittedSchemas, schemas, "*.json");
            CopyFiles(emitted, schemas, "*.json");
            var bundle = await Cli.RunAsync(
                "node", $"scripts/bundle-families.mjs \"{schemas}\"", RepoLayout.ContractsProjectDir);
            await Assert.That(bundle.ExitCode).IsEqualTo(0).Because(bundle.Output);

            await AssertSchemasAsync(schemas);
            await AssertCSharpAsync(root, schemas);
            await AssertZodAsync(cache, schemas);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
            if (Directory.Exists(cache))
            {
                Directory.Delete(cache, recursive: true);
            }
        }
    }

    /// <summary>
    /// <c>@family</c> rejects bad authoring at <c>tsp compile</c> time: a name
    /// that is not PascalCase, a family without its root type, a family with
    /// <c>root: false</c> that declares a type with the family name, two
    /// namespaces with one family name, and a family inside a family.
    /// </summary>
    [Test]
    public async Task FamilyDecorator_RejectsBadAuthoring_BeforeEmission()
    {
        await TspToolchain.EnsureRestoredAsync();
        var sourcePath = Path.Combine(RepoLayout.ContractsProjectDir, $".invalid-family-{Guid.NewGuid():N}.tsp");
        var output = Directory.CreateTempSubdirectory("contract-family-invalid-").FullName;
        try
        {
            await File.WriteAllTextAsync(sourcePath, """
                import "@typespec/json-schema";
                import "./family.tsp";

                using LevelUp.Bifrost.Contracts;

                namespace InvalidFamilies {
                  @family("lowerCase")
                  namespace BadName {
                    model lowerCase { value: string; }
                  }

                  @family("Rootless")
                  namespace NoRoot {
                    model Leaf { value: string; }
                  }

                  @family("Bodies", #{ root: false })
                  namespace RootAfterAll {
                    model Bodies { value: string; }
                  }

                  @family("Twice")
                  namespace First {
                    model Twice { value: string; }
                  }

                  @family("Twice")
                  namespace Second {
                    model Other { value: string; }
                  }

                  @family("Outer")
                  namespace OuterFamily {
                    model Outer { value: string; }

                    @family("Inner")
                    namespace InnerFamily {
                      model Inner { value: string; }
                    }
                  }
                }
                """);

            var result = await Cli.RunAsync(
                "npx", $"tsp compile \"{sourcePath}\" --output-dir \"{output}\"", RepoLayout.ContractsProjectDir);

            await Assert.That(result.ExitCode).IsNotEqualTo(0).Because(result.Output);
            await Assert.That(result.Output).Contains("contract-family-name");
            await Assert.That(result.Output).Contains("contract-family-root");
            await Assert.That(result.Output).Contains("contract-family-unexpected-root");
            await Assert.That(result.Output).Contains("contract-family-duplicate");
            await Assert.That(result.Output).Contains("contract-family-nested");
        }
        finally
        {
            File.Delete(sourcePath);
            Directory.Delete(output, recursive: true);
        }
    }

    /// <summary>
    /// Both emitters stop on a family document that does not refer to its
    /// root type, on a family document without a root type that has a
    /// <c>$ref</c>, and on a document that still carries the family key with
    /// no <c>$defs</c>, which means the bundle step did not run.
    /// </summary>
    [Test]
    public async Task Emitters_StopOnAFamilyDocumentTheyCannotRead()
    {
        await TspToolchain.EnsureRestoredAsync();
        string[] invalid =
        [
            """{"$id":"Broken.json","$ref":"#/$defs/Other","x-bifrost-family-v1":"Broken","$defs":{"Other":{"type":"object","properties":{"value":{"type":"string"}}}}}""",
            """{"$id":"Broken.json","type":"object","properties":{"value":{"type":"string"}},"x-bifrost-family-v1":"Broken"}""",
            """{"$id":"Broken.json","x-bifrost-family-v1":"Broken","$defs":{"Broken":{"type":"object","properties":{"value":{"type":"string"}}}}}""",
        ];

        foreach (var document in invalid)
        {
            var root = Directory.CreateTempSubdirectory("contract-family-broken-").FullName;
            try
            {
                var schemas = Path.Combine(root, "schemas");
                CopyFiles(CommittedSchemas, schemas, "*.json");
                await File.WriteAllTextAsync(Path.Combine(schemas, "Broken.json"), document);

                var csharp = await CodegenToolchain.RunAsync(schemas, Path.Combine(root, "generated"));
                await Assert.That(csharp.ExitCode).IsNotEqualTo(0).Because(csharp.Output);
                await Assert.That(csharp.Output).Contains("Broken.json");

                var zod = await Cli.RunAsync(
                    "node",
                    $"scripts/emit-zod.mjs \"{Path.Combine(root, "zod")}\" \"{schemas}\"",
                    RepoLayout.ContractsProjectDir);
                await Assert.That(zod.ExitCode).IsNotEqualTo(0).Because(zod.Output);
                await Assert.That(zod.Output).Contains("Broken.json");
            }
            finally
            {
                Directory.Delete(root, recursive: true);
            }
        }
    }

    /// <summary>
    /// The workflow IR bundle stops, and does not drop a reference, when a
    /// contract family is reachable from <c>WorkflowDefinitionV1</c>: through a
    /// plain reference to a family document, and through a reference to a
    /// member of a family. The committed schemas, unchanged, bundle.
    /// </summary>
    [Test]
    public async Task WorkflowBundle_StopsWhenAFamilyIsReachable()
    {
        string?[] targets = [null, "PortableExpressionV1.json", "ServiceDefinitionV4.json#/$defs/ServiceDigestV4"];
        foreach (var target in targets)
        {
            var root = Directory.CreateTempSubdirectory("workflow-bundle-family-").FullName;
            try
            {
                await ProcessTargetAsync(target, root);
            }
            finally
            {
                Directory.Delete(root, recursive: true);
            }
        }

        static async ValueTask ProcessTargetAsync(string? target, string root)
        {
            var schemas = Path.Combine(root, "schemas");
            CopyFiles(CommittedSchemas, schemas, "*.json");
            if (target is not null)
            {
                var path = Path.Combine(schemas, "WorkflowDefinitionV1.json");
                var document = System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllTextAsync(path))!;
                document["properties"]!["probe"] = new System.Text.Json.Nodes.JsonObject { ["$ref"] = target };
                await File.WriteAllTextAsync(path, document.ToJsonString());
            }

            var run = await Cli.RunAsync(
                "node",
                $"scripts/bundle-workflow-schema.mjs \"{schemas}\" \"{Path.Combine(root, "bundle.json")}\"",
                RepoLayout.ContractsProjectDir);
            if (target is null)
            {
                await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);
            }
            else
            {
                await Assert.That(run.ExitCode).IsNotEqualTo(0).Because(run.Output);
                await Assert.That(run.Output).Contains(target.Split('.')[0]);
                await Assert.That(File.Exists(Path.Combine(root, "bundle.json"))).IsFalse();
            }
        }
    }

    /// <summary>Compiles the fixture TypeSpec and returns the directory of its schemas.</summary>
    private static async Task<string> CompileFixtureAsync(string root)
    {
        var sourcePath = Path.Combine(RepoLayout.ContractsProjectDir, $".family-fixture-{Guid.NewGuid():N}.tsp");
        var output = Path.Combine(root, "tsp");
        try
        {
            await File.WriteAllTextAsync(sourcePath, FixtureSource);
            var compile = await Cli.RunAsync(
                "npx", $"tsp compile \"{sourcePath}\" --output-dir \"{output}\"", RepoLayout.ContractsProjectDir);
            if (compile.ExitCode != 0)
            {
                throw new InvalidOperationException("tsp compile failed for the family fixture:\n" + compile.Output);
            }
        }
        finally
        {
            File.Delete(sourcePath);
        }

        return Path.Combine(output, "json-schema");
    }

    /// <summary>
    /// One family document holds the four members. Every committed schema keeps
    /// its bytes, and the only change outside the family is the reference of
    /// <c>ProbeHolder</c> into it.
    /// </summary>
    private static async Task AssertSchemasAsync(string schemas)
    {
        var committed = Names(CommittedSchemas, "*.json");
        await Assert.That(Names(schemas, "*.json")).IsEquivalentTo(committed.Concat(NewFiles).ToArray())
            .Because("the family replaces its four member documents with one document.");
        await AssertSameBytesAsync(CommittedSchemas, schemas, committed, ".json");

        using var family = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(schemas, Family + ".json")));
        var top = family.RootElement;
        await Assert.That(top.GetProperty("$id").GetString()).IsEqualTo(Family + ".json");
        await Assert.That(top.GetProperty("$ref").GetString()).IsEqualTo("#/$defs/" + Family);
        await Assert.That(top.GetProperty("$defs").EnumerateObject().Select(member => member.Name).ToArray())
            .IsEquivalentTo(Members);

        var defs = top.GetProperty("$defs");
        await Assert.That(defs.GetProperty("ProbeAll").GetProperty("properties").GetProperty("operands")
                .GetProperty("items").GetProperty("$ref").GetString())
            .IsEqualTo("#/$defs/" + Family)
            .Because("a reference inside the family points into $defs.");
        await Assert.That(defs.GetProperty("ProbeLiteral").GetProperty("properties").GetProperty("anchor")
                .GetProperty("$ref").GetString())
            .IsEqualTo("ProbeAnchor.json")
            .Because("a reference out of the family stays a file reference.");
        await Assert.That(defs.GetProperty("ProbeExpression").GetProperty("anyOf").GetArrayLength()).IsEqualTo(3);
        await Assert.That(defs.GetProperty("ProbeAll").TryGetProperty("x-bifrost-family-v1", out _)).IsFalse();

        using var bodies = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(schemas, RootlessFamily + ".json")));
        await Assert.That(bodies.RootElement.TryGetProperty("$ref", out _)).IsFalse()
            .Because("a family without a root type validates no single type.");
        await Assert.That(bodies.RootElement.GetProperty("$defs").EnumerateObject().Select(member => member.Name).ToArray())
            .IsEquivalentTo(RootlessMembers);
        await Assert.That(bodies.RootElement.GetProperty("$defs").GetProperty("ProbeRequest").GetProperty("properties")
                .GetProperty("expression").GetProperty("$ref").GetString())
            .IsEqualTo($"{Family}.json#/$defs/{Family}")
            .Because("a reference from one family into another names the other family document.");

        using var holder = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(schemas, "ProbeHolder.json")));
        await Assert.That(holder.RootElement.GetProperty("properties").GetProperty("expression")
                .GetProperty("$ref").GetString())
            .IsEqualTo($"{Family}.json#/$defs/{Family}")
            .Because("a reference into the family from outside names the family document.");
    }

    /// <summary>
    /// The C# emitter writes one file for the family and the same bytes for
    /// every committed file. The family file compiles and round-trips a
    /// recursive document.
    /// </summary>
    private static async Task AssertCSharpAsync(string root, string schemas)
    {
        var generated = Path.Combine(root, "generated");
        var run = await CodegenToolchain.RunAsync(schemas, generated);
        await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);

        var committed = Names(CommittedGenerated, "*.g.cs");
        await Assert.That(Names(generated, "*.g.cs"))
            .IsEquivalentTo(committed.Concat(NewFiles.Select(name => name + ".g")).ToArray())
            .Because("the family gives one C# file, not one file for each member.");
        await AssertSameBytesAsync(CommittedGenerated, generated, committed, ".cs");

        var familyFile = await File.ReadAllTextAsync(Path.Combine(generated, Family + ".g.cs"));
        await Assert.That(familyFile).Contains("public abstract record ProbeExpression;");
        var bodiesFile = await File.ReadAllTextAsync(Path.Combine(generated, RootlessFamily + ".g.cs"));
        await Assert.That(bodiesFile).Contains("public sealed record ProbeRequest");
        await Assert.That(bodiesFile).Contains("public sealed record ProbeReceipt");
        foreach (var arm in new[] { "ProbeAll", "ProbeAny", "ProbeLiteral" })
        {
            await Assert.That(familyFile).Contains($"public sealed record {arm} : ProbeExpression");
        }

        var consumer = Path.Combine(root, "consumer");
        Directory.CreateDirectory(consumer);
        foreach (var name in NewFiles)
        {
            File.Copy(Path.Combine(generated, name + ".g.cs"), Path.Combine(consumer, name + ".g.cs"));
        }

        File.Copy(
            Path.Combine(RepoLayout.ContractsProjectDir, "ContractJsonValidation.cs"),
            Path.Combine(consumer, "ContractJsonValidation.cs"));
        await File.WriteAllTextAsync(Path.Combine(consumer, "FamilyConsumer.csproj"), """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <OutputType>Exe</OutputType>
                <TargetFramework>net10.0</TargetFramework>
                <ImplicitUsings>enable</ImplicitUsings>
                <Nullable>enable</Nullable>
                <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
              </PropertyGroup>
            </Project>
            """);
        await File.WriteAllTextAsync(Path.Combine(consumer, "Program.cs"), $$""""
            using System.Text.Json;
            using Bifrost.Contracts.Generated;

            const string Json = """{{RecursiveDocument}}""";
            var value = JsonSerializer.Deserialize<ProbeExpression>(Json)
                ?? throw new InvalidOperationException("Expected a value.");
            if (value is not ProbeAll { Operands: [ProbeLiteral { Value: "x", Anchor.Label: "a" }, ProbeAny { Operands: [ProbeAll] }] })
            {
                throw new InvalidOperationException("The recursive document did not bind to the family types.");
            }

            var written = JsonSerializer.Serialize(value);
            if (written != Json)
            {
                throw new InvalidOperationException("Round trip changed the document: " + written);
            }

            var holder = JsonSerializer.Deserialize<ProbeHolder>("{\"expression\":" + Json + "}");
            if (holder?.Expression is not ProbeAll)
            {
                throw new InvalidOperationException("A type outside the family did not bind the family root.");
            }

            var request = JsonSerializer.Deserialize<ProbeRequest>("{\"name\":\"n\",\"expression\":" + Json + "}");
            if (request is not { Name: "n", Expression: ProbeAll })
            {
                throw new InvalidOperationException("A member of the family without a root did not bind.");
            }

            Console.WriteLine("family-ok");
            """");

        var execute = await Cli.RunAsync(
            "dotnet", "run --project FamilyConsumer.csproj --configuration Release", consumer);
        await Assert.That(execute.ExitCode).IsEqualTo(0).Because(execute.Output);
        await Assert.That(execute.Output).Contains("family-ok");
    }

    /// <summary>
    /// The Zod emitter writes one module for the family and the same bytes for
    /// every committed module except the barrel. The family module type-checks,
    /// accepts a recursive document and rejects a wrong one, and the family
    /// schema reaches the same verdicts in a JSON Schema validator.
    /// </summary>
    private static async Task AssertZodAsync(string cache, string schemas)
    {
        var source = Path.Combine(cache, "src");
        var emit = await Cli.RunAsync(
            "node", $"scripts/emit-zod.mjs \"{source}\" \"{schemas}\"", RepoLayout.ContractsProjectDir);
        await Assert.That(emit.ExitCode).IsEqualTo(0).Because(emit.Output);

        var committed = Names(CommittedZod, "*.ts");
        await Assert.That(Names(source, "*.ts")).IsEquivalentTo(committed.Concat(NewFiles).ToArray())
            .Because("the family gives one Zod module, not one module for each member.");
        await AssertSameBytesAsync(CommittedZod, source, committed.Where(name => name != "index").ToArray(), ".ts");

        var barrel = await File.ReadAllTextAsync(Path.Combine(source, "index.ts"));
        await Assert.That(barrel).Contains($"export * from \"./{Family}.js\";");
        await Assert.That(barrel).DoesNotContain("export * from \"./ProbeAll.js\";");

        await File.WriteAllTextAsync(Path.Combine(cache, "package.json"), """{ "type": "module" }""");
        await File.WriteAllTextAsync(Path.Combine(cache, "tsconfig.json"), """
            {
              "extends": "../../../tsconfig.json",
              "compilerOptions": { "noEmit": false, "outDir": "out", "rootDir": "src" },
              "include": ["src/ProbeAnchor.ts", "src/ProbeBodies.ts", "src/ProbeExpression.ts", "src/ProbeHolder.ts"]
            }
            """);
        var tsc = await Cli.RunAsync("npx", $"tsc -p \"{Path.Combine(cache, "tsconfig.json")}\"", RepoLayout.ContractsProjectDir);
        await Assert.That(tsc.ExitCode).IsEqualTo(0).Because(tsc.Output);

        var script = Path.Combine(cache, "verify.mjs");
        await File.WriteAllTextAsync(script, $$"""
            import { readFile } from "node:fs/promises";
            import { createRequire } from "node:module";
            import { ProbeExpressionSchema } from "./out/ProbeExpression.js";
            import { ProbeHolderSchema } from "./out/ProbeHolder.js";
            import { ProbeRequestSchema } from "./out/ProbeBodies.js";

            const require = createRequire(import.meta.url);
            const Ajv2020 = require("ajv/dist/2020.js").default;
            const ajv = new Ajv2020({ strict: false });
            for (const name of ["ProbeAnchor", "ProbeBodies", "ProbeExpression", "ProbeHolder"]) {
              ajv.addSchema(JSON.parse(await readFile(process.argv[2] + "/" + name + ".json", "utf8")));
            }

            const valid = {{RecursiveDocument}};
            const wrongLeaf = { kind: "all", operands: [{ kind: "any", operands: [{ kind: "literal", value: 3 }] }] };
            const unknownKind = { kind: "none" };
            const verdicts = [
              ProbeExpressionSchema.safeParse(valid).success,
              ProbeHolderSchema.safeParse({ expression: valid }).success,
              ProbeExpressionSchema.safeParse(wrongLeaf).success,
              ProbeExpressionSchema.safeParse(unknownKind).success,
              ajv.validate("ProbeExpression.json", valid),
              ajv.validate("ProbeHolder.json", { expression: valid }),
              ajv.validate("ProbeExpression.json", wrongLeaf),
              ajv.validate("ProbeExpression.json", unknownKind),
              ProbeRequestSchema.safeParse({ name: "n", expression: valid }).success,
              ProbeRequestSchema.safeParse({ name: "n", expression: wrongLeaf }).success,
              ajv.validate("ProbeBodies.json#/$defs/ProbeRequest", { name: "n", expression: valid }),
              ajv.validate("ProbeBodies.json#/$defs/ProbeRequest", { name: "n", expression: wrongLeaf }),
            ];
            console.log("verdicts " + verdicts.join(","));
            """);
        var verify = await Cli.RunAsync("node", $"\"{script}\" \"{schemas}\"", RepoLayout.ContractsProjectDir);
        await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
        await Assert.That(verify.Output).Contains("verdicts true,true,false,false,true,true,false,false,true,false,true,false")
            .Because(verify.Output);
    }

    private static async Task AssertSameBytesAsync(string expectedDir, string actualDir, IEnumerable<string> names, string extension)
    {
        foreach (var name in names)
        {
            var expected = await File.ReadAllBytesAsync(Path.Combine(expectedDir, name + extension));
            var actual = await File.ReadAllBytesAsync(Path.Combine(actualDir, name + extension));
            await Assert.That(actual.AsSpan().SequenceEqual(expected)).IsTrue()
                .Because($"{name}{extension} is outside the family and must keep its committed bytes.");
        }
    }

    private static string[] Names(string directory, string pattern) =>
        Directory.EnumerateFiles(directory, pattern)
            .Select(path => Path.GetFileName(path)[..^Path.GetExtension(path).Length])
            .Order(StringComparer.Ordinal)
            .ToArray();

    private static void CopyFiles(string from, string to, string pattern)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, pattern))
        {
            File.Copy(file, Path.Combine(to, Path.GetFileName(file)), overwrite: true);
        }
    }
}
