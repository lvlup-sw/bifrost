// =============================================================================
// <copyright file="DesignUnitCorpusTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Design;

/// <summary>
/// DR-3 of "Design units in Remit": the design unit, link, state and result
/// contracts read the same values on the C# arm and on the emitted Zod arm.
/// </summary>
/// <remarks>
/// The corpus is <c>fixtures/design-units/</c>: one example per arm of each
/// root and the variants of <c>cases.json</c>, normalized by
/// <c>scripts/design-unit-corpus.mjs</c>. The Node verifier judges each
/// document with JSON Schema and Zod; this class judges the same documents
/// with the C# records and compares the two re-serializations.
/// </remarks>
[Property("Category", "Design")]
[NotInParallel("tsp-compile")]
public class DesignUnitCorpusTests
{
    private static readonly Type[] Roots =
    [
        typeof(DesignUnitV1),
        typeof(DesignUnitLinkV1),
        typeof(DesignUnitStateV1),
        typeof(DesignUnitResultV1),
    ];

    // A case that C# accepts and then partly drops states, in
    // csharpDocument, the document that C# must write back.
    // Each arm of each root is exercised by at least one accepted document.
    /// <summary>
    /// Every case gets the same verdict on both arms, and every accepted case
    /// re-serializes to the same JSON through <see cref="ContractsJson"/> and
    /// through the emitted Zod. A field that one arm drops or renames fails
    /// here, because the two outputs then differ from each other and from the
    /// source document.
    /// </summary>
    [Test]
    public async Task Corpus_ReadsTheSameValues_OnTheCSharpAndZodArms()
    {
        await TspToolchain.EnsureRestoredAsync();
        var corpusRun = await Cli.RunAsync("node", "scripts/design-unit-corpus.mjs", RepoLayout.ContractsProjectDir);
        await Assert.That(corpusRun.ExitCode).IsEqualTo(0).Because(corpusRun.Output);
        using var corpus = JsonDocument.Parse(corpusRun.Output);

        var build = await Cli.RunAsync("npm", "run build:package", RepoLayout.ContractsProjectDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);

        var zodOutput = Path.Combine(Directory.CreateTempSubdirectory("design-unit-zod-").FullName, "zod.json");
        try
        {
            var verify = await Cli.RunAsync(
                "node", $"scripts/verify-design-unit-conformance.mjs --json-out \"{zodOutput}\"", RepoLayout.ContractsProjectDir);
            await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
            await Assert.That(verify.Output).Contains("JSON Schema and emitted Zod agree");

            using var zod = JsonDocument.Parse(await File.ReadAllTextAsync(zodOutput));
            var zodByName = zod.RootElement.EnumerateArray()
                .ToDictionary(result => result.GetProperty("name").GetString()!, result => result.Clone(), StringComparer.Ordinal);

            await Assert.That(corpus.RootElement.GetArrayLength()).IsGreaterThanOrEqualTo(60);
            await Assert.That(zodByName.Count).IsEqualTo(corpus.RootElement.GetArrayLength());

            var acceptedArms = new HashSet<Type>();
            foreach (var test in corpus.RootElement.EnumerateArray())
            {
                var name = test.GetProperty("name").GetString()!;
                var type = typeof(DesignUnitV1).Assembly.GetType(
                    $"Bifrost.Contracts.Generated.{test.GetProperty("model").GetString()}", throwOnError: true)!;
                var json = test.GetProperty("document").GetRawText();
                var valid = test.GetProperty("valid").GetBoolean();
                var csharpValid = test.GetProperty("csharpValid").GetBoolean();
                var zodResult = zodByName[name];

                await Assert.That(zodResult.GetProperty("success").GetBoolean()).IsEqualTo(valid).Because(name);

                object? value = null;
                JsonException? rejection = null;
                ProcessTest(type, json, ref value, ref rejection);

                await Assert.That(rejection is null).IsEqualTo(csharpValid).Because($"{name}: {rejection}");
                if (!csharpValid)
                {
                    continue;
                }

                await Assert.That(value).IsNotNull().Because(name);
                var expected = test.GetProperty("csharpDocument").GetRawText();
                var output = JsonSerializer.Serialize(value, type, ContractsJson.Options);
                await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(expected), JsonNode.Parse(output))).IsTrue()
                    .Because($"{name}: the C# arm changed a value. Expected {expected}; got {output}");

                if (!valid)
                {
                    continue;
                }

                acceptedArms.Add(value!.GetType());
                var zodData = zodResult.GetProperty("data").GetRawText();
                await Assert.That(JsonNode.DeepEquals(JsonNode.Parse(zodData), JsonNode.Parse(output))).IsTrue()
                    .Because($"{name}: the Zod and C# arms read different values. Zod {zodData}; C# {output}");
            }

            var arms = typeof(DesignUnitV1).Assembly.GetTypes().Where(IsConcreteArm).ToArray();
            await Assert.That(arms.Length).IsEqualTo(16);
            foreach (var arm in arms)
            {
                await Assert.That(acceptedArms).Contains(arm).Because($"no accepted example reads as {arm.Name}");
            }
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(zodOutput)!, recursive: true);
        }

        static bool IsConcreteArm(Type type) =>
            type is { IsSealed: true, IsClass: true } && Roots.Any(root => root.IsAssignableFrom(type));

        static void ProcessTest(Type type, string json, ref object? value, ref JsonException? rejection)
        {
            try
            {
                value = JsonSerializer.Deserialize(json, type, ContractsJson.Options);
            }
            catch (JsonException ex)
            {
                rejection = ex;
            }
        }
    }

    /// <summary>
    /// The npm package ships the corpus and the lifecycle table. The probe packs
    /// and installs the tarball outside the repository, reads the index and each
    /// listed document by package specifier, parses each with the Zod schema the
    /// index names, and imports the lifecycle constant from the package root and
    /// from its own module.
    /// </summary>
    [Test]
    public async Task Installed_Npm_Package_Ships_The_Corpus_And_The_Lifecycle_Table()
    {
        await TspToolchain.EnsureRestoredAsync();
        var result = await Cli.RunAsync("npm", "run check:design-units:package", RepoLayout.ContractsProjectDir);
        await Assert.That(result.ExitCode).IsEqualTo(0).Because(result.Output);
        await Assert.That(result.Output).Contains("read from the installed package; the lifecycle table matches");
    }

    // The row that supersedes a unit is in the stream of the later workflow.
    /// <summary>
    /// The two divergent unit shapes read into their own C# arms with the values
    /// of the example: a task with its files, and an answered decision with its
    /// testgen check, whose open domain survives as JSON.
    /// </summary>
    [Test]
    public async Task Examples_ReadIntoTheirArms_WithTheExampleValues()
    {
        var task = await ReadExampleAsync<DesignUnitV1>("DesignUnitV1/task.json");
        await Assert.That(task).IsTypeOf<DesignTaskUnitV1>();
        var taskUnit = (DesignTaskUnitV1)task;
        await Assert.That(taskUnit.Reference).IsEqualTo("ask-step#T-04@2");
        await Assert.That(taskUnit.DesignVersion).IsEqualTo(2);
        await Assert.That(taskUnit.Touches).IsEquivalentTo(
            new[] { "src/verbs/prepare/bind-knowledge.ts", "src/verbs/prepare/schemas.ts" });

        var decision = await ReadExampleAsync<DesignUnitV1>("DesignUnitV1/decision-answered-testgen.json");
        await Assert.That(decision).IsTypeOf<DesignAnsweredDecisionUnitV1>();
        var answered = (DesignAnsweredDecisionUnitV1)decision;
        await Assert.That(answered.Answer).IsEqualTo("99+");
        await Assert.That(answered.Round).IsEqualTo(1);
        await Assert.That(answered.Check).IsTypeOf<DesignTestgenCheckV1>();
        var check = (DesignTestgenCheckV1)answered.Check!;
        await Assert.That(check.Cases.Count).IsEqualTo(3);
        await Assert.That(((JsonElement)check.Domain).GetProperty("maximum").GetInt32()).IsEqualTo(1000);
        await Assert.That(((JsonElement)check.Cases[2].Expected!).GetString()).IsEqualTo("99+");

        var verified = await ReadExampleAsync<DesignUnitResultV1>("DesignUnitResultV1/decision-verified.json");
        await Assert.That(verified).IsTypeOf<DesignVerifiedDecisionResultV1>();
        var result = (DesignVerifiedDecisionResultV1)verified;
        await Assert.That(result.BaseOutcome).IsEqualTo("failed");
        await Assert.That(result.FinalOutcome).IsEqualTo("passed");
        await Assert.That(result.BaseCommit).IsNotEqualTo(result.FinalCommit);

        var superseded = await ReadExampleAsync<DesignUnitStateV1>("DesignUnitStateV1/superseded.json");
        await Assert.That(superseded.State).IsEqualTo(DesignUnitLifecycleStateV1.Superseded);
        await Assert.That(superseded.Reference).StartsWith("ask-step#");
        await Assert.That(superseded.Trigger.StreamId).IsEqualTo("ask-v2");
        await Assert.That(superseded.Trigger.Sequence).IsEqualTo(12);
    }

    /// <summary>
    /// A testgen case holds any JSON value, null included, as JSON Schema and Zod
    /// do. The C# members are nullable payloads that are written even when null,
    /// so a null input keeps its required key on the way out.
    /// </summary>
    [Test]
    public async Task TestgenCase_HoldsAnyJsonValue_IncludingNull()
    {
        foreach (var name in new[] { nameof(DesignTestgenCaseV1.Input), nameof(DesignTestgenCaseV1.Expected) })
        {
            var property = typeof(DesignTestgenCaseV1).GetProperty(name)!;
            await Assert.That(property.PropertyType).IsEqualTo(typeof(object));
            await Assert.That(new NullabilityInfoContext().Create(property).ReadState)
                .IsEqualTo(NullabilityState.Nullable);
            await Assert.That(property.GetCustomAttribute<JsonIgnoreAttribute>()?.Condition)
                .IsEqualTo(JsonIgnoreCondition.Never);
        }

        var read = JsonSerializer.Deserialize<DesignTestgenCaseV1>("""{"input":null,"expected":null}""", ContractsJson.Options);
        var written = ContractsJson.Serialize(read);
        var node = JsonNode.Parse(written)!.AsObject();
        await Assert.That(node.ContainsKey("input")).IsTrue().Because(written);
        await Assert.That(node.ContainsKey("expected")).IsTrue().Because(written);
        await Assert.That(() => JsonSerializer.Deserialize<DesignTestgenCaseV1>("""{"expected":1}""", ContractsJson.Options))
            .Throws<JsonException>();
    }

    private static async Task<T> ReadExampleAsync<T>(string relativePath)
    {
        var path = Path.Combine(RepoLayout.ContractsProjectDir, "fixtures", "design-units", relativePath);
        return JsonSerializer.Deserialize<T>(await File.ReadAllTextAsync(path), ContractsJson.Options)!;
    }
}
