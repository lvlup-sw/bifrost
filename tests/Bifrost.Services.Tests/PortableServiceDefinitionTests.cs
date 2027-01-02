// =============================================================================
// <copyright file="PortableServiceDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>Reads, validates and carries format 4 service declarations (task 2.5, DR-1, DR-2, DR-11).</summary>
public sealed class PortableServiceDefinitionTests
{
    private const string LegacyModule =
        "{\"serviceKey\":\"lib\",\"formatVersion\":1,\"pools\":[],\"jobs\":[],\"workflows\":[],\"schedules\":[]," +
        "\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[]}";

    private static readonly string[] ModelNamespaces = ["Bifrost.Services", "Bifrost.Definitions"];

    /// <summary>Gets the names of the valid service fixtures that list no feature.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> ValidServiceFixtureNames() => PortableDeclarationFixtures.Load()
        .Where(fixture => fixture.Valid && fixture.Root == PortableServiceReader.DefinitionRoot && fixture.FirstFeature is null)
        .Select(fixture => fixture.Name);

    /// <summary>
    /// Each member and enum value of the format 1 service model has a disposition in format 4: kept, replaced by an
    /// expression, or excluded by name. A member without an entry fails the test, and so does an entry for a member
    /// that does not exist. A table without one entry fails, so the check can fail.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task EveryMemberOfTheServiceModelHasADisposition()
    {
        var table = PortableServiceReader.MemberDispositions;

        await Assert.That(Uncovered(table)).IsEmpty();
        await Assert.That(Uncovered(table.Remove("NodeDefinition.Timeout"))).IsEquivalentTo(["missing NodeDefinition.Timeout"]);
        await Assert.That(Uncovered(table.Add("NodeDefinition.Duration", "kept"))).IsEquivalentTo(["stale NodeDefinition.Duration"]);
        await Assert.That(table.Values.All(disposition => disposition.StartsWith("kept", StringComparison.Ordinal)
            || disposition.StartsWith("replaced by an expression", StringComparison.Ordinal)
            || disposition.StartsWith("excluded: ", StringComparison.Ordinal))).IsTrue();
    }

    /// <summary>
    /// The closed contract that the reader checks is the contract of the JSON Schema: each named model has the same
    /// members, required members, closedness and member shapes, and each scalar has the same pattern. A schema with
    /// one more required member fails the comparison.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheReaderChecksTheContractOfTheJsonSchema()
    {
        var schemas = LoadSchemaDefinitions();
        var described = PortableServiceReader.DescribeContract();

        await Assert.That(described.Count).IsGreaterThanOrEqualTo(90);
        await Assert.That(ContractDifferences(described, schemas)).IsEmpty();

        var broken = schemas.ToDictionary(entry => entry.Key, entry => entry.Value.DeepClone());
        broken["ServiceJobV4"]!["required"]!.AsArray().Add("handler");
        await Assert.That(ContractDifferences(described, broken)).IsEquivalentTo(["ServiceJobV4"]);
    }

    /// <summary>
    /// Every <c>PortableExpressionV1</c> property declared in <c>ServiceDefinitionV4.json</c> must have both a valid
    /// fixture and a <c>BF105</c> type-error fixture in <c>cases.json</c>, and every valid service-definition expression
    /// fixture must bind its <see cref="PortableServiceReader.ExpressionId"/> in the compiled service graph so no
    /// contract expression field can ever be silently dropped by the reader or type-checker.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task EveryPortableExpressionV1PropertyInSchemaHasValidAndTypeErrorFixturesAndBindsInReader()
    {
        var schemas = LoadSchemaDefinitions();
        var fixtures = PortableDeclarationFixtures.Load();
        var missing = UncoveredPortableExpressionProperties(schemas, fixtures);
        await Assert.That(missing).IsEmpty();

        var brokenSchemas = schemas.ToDictionary(entry => entry.Key, entry => entry.Value.DeepClone());
        brokenSchemas["WorkflowSleepStepV4"]!["properties"]!["expression"] =
            JsonNode.Parse("""{"$ref":"PortableExpressionV1.json#/$defs/PortableExpressionV1"}""");
        var brokenMissing = UncoveredPortableExpressionProperties(brokenSchemas, fixtures);
        await Assert.That(brokenMissing).Contains("WorkflowSleepStepV4.expression (missing valid fixture)");
        await Assert.That(brokenMissing).Contains("WorkflowSleepStepV4.expression (missing BF105 fixture)");

        var validServiceFixtures = fixtures
            .Where(static fixture => fixture.Valid
                && fixture.Root == PortableServiceReader.DefinitionRoot
                && fixture.FirstFeature is null
                && fixture.Pointer.Length != 0)
            .ToArray();
        foreach (var fixture in validServiceFixtures)
        {
            var document = CanonicalGraphJsonConformance.FixtureDocument(fixture.Name);
            if (!HasExpressionAtPointer(document, fixture.Pointer))
            {
                continue;
            }

            var service = Compile(document);
            var functions = new PortableFunctions(service);
            string expectedId = PortableServiceReader.ExpressionId(fixture.Pointer);
            await Assert.That(HasCompiledExpressionId(functions, fixture.Pointer, expectedId)).IsTrue()
                .Because($"PortableServiceReader/PortableFunctions dropped expression '{expectedId}' for fixture '{fixture.Name}'.");

            var expressions = CollectGraphExpressions(service.Graph);
            var shapes = service.Graph.Schemas.ToDictionary(static s => s.Id, static s => s.Shape, StringComparer.Ordinal);
            string rewritten = PortableServiceWriter.Write(service.Graph, expressions, shapes);
            var roundTripped = ServiceCompiler.CompileJson(rewritten);
            await Assert.That(roundTripped.Diagnostics).IsEmpty()
                .Because($"PortableServiceWriter -> PortableServiceReader round-trip failed for fixture '{fixture.Name}'.");
            var roundTrippedFunctions = new PortableFunctions(roundTripped.Service!);
            await Assert.That(HasCompiledExpressionId(roundTrippedFunctions, fixture.Pointer, expectedId)).IsTrue()
                .Because($"PortableServiceWriter round-trip dropped expression '{expectedId}' for fixture '{fixture.Name}'.");
        }
    }

    private static bool HasExpressionAtPointer(JsonObject document, string pointer)
    {
        JsonNode? current = document;
        foreach (string segment in pointer.Split('/', StringSplitOptions.RemoveEmptyEntries))
        {
            current = StepJsonPointer(current, segment);
            if (current is null)
            {
                return false;
            }
        }

        return current is JsonObject;
    }

    private static JsonNode? StepJsonPointer(JsonNode? current, string segment) => current switch
    {
        JsonObject obj => obj[segment],
        JsonArray arr when int.TryParse(segment, out int index) && index >= 0 && index < arr.Count => arr[index],
        _ => null,
    };

    private static List<string> UncoveredPortableExpressionProperties(
        IReadOnlyDictionary<string, JsonNode> schemas,
        IReadOnlyList<PortableDeclarationFixture> fixtures)
    {
        var validPairs = new HashSet<(string Model, string Property)>();
        var bf105Pairs = new HashSet<(string Model, string Property)>();
        foreach (var fixture in fixtures)
        {
            if (fixture.Pointer.Length == 0
                || ResolveFixtureModelProperty(schemas, fixture) is not { } pair)
            {
                continue;
            }

            if (fixture.Valid)
            {
                validPairs.Add(pair);
            }
            else if (fixture.ErrorId == "BF105")
            {
                bf105Pairs.Add(pair);
            }
        }

        var missing = new List<string>();
        foreach (var (modelName, schema) in schemas.OrderBy(static entry => entry.Key, StringComparer.Ordinal))
        {
            CollectUncoveredModelExpressions(modelName, schema, validPairs, bf105Pairs, missing);
        }

        return missing;
    }

    private static (string Model, string Property)? ResolveFixtureModelProperty(
        IReadOnlyDictionary<string, JsonNode> schemas,
        PortableDeclarationFixture fixture)
    {
        if (!schemas.TryGetValue(fixture.Root, out var schemaNode))
        {
            return null;
        }

        string[] segments = fixture.Pointer.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length == 0)
        {
            return null;
        }

        string modelName = fixture.Root;
        JsonNode? docNode = CanonicalGraphJsonConformance.FixtureDocument(fixture.Name);
        for (int i = 0; i < segments.Length - 1; i++)
        {
            if (!TryStepSchemaModel(schemas, segments[i], ref modelName, ref schemaNode, ref docNode))
            {
                return null;
            }
        }

        return (modelName, segments[^1]);
    }

    private static bool TryStepSchemaModel(
        IReadOnlyDictionary<string, JsonNode> schemas,
        string segment,
        ref string modelName,
        ref JsonNode schemaNode,
        ref JsonNode? docNode)
    {
        docNode = StepJsonPointer(docNode, segment);
        JsonNode? nextSchema = int.TryParse(segment, out _)
            ? schemaNode["items"]
            : schemaNode["properties"]?[segment];
        if (nextSchema is null)
        {
            return false;
        }

        (modelName, schemaNode) = DereferenceSchema(schemas, modelName, nextSchema);
        if (schemaNode["anyOf"] is JsonArray arms && docNode is JsonObject obj && (string?)obj["kind"] is { } kind)
        {
            (modelName, schemaNode) = MatchAnyOfByKind(schemas, modelName, schemaNode, arms, kind);
        }

        return true;
    }

    private static (string Model, JsonNode Schema) DereferenceSchema(
        IReadOnlyDictionary<string, JsonNode> schemas,
        string fallbackModel,
        JsonNode node)
    {
        if ((string?)node["$ref"] is not { } reference)
        {
            return (fallbackModel, node);
        }

        string target = reference[(reference.LastIndexOf('/') + 1)..];
        return schemas.TryGetValue(target, out var resolved) ? (target, resolved) : (fallbackModel, node);
    }

    private static (string Model, JsonNode Schema) MatchAnyOfByKind(
        IReadOnlyDictionary<string, JsonNode> schemas,
        string fallbackModel,
        JsonNode fallbackSchema,
        JsonArray arms,
        string kind)
    {
        foreach (var arm in arms)
        {
            if (arm is null)
            {
                continue;
            }

            var (armModel, armSchema) = DereferenceSchema(schemas, fallbackModel, arm);
            if (MatchesSchemaKind(armSchema["properties"]?["kind"], kind))
            {
                return (armModel, armSchema);
            }
        }

        return (fallbackModel, fallbackSchema);
    }

    private static bool MatchesSchemaKind(JsonNode? kindSchema, string kind)
    {
        if (kindSchema is null)
        {
            return false;
        }

        if ((string?)kindSchema["const"] == kind)
        {
            return true;
        }

        return kindSchema["enum"] is JsonArray values
            && values.Any(v => (string?)v == kind);
    }

    private static void CollectUncoveredModelExpressions(
        string modelName,
        JsonNode schema,
        HashSet<(string Model, string Property)> validPairs,
        HashSet<(string Model, string Property)> bf105Pairs,
        List<string> missing)
    {
        if (modelName.StartsWith("Portable", StringComparison.Ordinal) || schema["properties"] is not JsonObject props)
        {
            return;
        }

        foreach (var property in props.OrderBy(static p => p.Key, StringComparer.Ordinal))
        {
            string? reference = (string?)property.Value?["$ref"];
            if (reference is null || !reference.EndsWith("/PortableExpressionV1", StringComparison.Ordinal))
            {
                continue;
            }

            if (!validPairs.Contains((modelName, property.Key)))
            {
                missing.Add($"{modelName}.{property.Key} (missing valid fixture)");
            }

            if (!bf105Pairs.Contains((modelName, property.Key)))
            {
                missing.Add($"{modelName}.{property.Key} (missing BF105 fixture)");
            }
        }
    }

    private static bool HasCompiledExpressionId(PortableFunctions functions, string pointer, string expectedId) =>
        functions.HasCompiledProgram(expectedId)
        || (pointer.Contains("/migrations/", StringComparison.Ordinal) && functions.CompiledMigrationCount > 0);

    /// <summary>
    /// Each valid service fixture compiles once the two base members that the graph validator refuses are removed.
    /// Its digest is the SHA-256 of its canonical bytes.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(ValidServiceFixtureNames))]
    public async Task AValidFixtureCompiles(string name)
    {
        var canonical = Canonical(CanonicalGraphJsonConformance.FixtureDocument(name));

        var compilation = ServiceCompiler.CompileJson(canonical);

        await Assert.That(compilation.Diagnostics.Select(diagnostic => $"{diagnostic.Code} {diagnostic.Path} {diagnostic.Message}")).IsEmpty();
        await Assert.That(compilation.Service!.Digest).IsEqualTo(Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(canonical))));
        await Assert.That(compilation.Service.PortableJson).IsEqualTo(canonical);
        await Assert.That(compilation.Service.Graph.FormatVersion).IsEqualTo(4);
    }

    /// <summary>
    /// Every valid <c>ServiceDefinitionV4</c> fixture in <c>cases.json</c> round-trips through
    /// <see cref="PortableServiceWriter.Write"/> and <see cref="ServiceCompiler.CompileJson"/> with zero diagnostics,
    /// identical compiled expression bindings, and identical canonical digest (Class E).
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(ValidServiceFixtureNames))]
    public async Task EveryValidFixtureRoundTripsThroughPortableServiceWriterWithIdenticalBindingsAndDigest(string name)
    {
        var document = CanonicalGraphJsonConformance.FixtureDocument(name);
        var original = Compile(document);
        var originalExpressions = CollectGraphExpressions(original.Graph);
        var shapes = original.Graph.Schemas.ToDictionary(static s => s.Id, static s => s.Shape, StringComparer.Ordinal);
        string rewritten = PortableServiceWriter.Write(original.Graph, originalExpressions, shapes);

        var roundTripped = ServiceCompiler.CompileJson(rewritten);
        await Assert.That(roundTripped.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")).IsEmpty()
            .Because($"PortableServiceWriter -> ServiceCompiler.CompileJson failed for fixture '{name}'.");

        var roundTrippedExpressions = CollectGraphExpressions(roundTripped.Service!.Graph);
        await Assert.That(roundTrippedExpressions.Count).IsEqualTo(originalExpressions.Count);
        foreach (var (bindingId, expression) in originalExpressions)
        {
            await Assert.That(roundTrippedExpressions.TryGetValue(bindingId, out var actual)).IsTrue()
                .Because($"Fixture '{name}' lost binding '{bindingId}' during PortableServiceWriter round-trip.");
            await Assert.That(actual).IsEqualTo(expression);
        }

        string rewrittenAgain = PortableServiceWriter.Write(roundTripped.Service.Graph, roundTrippedExpressions, shapes);
        var secondPass = ServiceCompiler.CompileJson(rewrittenAgain);
        await Assert.That(secondPass.Diagnostics).IsEmpty();
        await Assert.That(secondPass.Service!.Digest).IsEqualTo(roundTripped.Service.Digest);

        var normalizedInput = (JsonObject)document.DeepClone();
        var requiredSchemas = PortableServiceWriter.RequiredSchemas(original.Graph);
        var schemasById = normalizedInput["schemas"]!.AsArray()
            .ToDictionary(static node => (string)node!["id"]!, static node => node!.DeepClone(), StringComparer.Ordinal);
        var orderedSchemas = new JsonArray();
        foreach (string id in requiredSchemas)
        {
            orderedSchemas.Add(schemasById[id]);
        }

        normalizedInput["schemas"] = orderedSchemas;
        var expected = Compile(normalizedInput);
        await Assert.That(roundTripped.Service.Digest).IsEqualTo(expected.Digest)
            .Because($"Canonical digest drifted on PortableServiceWriter round-trip for fixture '{name}'.");
    }

    /// <summary>
    /// A changed guard changes the program digest and the coordinator manifest, and it leaves the worker and
    /// dispatcher manifests equal: those roles bind to the job, pool and schema contracts only. A changed job handler
    /// changes the worker manifest, so the comparison can fail.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AChangedGuardLeavesTheWorkerAndDispatcherManifestsEqual()
    {
        var document = CanonicalGraphJsonConformance.FixtureDocument("branch-case/valid");
        var changed = (JsonObject)document.DeepClone();
        changed["workflows"]![1]!["steps"]![0]!["routes"]![0]!["expression"] = JsonNode.Parse(
            "{\"kind\":\"literal\",\"value\":{\"type\":\"boolean\",\"value\":false}}");
        var handler = (JsonObject)document.DeepClone();
        handler["jobs"]![0]!["handler"] = "orders.charge.v2";

        var original = Compile(document);
        var guard = Compile(changed);
        var job = Compile(handler);

        await Assert.That(guard.Digest).IsNotEqualTo(original.Digest);
        await Assert.That(RoleArtifacts.Write(guard.Coordinator)).IsNotEqualTo(RoleArtifacts.Write(original.Coordinator));
        await Assert.That(RoleArtifacts.Write(guard.Worker)).IsEqualTo(RoleArtifacts.Write(original.Worker));
        await Assert.That(RoleArtifacts.Write(guard.Dispatcher)).IsEqualTo(RoleArtifacts.Write(original.Dispatcher));
        await Assert.That(RoleArtifacts.Write(job.Worker)).IsNotEqualTo(RoleArtifacts.Write(original.Worker));
        await Assert.That(original.Coordinator.Header.GraphDigest).IsEqualTo(original.Digest);
        await Assert.That(original.Worker.Header.GraphDigest).IsNotEqualTo(original.Digest);
    }

    /// <summary>
    /// The coordinator manifest of a format 4 program asks the host for no function: each position carries its
    /// expression. The worker still binds the job handler, and an emitting program gets the terminal capability and
    /// role schema 2, which the coordinator reader accepts.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ExpressionPositionsNeedNoHostFunction()
    {
        var service = Compile(CanonicalGraphJsonConformance.FixtureDocument("dispatch-request/valid"));
        var emitting = Compile(CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid"));
        var requirements = RoleArtifacts.Requirements(service.Coordinator);
        var guard = service.Graph.Workflows[1].Nodes[0].Edges[0].Function!;

        await Assert.That(service.Coordinator.Bindings).IsEmpty();
        await Assert.That(requirements.Bindings).IsEmpty();
        await Assert.That(RoleArtifacts.ReadCoordinator(RoleArtifacts.Write(service.Coordinator), 1, service.Digest).Header.GraphDigest).IsEqualTo(service.Digest);
        await Assert.That(emitting.Coordinator.Header.RequiredCapabilities).Contains(TerminalEmission.Capability);
        await Assert.That(RoleArtifacts.ReadCoordinator(RoleArtifacts.Write(emitting.Coordinator), 2, emitting.Digest).Bindings).IsEmpty();
        await Assert.That(service.Worker.Jobs.Select(job => job.Handler.Id)).IsEquivalentTo(["orders.charge", "orders.settle"]);
        await Assert.That(guard.Id).IsEqualTo("portable.workflows.1.steps.0.routes.0.expression");
        await Assert.That(guard.Expression).IsEqualTo("{\"input\":\"result\",\"kind\":\"field\",\"path\":[]}");
    }

    /// <summary>
    /// A format 4 program can import a format 1 module. The import names the digest that the module has under the rule
    /// of its own format, and a different digest gives <c>BF110</c>.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AFormat4ProgramCanImportAFormat1Module()
    {
        var module = ServiceCompiler.ReadPortableJson(LegacyModule, out var moduleError)!;
        var moduleDigest = ServiceCompiler.CompileJson(LegacyModule).Service!.Digest;
        var modules = new Dictionary<VersionedKey, ServiceDefinition> { [new("lib", 1)] = module };

        var program = WithImport(moduleDigest);
        var compilation = ServiceCompiler.CompileJson(program, modules);
        var wrong = ServiceCompiler.CompileJson(WithImport(new string('0', 64)), modules);

        await Assert.That(moduleError).IsNull();
        await Assert.That(compilation.Diagnostics).IsEmpty();
        await Assert.That(compilation.Service!.Modules.Single().Digest).IsEqualTo(moduleDigest);
        await Assert.That(compilation.Service.Modules.Single().Graph.FormatVersion).IsEqualTo(1);
        await Assert.That(compilation.Service.Coordinator.Header.Imports.Single().Digest).IsEqualTo(moduleDigest);
        await Assert.That(wrong.Diagnostics.Select(diagnostic => diagnostic.Code)).IsEquivalentTo(["BF110"]);
    }

    /// <summary>
    /// A format 1 program can import a format 4 module, whose digest is the SHA-256 of its canonical bytes. A copy of
    /// the module that was changed after it was read cannot use that identity.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AFormat4ModuleIsHashedWithItsOwnRule()
    {
        var text = Canonical(CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid"));
        var module = ServiceCompiler.ReadPortableJson(text, out _)!;
        var digest = ServiceCompiler.CompileJson(text).Service!.Digest;
        var program = LegacyModule.Replace("\"lib\"", "\"app\"", StringComparison.Ordinal).Replace(
            "\"imports\":[]", $"\"imports\":[{{\"key\":{{\"name\":\"orders\",\"version\":1}},\"digest\":\"{digest}\"}}]", StringComparison.Ordinal);

        var accepted = ServiceCompiler.CompileJson(program, new Dictionary<VersionedKey, ServiceDefinition> { [new("orders", 1)] = module });
        var changed = ServiceCompiler.CompileJson(
            program, new Dictionary<VersionedKey, ServiceDefinition> { [new("orders", 1)] = module with { RequiredCapabilities = ["x.v1"] } });

        await Assert.That(accepted.Diagnostics).IsEmpty();
        await Assert.That(accepted.Service!.Modules.Single().Digest).IsEqualTo(digest);
        await Assert.That(changed.Diagnostics.Select(diagnostic => diagnostic.Code)).IsEquivalentTo(["BF110"]);
    }

    /// <summary>
    /// A format 4 model compiles only as the reader built it. A changed copy gives <c>BF102</c>, because its canonical
    /// text no longer describes it.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AChangedFormat4ModelDoesNotCompile()
    {
        var graph = ServiceCompiler.ReadPortableJson(Canonical(CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid")), out _)!;

        var same = ServiceCompiler.Compile(graph);
        var changed = ServiceCompiler.Compile(graph with { RequiredCapabilities = ["x.v1"] });
        var built = ServiceCompiler.Compile(new ServiceDefinition("s", 4, [], [], [], [], [], [], []));

        await Assert.That(same.Diagnostics).IsEmpty();
        await Assert.That(changed.Diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([("BF102", "formatVersion")]);
        await Assert.That(built.Diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([("BF102", "formatVersion")]);
    }

    /// <summary>A format 1 document cannot carry a member that only format 4 has.</summary>
    /// <param name="member">The member and its value.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [Arguments("\"features\":[]")]
    [Arguments("\"schemas\":[]")]
    public async Task AFormat1DocumentCannotCarryFormat4Members(string member)
    {
        var compilation = ServiceCompiler.CompileJson(LegacyModule.Replace("\"imports\":[]", "\"imports\":[]," + member, StringComparison.Ordinal));

        await Assert.That(compilation.Diagnostics.Select(diagnostic => (diagnostic.Code, diagnostic.Path))).IsEquivalentTo([("BF102", "formatVersion")]);
    }

    /// <summary>
    /// The reader refuses a member that the contract does not declare, a missing required member and a value of the
    /// wrong JSON type with <c>BF001</c> at its JSON pointer, a duplicate member name with <c>BF001</c>, and a value
    /// outside its range with <c>BF103</c>.
    /// </summary>
    /// <param name="edit">The edit, as a JSON pointer, an equals sign and the new JSON value, or a pointer and a minus sign to remove the member.</param>
    /// <param name="expected">The id and path of the diagnostic.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [Arguments("/pools/0/extra=1", "BF001 /pools/0")]
    [Arguments("/pools/0/capacity-", "BF001 /pools/0/capacity")]
    [Arguments("/pools/0/capacity=\"8\"", "BF001 /pools/0/capacity")]
    [Arguments("/pools/0/capacity=8.5", "BF001 /pools/0/capacity")]
    [Arguments("/pools/0/capacity=0", "BF103 /pools/0/capacity")]
    [Arguments("/pools/0/capacity=1e30", "BF103 /pools/0/capacity")]
    [Arguments("/serviceKey=\"-bad\"", "BF103 /serviceKey")]
    [Arguments("/workflows/1/steps/0/kind=\"Wait\"", "BF001 /workflows/1/steps/0/kind")]
    [Arguments("/workflows/1/steps/0/emit/projection/kind=\"call\"", "BF001 /workflows/1/steps/0/emit/projection/kind")]
    [Arguments("/workflows/1/steps/0/routes=[]", "BF001 /workflows/1/steps/0")]
    [Arguments("/jobs/0/receiptRetention=\"PT1.0S\"", "BF103 /jobs/0/receiptRetention")]
    [Arguments("/jobs/0/receiptRetention=\"PT1S\\n\"", "BF103 /jobs/0/receiptRetention")]
    [Arguments("/schemas/0/shape/properties/total/format=\"money\"", "BF001 /schemas/0/shape/properties/total/format")]
    [Arguments("/workflows/1/steps/0/action={\"domainName\":\"\\u0085\",\"objectTypeName\":\"o\",\"actionName\":\"a\",\"note\":1}", "BF103 /workflows/1/steps/0/action/domainName")]
    [Arguments("/workflows/1/steps/0/action={\"domainName\":\" \",\"objectTypeName\":\"o\",\"actionName\":\"a\"}", "BF103 /workflows/1/steps/0/action/domainName")]
    public async Task TheReaderRefusesAMemberOutsideTheContract(string edit, string expected)
    {
        var document = CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid");
        var text = Edit(document, edit);

        _ = ServiceCompiler.ReadPortableJson(text, out var diagnostic);

        await Assert.That(diagnostic is null ? "accepted" : $"{diagnostic.Code} {diagnostic.Path}").IsEqualTo(expected);
    }

    /// <summary>An open model accepts a member that it does not declare: the action reference is open in the contract.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AnOpenModelAcceptsAnUndeclaredMember()
    {
        var text = Edit(
            CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid"),
            "/workflows/1/steps/0/action={\"domainName\":\"d\",\"objectTypeName\":\"o\",\"actionName\":\"a\",\"note\":1}");

        var graph = ServiceCompiler.ReadPortableJson(text, out var diagnostic);

        await Assert.That(diagnostic).IsNull();
        await Assert.That(graph!.Workflows[1].Nodes[0].Action!.ActionName).IsEqualTo("a");
    }

    /// <summary>A repeated member name has no canonical form, so the reader refuses it with <c>BF001</c> at its place.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ARepeatedMemberNameIsRefused()
    {
        var text = "{\"formatVersion\":4,\n\"serviceKey\":\"a\",\n\"serviceKey\":\"b\"}";

        _ = ServiceCompiler.ReadPortableJson(text, out var diagnostic);

        await Assert.That((diagnostic!.Code, diagnostic.Path, diagnostic.Source!.Line)).IsEqualTo(("BF001", "$", (int?)3));
    }

    private static List<string> Uncovered(IReadOnlyDictionary<string, string> table)
    {
        var found = new SortedSet<string>(StringComparer.Ordinal);
        var pending = new Queue<Type>([typeof(ServiceDefinition)]);
        var seen = new HashSet<Type>();
        while (pending.Count > 0)
        {
            ProcessPending(found, pending, seen);
        }

        return [.. found.Where(name => !table.ContainsKey(name)).Select(name => "missing " + name),
            .. table.Keys.Where(name => !found.Contains(name)).Order(StringComparer.Ordinal).Select(name => "stale " + name)];

        static void ProcessPending(SortedSet<string> found, Queue<Type> pending, HashSet<Type> seen)
        {
            var type = pending.Dequeue();
            if (!seen.Add(type))
            {
                return;
            }

            if (type.IsEnum)
            {
                foreach (var value in Enum.GetNames(type))
                {
                    found.Add($"{type.Name}.{value}");
                }

                return;
            }

            foreach (var property in type.GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(property => property.Name != "EqualityContract"))
            {
                found.Add($"{type.Name}.{property.Name}");
                var member = Unwrap(property.PropertyType);
                if (member.Namespace is not { } space || !ModelNamespaces.Contains(space))
                {
                    continue;
                }

                pending.Enqueue(member);
            }
        }
    }

    private static Type Unwrap(Type type) =>
        Nullable.GetUnderlyingType(type) is { } inner ? inner
        : type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ImmutableArray<>) ? type.GetGenericArguments()[0]
        : type;

    private static Dictionary<string, JsonNode> LoadSchemaDefinitions()
    {
        var directory = Path.Combine(Path.GetDirectoryName(PortableDeclarationFixtures.Directory)!, "..", "schemas", "json-schema");
        var definitions = new Dictionary<string, JsonNode>(StringComparer.Ordinal);
        foreach (var file in new[] { "ServiceDefinitionV4.json", "PortableExpressionV1.json" })
        {
            foreach (var entry in JsonNode.Parse(File.ReadAllText(Path.Combine(directory, file)))!["$defs"]!.AsObject())
            {
                definitions[entry.Key] = entry.Value!;
            }
        }

        var action = JsonNode.Parse(File.ReadAllText(Path.Combine(directory, "ActionReferenceV1.json")))!;
        definitions["ActionReferenceV1"] = action;
        return definitions;
    }

    private static List<string> ContractDifferences(IReadOnlyDictionary<string, string> described, IReadOnlyDictionary<string, JsonNode> schemas) =>
        [.. described.Where(entry => !schemas.TryGetValue(entry.Key, out var schema) || DescribeSchema(schema) != entry.Value)
            .Select(entry => entry.Key).Order(StringComparer.Ordinal)];

    private static string DescribeSchema(JsonNode schema)
    {
        if (schema["anyOf"] is JsonArray arms)
        {
            return "anyOf " + string.Join(" ", arms.Select(arm => DescribeUse(arm!)).Order(StringComparer.Ordinal));
        }

        if (schema["unevaluatedProperties"] is { } value)
        {
            return "map<" + DescribeUse(value) + ">";
        }

        if (schema["enum"] is JsonArray values)
        {
            return "enum " + string.Join("|", values.Select(item => (string)item!));
        }

        var type = (string?)schema["type"];
        if (type == "object")
        {
            var text = new StringBuilder("object");
            text.Append(schema["additionalProperties"] is JsonValue closed && !(bool)closed ? " closed" : " open");
            var required = schema["required"]?.AsArray().Select(item => (string)item!).ToHashSet(StringComparer.Ordinal) ?? [];
            foreach (var property in schema["properties"]!.AsObject().OrderBy(property => property.Key, StringComparer.Ordinal))
            {
                text.Append(' ').Append(property.Key).Append(required.Contains(property.Key) ? "!" : "?").Append('=').Append(DescribeUse(property.Value!));
            }

            return text.ToString();
        }

        if (schema["const"] is { } constant)
        {
            return "const:" + constant.ToJsonString().Trim('"');
        }

        return type switch
        {
            "string" => "string" + ((int?)schema["minLength"] is 1 ? " min1" : string.Empty)
                + ((string?)schema["pattern"] is { } pattern ? " pattern:" + pattern : string.Empty),
            "integer" => $"integer[{(long)schema["minimum"]!},{(long)schema["maximum"]!}]",
            "boolean" => "boolean",
            "array" => "array<" + DescribeUse(schema["items"]!) + ">"
                + ((int?)schema["minItems"] is { } minimum && minimum > 0 ? $" min{minimum}" : string.Empty)
                + ((bool?)schema["uniqueItems"] is true ? " unique" : string.Empty),
            _ => "unknown " + schema.ToJsonString(),
        };
    }

    private static string DescribeUse(JsonNode schema) => (string?)schema["$ref"] is { } reference
        ? "ref:" + reference[(reference.LastIndexOf('/') + 1)..].Replace(".json", string.Empty, StringComparison.Ordinal)
        : DescribeSchema(schema);

    private static string Canonical(JsonNode document) =>
        CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(document.ToJsonString()), out var canonical, out _)
            ? Encoding.UTF8.GetString(canonical)
            : throw new InvalidOperationException("The document has no canonical form.");

    private static CompiledService Compile(JsonNode document)
    {
        var compilation = ServiceCompiler.CompileJson(Canonical(document));
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics.Select(diagnostic => $"{diagnostic.Code} {diagnostic.Path} {diagnostic.Message}")));
    }

    private static string WithImport(string digest)
    {
        var document = CanonicalGraphJsonConformance.FixtureDocument("features-absent/valid");
        document["imports"] = JsonNode.Parse($"[{{\"key\":{{\"name\":\"lib\",\"version\":1}},\"digest\":\"{digest}\"}}]");
        return Canonical(document);
    }

    private static string Edit(JsonObject document, string edit)
    {
        var remove = edit.EndsWith('-') && !edit.Contains('=', StringComparison.Ordinal);
        var separator = edit.IndexOf('=', StringComparison.Ordinal);
        var pointer = remove ? edit[..^1] : edit[..separator];
        var segments = pointer.Split('/').Skip(1).ToArray();
        JsonNode parent = document;
        foreach (var segment in segments[..^1])
        {
            parent = parent is JsonArray array ? array[int.Parse(segment, System.Globalization.CultureInfo.InvariantCulture)]! : parent[segment]!;
        }

        var last = segments[^1];
        if (remove)
        {
            parent.AsObject().Remove(last);
            return document.ToJsonString();
        }

        var text = document.ToJsonString();
        const string Marker = "\"__edit__\"";
        parent[last] = "__edit__";
        return document.ToJsonString().Replace(Marker, edit[(separator + 1)..], StringComparison.Ordinal) is var edited && edited != text
            ? edited
            : throw new InvalidOperationException("The edit changed nothing.");
    }

    /// <summary>
    /// Verifies that writing a compiled <c>Sleep.until</c> service graph via <see cref="PortableServiceWriter"/>
    /// emits <c>until</c> without a dummy <c>duration</c> literal and round-trips cleanly.
    /// </summary>
    [Test]
    public async Task SleepUntilRoundTripsThroughPortableServiceWriterAndReader()
    {
        var original = Compile(CanonicalGraphJsonConformance.FixtureDocument("sleep-until/valid"));
        var expressions = CollectGraphExpressions(original.Graph);
        var shapes = original.Graph.Schemas.ToDictionary(static s => s.Id, static s => s.Shape, StringComparer.Ordinal);
        string rewritten = PortableServiceWriter.Write(original.Graph, expressions, shapes);

        var sleepStepJson = JsonNode.Parse(rewritten)!["workflows"]![1]!["steps"]!.AsArray()
            .Single(static s => (string)s!["kind"]! == "Sleep")!.AsObject();
        await Assert.That(sleepStepJson.ContainsKey("duration")).IsFalse();
        await Assert.That(sleepStepJson.ContainsKey("until")).IsTrue();

        var roundTripped = ServiceCompiler.CompileJson(rewritten);
        await Assert.That(roundTripped.Diagnostics).IsEmpty();
        string secondRewrite = PortableServiceWriter.Write(roundTripped.Service!.Graph, expressions, shapes);
        var secondPass = ServiceCompiler.CompileJson(secondRewrite);
        await Assert.That(secondPass.Diagnostics).IsEmpty();
        await Assert.That(secondPass.Service!.Digest).IsEqualTo(roundTripped.Service.Digest);
        var sleepNode = roundTripped.Service.Graph.Workflows[1].Nodes.Single(static n => n.Kind == NodeKind.Sleep);
        await Assert.That(sleepNode.Function).IsNotNull();
        await Assert.That(sleepNode.Function!.OutputSchema).IsEqualTo(PlatformSchemas.Instant);
        await Assert.That(sleepNode.Function.Expression).IsNotNull();
    }

    private static Dictionary<string, string> CollectGraphExpressions(ServiceDefinition graph)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pool in graph.Pools)
        {
            AddBindingExpression(map, pool.Tenant);
            AddBindingExpression(map, pool.FairnessKey);
        }

        foreach (var schedule in graph.Schedules)
        {
            AddBindingExpression(map, schedule.Input);
        }

        foreach (var workflow in graph.Workflows)
        {
            CollectWorkflowExpressions(map, workflow);
        }

        return map;
    }

    private static void CollectWorkflowExpressions(Dictionary<string, string> map, WorkflowDefinition workflow)
    {
        foreach (var node in workflow.Nodes)
        {
            AddBindingExpression(map, node.Function);
            AddBindingExpression(map, node.Dispatch?.Request);
            AddBindingExpression(map, node.Dispatch?.Operation);
            AddBindingExpression(map, node.Dispatch?.Deadline);
            AddBindingExpression(map, node.Subworkflow?.Input);
            AddBindingExpression(map, node.Subworkflow?.Completion);
            AddBindingExpression(map, node.Compensation?.Function);
            AddBindingExpression(map, node.Compensation?.Dispatch?.Request);
            AddBindingExpression(map, node.Compensation?.Dispatch?.Operation);
            AddBindingExpression(map, node.Compensation?.Dispatch?.Deadline);
            AddBindingExpression(map, node.Compensation?.Dispatch?.OnSuccess);
            AddBindingExpression(map, node.Emit?.Projection);
            foreach (var edge in node.Edges)
            {
                AddBindingExpression(map, edge.Function);
            }
        }
    }

    private static void AddBindingExpression(Dictionary<string, string> map, BindingReference? binding)
    {
        if (binding?.Expression is { } expr)
        {
            map[binding.Id] = expr;
        }
    }

    /// <summary>
    /// Verifies that a hand-built non-portable <c>NodeKind.Sleep</c> node with an Instant-output named binding
    /// (without an inline <c>Expression</c>) is rejected during graph validation rather than failing at runtime.
    /// </summary>
    [Test]
    public async Task NamedInstantSleepBindingWithoutExpressionIsRejected()
    {
        var original = Compile(CanonicalGraphJsonConformance.FixtureDocument("sleep-until/valid"));
        var graph = original.Graph;
        var workflow = graph.Workflows[1];
        var updatedNodes = workflow.Nodes.Select(static node =>
            node.Kind == NodeKind.Sleep && node.Function is not null
                ? node with { Function = node.Function with { Expression = null } }
                : node).ToImmutableArray();
        var updatedWorkflows = graph.Workflows.SetItem(1, workflow with { Nodes = updatedNodes });
        var brokenGraph = graph with { Workflows = updatedWorkflows };

        var compilation = ServiceCompiler.Compile(brokenGraph);
        await Assert.That(compilation.Service).IsNull();
        await Assert.That(compilation.Diagnostics).IsNotEmpty();
    }
}
