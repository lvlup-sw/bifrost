// =============================================================================
// <copyright file="PackagingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO.Compression;
using System.Text.Json;

namespace Bifrost.Contracts.Tests;

/// <summary>
/// Packaging-level tests for the <c>LevelUp.Bifrost.Contracts</c> NuGet package:
/// the assembly identity (T1) and the JSON Schema content-file wiring (T4).
/// </summary>
[Property("Category", "Unit")]
[NotInParallel("tsp-compile")]
public class PackagingTests
{
    /// <summary>
    /// Verifies the contracts assembly is identifiable as the project that backs
    /// the <c>LevelUp.Bifrost.Contracts</c> package. The assembly name is the
    /// in-repo project name (<c>Bifrost.Platform.Contracts</c>); the NuGet PackageId is
    /// <c>LevelUp.Bifrost.Contracts</c> (asserted at pack time in T4).
    /// </summary>
    [Test]
    public async Task Package_Identity_IsLevelUpBifrostContracts()
    {
        var assembly = typeof(Bifrost.Contracts.ContractsMarker).Assembly;

        await Assert.That(assembly.GetName().Name).IsEqualTo("Bifrost.Platform.Contracts");
    }

    /// <summary>
    /// Packs the contracts project and asserts the emitted JSON Schema files are
    /// embedded under <c>contentFiles/any/any/schemas/platform/</c> so language-neutral
    /// consumers (Exarchos) receive them with the NuGet package.
    /// </summary>
    [Test]
    [Property("Category", "Pack")]
    public async Task Nupkg_Contains_SchemasUnderContentFiles()
    {
        var projectDir = Path.Combine(RepoLayout.RepoRoot, "src", "Bifrost.Contracts");
        var outputDir = Directory.CreateTempSubdirectory("contracts-pack-").FullName;

        try
        {
            var pack = await Cli.RunAsync(
                "dotnet",
                $"pack \"{Path.Combine(projectDir, "Bifrost.Contracts.csproj")}\" -c Release -o \"{outputDir}\"");

            await Assert.That(pack.ExitCode).IsEqualTo(0).Because(pack.Output);

            var nupkg = Directory.GetFiles(outputDir, "LevelUp.Bifrost.Contracts.*.nupkg")
                .FirstOrDefault(p => !p.EndsWith(".symbols.nupkg", StringComparison.Ordinal));

            await Assert.That(nupkg).IsNotNull();

            using var archive = ZipFile.OpenRead(nupkg!);
            var schemaEntries = archive.Entries
                .Where(e => e.FullName.StartsWith("contentFiles/any/any/schemas/platform/", StringComparison.Ordinal)
                    && e.FullName.EndsWith(".json", StringComparison.Ordinal))
                .ToList();

            await Assert.That(schemaEntries).IsNotEmpty();
        }
        finally
        {
            Directory.Delete(outputDir, recursive: true);
        }
    }

    // The fixtures are content (T32): ensure they exist on disk first — the
    // #53 export writes them under artifacts/builder-fixtures/.
    // Read the packed version from the canonical file name.
    // The package manifest must carry the same version.
    // All four families' schemas embedded under contentFiles/.../schemas/.
    // 0.13.0 — the #193 kernel. The authority lattice must cross the wire (it
    // was CLR-only), and the #204 manifest root must ship, or the kernel is
    // present in TypeSpec and absent from the artifact consumers actually read.
    // The #53 builder fixtures embedded under contentFiles/.../fixtures/.
    // The compiled contracts assembly ships under lib/.
    // 0.19.0 — the four design unit roots (DR-3) and the lifecycle table
    // root ship with the other schemas. The corpus and the table itself
    // ship in the npm package only (NpmPackageParityTests).
    // The #53 builder fixtures embedded under contentFiles/.../fixtures/.
    /// <summary>
    /// Verifies that the NuGet package matches the npm version and includes the
    /// contracts assembly, schemas, and fixtures used by downstream consumers.
    /// </summary>
    [Test]
    [Property("Category", "Pack")]
    public async Task Package_MatchesNpmVersionAndIncludesKernelSlotsAndExistingContent()
    {
        var projectDir = Path.Combine(RepoLayout.RepoRoot, "src", "Bifrost.Contracts");
        await using var npmManifest = File.OpenRead(Path.Combine(RepoLayout.RepoRoot, "contracts", "package.json"));
        using var npmMetadata = await JsonDocument.ParseAsync(npmManifest);
        var expectedVersion = npmMetadata.RootElement.GetProperty("version").GetString();
        await Assert.That(expectedVersion).IsNotNullOrWhiteSpace();

        await EnsureFixturesExportedAsync();

        var outputDir = Directory.CreateTempSubdirectory("contracts-pack-").FullName;

        try
        {
            var pack = await Cli.RunAsync(
                "dotnet",
                $"pack \"{Path.Combine(projectDir, "Bifrost.Contracts.csproj")}\" -c Release -o \"{outputDir}\"");

            await Assert.That(pack.ExitCode).IsEqualTo(0).Because(pack.Output);

            var nupkg = Directory.GetFiles(outputDir, "LevelUp.Bifrost.Contracts.*.nupkg")
                .FirstOrDefault(p => !p.EndsWith(".symbols.nupkg", StringComparison.Ordinal));
            await Assert.That(nupkg).IsNotNull();

            var fileName = Path.GetFileName(nupkg!);
            await Assert.That(fileName).IsEqualTo($"LevelUp.Bifrost.Contracts.{expectedVersion}.nupkg")
                .Because($"the package must version at exactly {expectedVersion}. Found {fileName}.");

            using var archive = ZipFile.OpenRead(nupkg!);

            var nuspec = archive.Entries.First(e =>
                e.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
            using (var reader = new StreamReader(nuspec.Open()))
            {
                var nuspecXml = await reader.ReadToEndAsync();
                await Assert.That(nuspecXml).Contains($"<version>{expectedVersion}</version>")
                    .Because($"the .nuspec must declare version {expectedVersion}.");
            }

            string[] entries = [.. archive.Entries.Select(e => e.FullName)];
            foreach (var fixture in new[] { "bifrost.md", "exarchos.md", "manifest.json", "cases.json" })
            {
                await Assert.That(entries).Contains("contentFiles/any/any/invariant-fixtures/" + fixture);
            }

            const string schemaPath = "contentFiles/any/any/schemas/platform/";
            await Assert.That(entries).Contains(schemaPath + "json-schema/AgwfEntryForkFrameConflict.json");
            await Assert.That(entries).Contains(schemaPath + "json-schema/AgwfEntryInvalidStepIdentifier.json");
            await Assert.That(entries).Contains(schemaPath + "json-schema/AgwfEntryRetryMaxAttemptsAboveLimit.json");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("SdlcEventEnvelope.json", StringComparison.Ordinal))
                .Because("the events family schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("WorkflowDefinitionV1.json", StringComparison.Ordinal))
                .Because("the workflow-IR family schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("InvariantEntry.json", StringComparison.Ordinal))
                .Because("the diagnostics (invariant) family schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("InspectPositionRequest.json", StringComparison.Ordinal))
                .Because("the ontology action schema and decorator metadata must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("ActionPredicateV1.json", StringComparison.Ordinal))
                .Because("the versioned typed action-predicate schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("ActionReferenceV1.json", StringComparison.Ordinal))
                .Because("the workflow step action-reference schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("CompensationConfiguration.json", StringComparison.Ordinal))
                .Because("the typed compensation schema must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("ActionLinkPathSegmentV1.json", StringComparison.Ordinal))
                .Because("every relation-path schema reference must resolve inside the package.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("AgwfEntryDuplicatePermittedForkTrigger.json", StringComparison.Ordinal))
                .Because("the AGWF037 entry schema must be embedded so Exarchos can derive the new code.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("AgwfEntryDuplicateCompensationSeed.json", StringComparison.Ordinal))
                .Because("the AGWF038 entry schema must be embedded so Exarchos can derive the new code.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith("contentFiles/any/any/diagnostics/", StringComparison.Ordinal)
                && e.EndsWith("agwf-catalog.json", StringComparison.Ordinal))
                .Because("the AGWF catalog must ship under diagnostics/ for Exarchos extract.");

            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("/AuthorityLatticeV1.json", StringComparison.Ordinal))
                .Because("the wire projection of the #165 authority lattice must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("/WorkflowAuthorityV1.json", StringComparison.Ordinal))
                .Because("the kernel authority frame must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("/ActionContractV1.json", StringComparison.Ordinal))
                .Because("the action contract document must be embedded.");
            await Assert.That(entries).Contains(e =>
                e.StartsWith(schemaPath, StringComparison.Ordinal)
                && e.EndsWith("/ProofCatalogV1.json", StringComparison.Ordinal))
                .Because("the #204 portable proof manifest root must be embedded.");

            foreach (var root in new[]
            {
                "DesignUnitV1", "DesignUnitLinkV1", "DesignUnitStateV1", "DesignUnitResultV1", "DesignUnitLifecycleV1",
            })
            {
                await Assert.That(entries).Contains(schemaPath + "json-schema/" + root + ".json")
                    .Because($"the design unit root {root} must be embedded.");
            }

            var fixtureEntries = entries
                .Where(e => e.StartsWith("contentFiles/any/any/fixtures/", StringComparison.Ordinal)
                    && e.EndsWith(".json", StringComparison.Ordinal))
                .ToList();
            await Assert.That(fixtureEntries.Count).IsGreaterThanOrEqualTo(100)
                .Because("Exarchos extracts the ≥100 builder fixtures from the package.");

            await Assert.That(entries).Contains(e =>
                e.StartsWith("lib/", StringComparison.Ordinal)
                && e.EndsWith("Bifrost.Contracts.dll", StringComparison.Ordinal))
                .Because("the compiled contracts assembly must ship in the package.");
        }
        finally
        {
            Directory.Delete(outputDir, recursive: true);
        }
    }

    /// <summary>
    /// S1–S4 (#63–#66) — the SMQ schemas are embedded as NuGet content. Packs the
    /// project and asserts the four new top-level schemas (and the union arm
    /// schemas) land under <c>contentFiles/any/any/schemas/platform/</c> so language-neutral
    /// consumers (Exarchos) receive them with the package and can derive Zod.
    /// </summary>
    [Test]
    [Property("Category", "Pack")]
    public async Task Packaging_SmqSchemas_EmbeddedAsContent()
    {
        var projectDir = Path.Combine(RepoLayout.RepoRoot, "src", "Bifrost.Contracts");
        var outputDir = Directory.CreateTempSubdirectory("contracts-pack-smq-").FullName;

        try
        {
            await ProcessItemAsync(projectDir, outputDir);
        }
        finally
        {
            Directory.Delete(outputDir, recursive: true);
        }

        static async ValueTask ProcessItemAsync(string projectDir, string outputDir)
        {
            var pack = await Cli.RunAsync(
                "dotnet",
                $"pack \"{Path.Combine(projectDir, "Bifrost.Contracts.csproj")}\" -c Release -o \"{outputDir}\"");

            await Assert.That(pack.ExitCode).IsEqualTo(0).Because(pack.Output);

            var nupkg = Directory.GetFiles(outputDir, "LevelUp.Bifrost.Contracts.*.nupkg")
                .FirstOrDefault(p => !p.EndsWith(".symbols.nupkg", StringComparison.Ordinal));
            await Assert.That(nupkg).IsNotNull();

            using var archive = ZipFile.OpenRead(nupkg!);
            string[] entries = [.. archive.Entries.Select(e => e.FullName)];
            foreach (var fixture in new[] { "bifrost.md", "exarchos.md", "manifest.json", "cases.json" })
            {
                await Assert.That(entries).Contains("contentFiles/any/any/invariant-fixtures/" + fixture);
            }

            const string schemaPath = "contentFiles/any/any/schemas/platform/";
            string[] required =
            [
                "MergeGateDecision.json",
                "JourneyResult.json",
                "WorkflowCatalog.json",
                "WorkflowRef.json",
                "ResponseMetaV1.json",
                "DegradedReason.json",
                "NextAction.json",
                "RunBuildkitePipelineAction.json",
                "EscalateHumanAction.json",
                "BuildkitePipelineParams.json",
                "CatalogWorkflowRef.json",
                "AuthoredWorkflowRef.json",
                "MergeQueueMetaV1.json",
                "PerfMetaV1.json",
                "JourneyOutcome.json",
                "BudgetConsumedV1.json",
                "MergeDecision.json",
                "DiffClassification.json",
                "FallbackReason.json",
                "JourneyOutcomeStatus.json",
            ];

            foreach (var schema in required)
            {
                await Assert.That(entries).Contains(e =>
                    e.StartsWith(schemaPath, StringComparison.Ordinal)
                    && e.EndsWith("/" + schema, StringComparison.Ordinal))
                    .Because($"the SMQ schema {schema} must be embedded under {schemaPath}.");
            }
        }
    }

    /// <summary>
    /// Ensures the #53 builder fixtures are present on disk (the packaging step
    /// embeds them as content). Runs the fixture-export entry point if absent.
    /// </summary>
    private static Task EnsureFixturesExportedAsync() => BuilderFixtures.EnsureExportedAsync();
}
