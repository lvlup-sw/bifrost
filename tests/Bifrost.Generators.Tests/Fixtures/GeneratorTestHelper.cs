// -----------------------------------------------------------------------
// <copyright file="GeneratorTestHelper.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Fixtures;

/// <summary>
/// Provides test infrastructure for running source generators in tests backed by
/// the shared <see cref="InMemoryCompilationHost"/> reference manager (U-24, BFI035).
/// </summary>
public static class GeneratorTestHelper
{
    private static readonly CSharpCompilationOptions LibraryOptions =
        new(OutputKind.DynamicallyLinkedLibrary);

    private static readonly SyntaxTree GlobalUsingCollectionsTree =
        CSharpSyntaxTree.ParseText("global using System.Collections.Generic;");

    /// <summary>
    /// Runs the workflow generator against the provided source code.
    /// </summary>
    /// <param name="source">The source code to compile and run the generator against.</param>
    /// <returns>The generator driver run result containing generated output and diagnostics.</returns>
    public static GeneratorDriverRunResult RunGenerator(string source)
    {
        return RunGenerator<WorkflowIncrementalGenerator>(source);
    }

    /// <summary>
    /// Runs the workflow generator only after proving that the authored fixture itself compiles.
    /// </summary>
    /// <param name="source">The source code to compile and run the generator against.</param>
    /// <param name="allowedGeneratorErrorIds">
    /// Generator error identifiers that the calling negative test will assert explicitly.
    /// </param>
    /// <returns>The generator driver run result containing generated output and diagnostics.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the authored source or generated output has compiler errors, or when the
    /// generator reports an unexpected error.
    /// </exception>
    public static GeneratorDriverRunResult RunGeneratorWithValidInput(
        string source,
        params string[] allowedGeneratorErrorIds) =>
        RunGeneratorWithValidInput(
            source,
            [new WorkflowIncrementalGenerator()],
            [],
            allowedGeneratorErrorIds,
            allowInvalidOutputAfterExpectedError: false);

    public static GeneratorDriverRunResult RunGeneratorWithValidInput(
        string source,
        IEnumerable<AdditionalText> additionalTexts,
        params string[] allowedGeneratorErrorIds) =>
        RunGeneratorWithValidInput(
            source,
            [new WorkflowIncrementalGenerator()],
            additionalTexts,
            allowedGeneratorErrorIds,
            allowInvalidOutputAfterExpectedError: false);

    public static GeneratorDriverRunResult RunRejectedTopologyWithValidInput(
        string source,
        params string[] allowedGeneratorErrorIds) =>
        RunGeneratorWithValidInput(
            source,
            [new WorkflowIncrementalGenerator()],
            [],
            allowedGeneratorErrorIds,
            allowInvalidOutputAfterExpectedError: true);

    public static GeneratorDriverRunResult RunGeneratorWithValidInput<TGenerator>(
        string source,
        params string[] allowedGeneratorErrorIds)
        where TGenerator : IIncrementalGenerator, new() =>
        RunGeneratorWithValidInput(
            source,
            [new TGenerator()],
            [],
            allowedGeneratorErrorIds,
            allowInvalidOutputAfterExpectedError: false);

    /// <summary>
    /// Runs the specified generator against the provided source code.
    /// </summary>
    /// <typeparam name="TGenerator">The type of incremental generator to run.</typeparam>
    /// <param name="source">The source code to compile and run the generator against.</param>
    /// <returns>The generator driver run result containing generated output and diagnostics.</returns>
    public static GeneratorDriverRunResult RunGenerator<TGenerator>(string source)
        where TGenerator : IIncrementalGenerator, new()
    {
        ArgumentNullException.ThrowIfNull(source, nameof(source));

        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var compilation = InMemoryCompilationHost.CreateFromHost(
            assemblyName: "Bifrost.Generators.Tests",
            syntaxTrees: [syntaxTree],
            options: LibraryOptions);

        var generator = new TGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver = driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out _,
            out _);

        return driver.GetRunResult();
    }

    /// <summary>
    /// Gets the generated source code from the run result by hint name suffix.
    /// </summary>
    /// <param name="result">The generator driver run result.</param>
    /// <param name="hintNameSuffix">The suffix of the hint name to find (e.g., "Phase.g.cs").</param>
    /// <returns>The generated source code, or empty string if not found.</returns>
    public static string GetGeneratedSource(GeneratorDriverRunResult result, string hintNameSuffix)
    {
        ArgumentNullException.ThrowIfNull(result, nameof(result));
        ArgumentNullException.ThrowIfNull(hintNameSuffix, nameof(hintNameSuffix));

        return result.GeneratedTrees
            .FirstOrDefault(t => t.FilePath.EndsWith(hintNameSuffix, StringComparison.Ordinal))
            ?.GetText()
            .ToString() ?? string.Empty;
    }

    /// <summary>
    /// Gets the compilation diagnostics (errors/warnings) after running the generator.
    /// </summary>
    /// <param name="source">The source code to compile.</param>
    /// <returns>The collection of compilation diagnostics.</returns>
    public static IEnumerable<Diagnostic> GetCompilationDiagnostics(string source)
    {
        ArgumentNullException.ThrowIfNull(source, nameof(source));

        var syntaxTree = CSharpSyntaxTree.ParseText(source);
        var compilation = InMemoryCompilationHost.CreateFromHost(
            assemblyName: "Bifrost.Generators.Tests",
            syntaxTrees: [syntaxTree],
            options: LibraryOptions);

        var generator = new WorkflowIncrementalGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out var outputCompilation,
            out _);

        return outputCompilation.GetDiagnostics();
    }

    /// <summary>Gets compiler diagnostics for authored source before generated trees are added.</summary>
    /// <param name="source">The source code to compile.</param>
    /// <returns>The authored compilation diagnostics.</returns>
    public static IEnumerable<Diagnostic> GetInputCompilationDiagnostics(string source)
    {
        ArgumentNullException.ThrowIfNull(source, nameof(source));

        var compilation = InMemoryCompilationHost.CreateFromHost(
            assemblyName: "Bifrost.Generators.Tests",
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(source),
                GlobalUsingCollectionsTree,
            ],
            options: LibraryOptions);

        return compilation.GetDiagnostics();
    }

    /// <summary>
    /// Runs the workflow generator with MSBuild properties visible to it, so a test can
    /// exercise behavior a project opts into.
    /// </summary>
    /// <param name="source">The source code to compile and run the generator against.</param>
    /// <param name="globalProperties">
    /// MSBuild property names (without the <c>build_property.</c> prefix) and values.
    /// </param>
    /// <param name="allowedGeneratorErrorIds">
    /// Generator error identifiers the calling test will assert explicitly.
    /// </param>
    /// <returns>The generator driver run result.</returns>
    public static GeneratorDriverRunResult RunGeneratorWithProperties(
        string source,
        IReadOnlyDictionary<string, string> globalProperties,
        params string[] allowedGeneratorErrorIds) =>
        RunGeneratorWithValidInput(
            source,
            [new WorkflowIncrementalGenerator()],
            [],
            allowedGeneratorErrorIds,
            allowInvalidOutputAfterExpectedError: false,
            globalProperties);

    /// <summary>
    /// Runs <see cref="WorkflowIncrementalGenerator"/> over <paramref name="source"/> under the
    /// given compilation options and returns the generator diagnostics as the consumer build
    /// sees them.
    /// </summary>
    /// <param name="source">The C# source to compile.</param>
    /// <param name="options">The compilation options, including any specific diagnostic options.</param>
    /// <returns>The generator diagnostics that survive the compilation options.</returns>
    public static ImmutableArray<Diagnostic> RunWorkflowGeneratorThroughDriverFilter(
        string source,
        CSharpCompilationOptions options) =>
        RunWorkflowGeneratorThroughDriverFilter(source, options, globalProperties: null);

    /// <summary>
    /// Runs the workflow generator through the driver's diagnostic filter with MSBuild
    /// properties visible to it.
    /// </summary>
    /// <param name="source">The C# source to compile.</param>
    /// <param name="options">The compilation options, including diagnostic options.</param>
    /// <param name="globalProperties">
    /// MSBuild property names (without the <c>build_property.</c> prefix) and values.
    /// </param>
    /// <returns>The generator diagnostics that survive the compilation options.</returns>
    public static ImmutableArray<Diagnostic> RunWorkflowGeneratorThroughDriverFilter(
        string source,
        CSharpCompilationOptions options,
        IReadOnlyDictionary<string, string>? globalProperties)
    {
        ArgumentNullException.ThrowIfNull(source, nameof(source));
        ArgumentNullException.ThrowIfNull(options, nameof(options));

        var compilation = InMemoryCompilationHost.CreateFromHost(
            assemblyName: "Bifrost.Generators.Tests",
            syntaxTrees: [CSharpSyntaxTree.ParseText(source)],
            options: options);

        EnsureNoCompilerErrors(
            compilation.GetDiagnostics(),
            "The fixture source does not compile before generation");

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: [],
            parseOptions: null,
            optionsProvider: globalProperties is null
                ? null
                : new GlobalPropertyOptionsProvider(globalProperties));
        driver = driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out _,
            out var diagnostics);

        var driverCrashes = diagnostics
            .Where(static diagnostic => diagnostic.Id is "CS8784" or "CS8785")
            .ToArray();
        if (driverCrashes.Length > 0)
        {
            throw new InvalidOperationException(
                "The generator crashed inside the driver: " + DescribeDiagnostics(driverCrashes));
        }

        return diagnostics;
    }

    /// <summary>
    /// Gets the ambient compile graph every fixture compilation references.
    /// </summary>
    /// <returns>The metadata references for a fixture compilation.</returns>
    internal static List<MetadataReference> GetCompileGraphReferences() =>
        new(InMemoryCompilationHost.HostReferences);

    private static GeneratorDriverRunResult RunGeneratorWithValidInput(
        string source,
        IEnumerable<IIncrementalGenerator> generators,
        IEnumerable<AdditionalText> additionalTexts,
        IReadOnlyCollection<string> allowedGeneratorErrorIds,
        bool allowInvalidOutputAfterExpectedError,
        IReadOnlyDictionary<string, string>? globalProperties = null)
    {
        ArgumentNullException.ThrowIfNull(source, nameof(source));
        ArgumentNullException.ThrowIfNull(generators, nameof(generators));
        ArgumentNullException.ThrowIfNull(additionalTexts, nameof(additionalTexts));
        ArgumentNullException.ThrowIfNull(allowedGeneratorErrorIds, nameof(allowedGeneratorErrorIds));

        var compilation = InMemoryCompilationHost.CreateFromHost(
            assemblyName: "Bifrost.Generators.Tests",
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(source),
                GlobalUsingCollectionsTree,
            ],
            options: LibraryOptions);

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: generators.Select(static generator => generator.AsSourceGenerator()),
            additionalTexts: additionalTexts.ToArray(),
            parseOptions: null,
            optionsProvider: globalProperties is null
                ? null
                : new GlobalPropertyOptionsProvider(globalProperties));
        driver = driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out var outputCompilation,
            out var driverDiagnostics);

        var allowedIds = new HashSet<string>(allowedGeneratorErrorIds, StringComparer.Ordinal);
        var unexpectedDriverErrors = driverDiagnostics
            .Where(diagnostic =>
                (diagnostic.Severity == DiagnosticSeverity.Error
                    && !allowedIds.Contains(diagnostic.Id))
                || diagnostic.Id is "CS8784" or "CS8785")
            .ToArray();
        if (unexpectedDriverErrors.Length > 0)
        {
            throw new InvalidOperationException(
                "The generator fixture produced unexpected driver errors: "
                + DescribeDiagnostics(unexpectedDriverErrors));
        }

        var hasExpectedGeneratorError = driverDiagnostics.Any(diagnostic =>
            diagnostic.Severity == DiagnosticSeverity.Error
            && allowedIds.Contains(diagnostic.Id));
        if (!hasExpectedGeneratorError || !allowInvalidOutputAfterExpectedError)
        {
            EnsureNoCompilerErrors(
                outputCompilation.GetDiagnostics(),
                "The generated output does not compile");
            return driver.GetRunResult();
        }

        EnsureNoCompilerErrors(
            compilation.GetDiagnostics(),
            "The generator fixture does not compile before generation");
        return driver.GetRunResult();
    }

    private static void EnsureNoCompilerErrors(
        IEnumerable<Diagnostic> diagnostics,
        string message)
    {
        var errors = diagnostics
            .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
            .ToArray();
        if (errors.Length > 0)
        {
            throw new InvalidOperationException(message + ": " + DescribeDiagnostics(errors));
        }
    }

    private static string DescribeDiagnostics(IEnumerable<Diagnostic> diagnostics) =>
        string.Join(" | ", diagnostics.Select(static diagnostic =>
            diagnostic.Id + ": " + diagnostic.GetMessage()));
}
