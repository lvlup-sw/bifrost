// =============================================================================
// <copyright file="LiveStateReducerCompiler.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using System.Runtime.Loader;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

using Strategos.Abstractions;

namespace Strategos.Benchmarks.Subsystems.StateReduction;

/// <summary>
/// Compiles live <c>StateReducerIncrementalGenerator</c> output in Release mode for benchmark fixtures.
/// </summary>
internal static class LiveStateReducerCompiler
{
    private const string GeneratorTypeName = "Strategos.Generators.StateReducerIncrementalGenerator";

    private const string StateModelsSource = """
        using System;
        using System.Collections.Generic;
        using System.Collections.Immutable;
        using Strategos.Abstractions;
        using Strategos.Attributes;

        namespace Strategos.Benchmarks.Subsystems.StateReduction;

        [WorkflowState]
        public sealed record StateReductionAppendState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int Iteration { get; init; }
            [Append]
            public IReadOnlyList<string> Items { get; init; } = [];
        }

        [WorkflowState]
        public sealed record StateReductionMergeState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int Iteration { get; init; }
            [Merge]
            public IReadOnlyDictionary<string, int> Metadata { get; init; } = ImmutableDictionary<string, int>.Empty;
        }

        [WorkflowState]
        public sealed record StateReductionMixedState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int Iteration { get; init; }
            public string LastStep { get; init; } = string.Empty;
            [Append]
            public IReadOnlyList<string> AuditTrail { get; init; } = [];
            [Merge]
            public IReadOnlyDictionary<string, int> Metrics { get; init; } = ImmutableDictionary<string, int>.Empty;
        }
        """;

    private static readonly Lazy<CompiledReducers> Instance = new(CompileLiveReducers, LazyThreadSafetyMode.ExecutionAndPublication);

    /// <summary>
    /// Gets the compiled <c>Reduce</c> delegate for <see cref="StateReductionAppendState"/>.
    /// </summary>
    public static Func<StateReductionAppendState, StateReductionAppendState, StateReductionAppendState> ReduceAppend =>
        Instance.Value.ReduceAppend;

    /// <summary>
    /// Gets the compiled <c>Reduce</c> delegate for <see cref="StateReductionMergeState"/>.
    /// </summary>
    public static Func<StateReductionMergeState, StateReductionMergeState, StateReductionMergeState> ReduceMerge =>
        Instance.Value.ReduceMerge;

    /// <summary>
    /// Gets the compiled <c>Reduce</c> delegate for <see cref="StateReductionMixedState"/>.
    /// </summary>
    public static Func<StateReductionMixedState, StateReductionMixedState, StateReductionMixedState> ReduceMixed =>
        Instance.Value.ReduceMixed;

    private static CompiledReducers CompileLiveReducers()
    {
        var generatorPath = ResolveGeneratorAssemblyPath();
        var generatorDir = Path.GetDirectoryName(generatorPath)!;
        var generatorLoadContext = new GeneratorLoadContext(generatorDir);
        var generatorAssembly = generatorLoadContext.LoadFromAssemblyPath(generatorPath);
        var generatorType = generatorAssembly.GetType(GeneratorTypeName, throwOnError: true)!;
        var incrementalGenerator = (IIncrementalGenerator)Activator.CreateInstance(generatorType)!;

        var benchmarksAssemblyLocation = typeof(StateReductionAppendState).Assembly.Location;
        var tpa = ((string?)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? string.Empty)
            .Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries);

        var generatorInputReferences = new List<MetadataReference>(tpa.Length);
        var reducerCompileReferences = new List<MetadataReference>(tpa.Length + 1);
        var sawBenchmarksAssembly = false;

        foreach (var path in tpa)
        {
            var reference = MetadataReference.CreateFromFile(path);
            reducerCompileReferences.Add(reference);
            if (string.Equals(path, benchmarksAssemblyLocation, StringComparison.OrdinalIgnoreCase))
            {
                sawBenchmarksAssembly = true;
                continue;
            }

            generatorInputReferences.Add(reference);
        }

        if (!sawBenchmarksAssembly && !string.IsNullOrEmpty(benchmarksAssemblyLocation))
        {
            reducerCompileReferences.Add(MetadataReference.CreateFromFile(benchmarksAssemblyLocation));
        }

        var strategosReference = MetadataReference.CreateFromFile(typeof(IWorkflowState).Assembly.Location);
        if (!generatorInputReferences.Any(r => string.Equals(r.Display, strategosReference.Display, StringComparison.OrdinalIgnoreCase)))
        {
            generatorInputReferences.Add(strategosReference);
            reducerCompileReferences.Add(strategosReference);
        }

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var inputSyntaxTree = CSharpSyntaxTree.ParseText(StateModelsSource, parseOptions);
        var inputCompilation = CSharpCompilation.Create(
            assemblyName: "StateReductionGeneratorInput",
            syntaxTrees: [inputSyntaxTree],
            references: generatorInputReferences,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [incrementalGenerator.AsSourceGenerator()],
            parseOptions: parseOptions);
        driver = driver.RunGenerators(inputCompilation);
        var runResult = driver.GetRunResult();

        var generatorErrors = runResult.Diagnostics
            .Where(static d => d.Severity == DiagnosticSeverity.Error)
            .ToArray();
        if (generatorErrors.Length > 0)
        {
            throw new InvalidOperationException(
                "StateReducerIncrementalGenerator failed: " + string.Join("; ", generatorErrors.Select(static d => d.ToString())));
        }

        var reducerTrees = runResult.GeneratedTrees
            .Select(tree => CSharpSyntaxTree.ParseText(tree.GetText(), parseOptions, tree.FilePath))
            .ToArray();
        var reducerCompilation = CSharpCompilation.Create(
            assemblyName: "StateReductionLiveReducers",
            syntaxTrees: reducerTrees,
            references: reducerCompileReferences,
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                optimizationLevel: OptimizationLevel.Release,
                nullableContextOptions: NullableContextOptions.Enable));

        using var peStream = new MemoryStream();
        var emitResult = reducerCompilation.Emit(peStream);
        if (!emitResult.Success)
        {
            var errors = emitResult.Diagnostics
                .Where(static d => d.Severity == DiagnosticSeverity.Error)
                .Select(static d => d.ToString());
            throw new InvalidOperationException(
                "Compiling generated state reducers failed: " + string.Join(Environment.NewLine, errors));
        }

        peStream.Position = 0;
        var compiledAssembly = new AssemblyLoadContext("StateReductionLiveReducersContext", isCollectible: false)
            .LoadFromStream(peStream);

        return new CompiledReducers(
            BindReduceDelegate<StateReductionAppendState>(compiledAssembly, "Strategos.Benchmarks.Subsystems.StateReduction.StateReductionAppendStateReducer"),
            BindReduceDelegate<StateReductionMergeState>(compiledAssembly, "Strategos.Benchmarks.Subsystems.StateReduction.StateReductionMergeStateReducer"),
            BindReduceDelegate<StateReductionMixedState>(compiledAssembly, "Strategos.Benchmarks.Subsystems.StateReduction.StateReductionMixedStateReducer"));
    }

    private static Func<TState, TState, TState> BindReduceDelegate<TState>(Assembly assembly, string reducerTypeName)
    {
        var reducerType = assembly.GetType(reducerTypeName, throwOnError: true)!;
        var method = reducerType.GetMethod("Reduce", BindingFlags.Public | BindingFlags.Static)
            ?? throw new InvalidOperationException($"Reduce method not found on '{reducerTypeName}'.");
        return method.CreateDelegate<Func<TState, TState, TState>>();
    }

    private static string ResolveGeneratorAssemblyPath()
    {
        foreach (var root in new[] { AppContext.BaseDirectory, Environment.CurrentDirectory })
        {
            var directory = new DirectoryInfo(root);
            while (directory is not null)
            {
                var releaseCandidate = Path.Combine(
                    directory.FullName,
                    "src",
                    "Bifrost.Generators",
                    "bin",
                    "Release",
                    "netstandard2.0",
                    "Strategos.Generators.dll");
                if (File.Exists(releaseCandidate))
                {
                    return releaseCandidate;
                }

                var debugCandidate = Path.Combine(
                    directory.FullName,
                    "src",
                    "Bifrost.Generators",
                    "bin",
                    "Debug",
                    "netstandard2.0",
                    "Strategos.Generators.dll");
                if (File.Exists(debugCandidate))
                {
                    return debugCandidate;
                }

                directory = directory.Parent;
            }
        }

        var adjacentCandidate = Path.Combine(AppContext.BaseDirectory, "Strategos.Generators.dll");
        if (File.Exists(adjacentCandidate))
        {
            return adjacentCandidate;
        }

        throw new FileNotFoundException(
            "Could not locate Strategos.Generators.dll under src/Bifrost.Generators/bin/{Release,Debug}/netstandard2.0.");
    }

    private sealed record CompiledReducers(
        Func<StateReductionAppendState, StateReductionAppendState, StateReductionAppendState> ReduceAppend,
        Func<StateReductionMergeState, StateReductionMergeState, StateReductionMergeState> ReduceMerge,
        Func<StateReductionMixedState, StateReductionMixedState, StateReductionMixedState> ReduceMixed);

    private sealed class GeneratorLoadContext(string baseDirectory) : AssemblyLoadContext(nameof(GeneratorLoadContext), isCollectible: false)
    {
        protected override Assembly? Load(AssemblyName assemblyName)
        {
            if (assemblyName.Name is null)
            {
                return null;
            }

            var candidatePath = Path.Combine(baseDirectory, assemblyName.Name + ".dll");
            return File.Exists(candidatePath) ? LoadFromAssemblyPath(candidatePath) : null;
        }
    }
}
