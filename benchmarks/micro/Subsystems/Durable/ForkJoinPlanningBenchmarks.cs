// =============================================================================
// <copyright file="ForkJoinPlanningBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.Loader;
using System.Text.Json;

using BenchmarkDotNet.Attributes;

using Bifrost.Buffers;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Benchmarks.Subsystems.Durable;

/// <summary>
/// Benchmarks structured fork plan resolution, multi-arm fan-out cursor and intent preparation,
/// and <c>ResolveAfterJoin</c> fan-in JSON merge serialization across 2, 8, and 16 arms.
/// </summary>
[MemoryDiagnoser]
public class ForkJoinPlanningBenchmarks
{
    private static readonly DateTimeOffset CapturedAt = new(2030, 1, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly Guid FixedForkId = Guid.Parse("40000000-0000-0000-0000-000000000004");

    private WorkflowTransitionTable forkTable8 = null!;
    private ContinuationPlanner dispatchForkPlanner8 = null!;
    private WorkflowRunIdentity dispatchForkRun8 = null!;
    private string[] dispatchArmNodes8 = null!;
    private Guid[] dispatchArmCursors8 = null!;
    private JsonElement seedState;

    private Func<Task> enterImmediateFork2 = null!;
    private Func<Task> enterImmediateFork8 = null!;
    private Func<Task> enterImmediateFork16 = null!;
    private Func<object> resolveAfterJoin8 = null!;
    private Func<object> resolveAfterJoin16 = null!;

    /// <summary>
    /// Compiles 2-arm, 8-arm, and 16-arm fork/join workflows and binds coordinator delegates.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        this.seedState = DetachedJson.ParseElement("""{"batchId":"batch-7721","items":16,"region":"us-east-1","total":1024}""");

        var durableAssembly = LoadDurableAssembly();
        this.enterImmediateFork2 = BuildImmediateForkInvoker(durableAssembly, armCount: 2, this.seedState, out _, out _);
        this.enterImmediateFork8 = BuildImmediateForkInvoker(durableAssembly, armCount: 8, this.seedState, out var table8, out var join8);
        this.enterImmediateFork16 = BuildImmediateForkInvoker(durableAssembly, armCount: 16, this.seedState, out _, out var join16);

        this.forkTable8 = table8;
        this.resolveAfterJoin8 = join8;
        this.resolveAfterJoin16 = join16;

        this.SetupSuspendedEightArmFork();
    }

    /// <summary>
    /// Measures raw <see cref="WorkflowTransitionTable.FindFork"/> traversal on an 8-arm graph.
    /// </summary>
    /// <returns>The resolved fork plan.</returns>
    [Benchmark]
    public WorkflowForkPlan? FindFork_Raw8Arms() =>
        this.forkTable8.FindFork("split");

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 2 arms.
    /// </summary>
    /// <returns>A task representing the immediate fork-and-join completion.</returns>
    [Benchmark]
    public Task CoordinatorForkAndJoin_2Arms() =>
        this.enterImmediateFork2();

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 8 arms.
    /// </summary>
    /// <returns>A task representing the immediate fork-and-join completion.</returns>
    [Benchmark]
    public Task CoordinatorForkAndJoin_8Arms() =>
        this.enterImmediateFork8();

    /// <summary>
    /// Measures coordinator fork plan lookup, arm cursor resolution, and join merge across 16 arms.
    /// </summary>
    /// <returns>A task representing the immediate fork-and-join completion.</returns>
    [Benchmark]
    public Task CoordinatorForkAndJoin_16Arms() =>
        this.enterImmediateFork16();

    /// <summary>
    /// Measures <c>DurableCoordinator.ResolveAfterJoin</c> fan-in JSON merge serialization across 8 arms.
    /// </summary>
    /// <returns>The post-join cursor.</returns>
    [Benchmark]
    public object ResolveAfterJoin_8Arms() =>
        this.resolveAfterJoin8();

    /// <summary>
    /// Measures <c>DurableCoordinator.ResolveAfterJoin</c> fan-in JSON merge serialization across 16 arms.
    /// </summary>
    /// <returns>The post-join cursor.</returns>
    [Benchmark]
    public object ResolveAfterJoin_16Arms() =>
        this.resolveAfterJoin16();

    /// <summary>
    /// Measures 8-arm dispatch intent preparation during fork fan-out.
    /// </summary>
    /// <returns>The last prepared dispatch intent.</returns>
    [Benchmark]
    public DispatchIntent FanOutPrepare_8DispatchArms()
    {
        DispatchIntent last = null!;
        for (int i = 0; i < this.dispatchArmNodes8.Length; i++)
        {
            last = this.dispatchForkPlanner8.Prepare(
                this.dispatchForkRun8,
                this.dispatchArmNodes8[i],
                this.dispatchArmCursors8[i],
                this.seedState);
        }

        return last;
    }

    internal static Assembly LoadDurableAssembly()
    {
        var loaded = AppDomain.CurrentDomain.GetAssemblies()
            .FirstOrDefault(a => string.Equals(a.GetName().Name, "Bifrost.Durable", StringComparison.Ordinal));
        if (loaded is not null)
        {
            return loaded;
        }

        string localCandidate = Path.Combine(AppContext.BaseDirectory, "Bifrost.Durable.dll");
        if (File.Exists(localCandidate))
        {
            return AssemblyLoadContext.Default.LoadFromAssemblyPath(localCandidate);
        }

        foreach (string startDir in new[] { AppContext.BaseDirectory, Environment.CurrentDirectory })
        {
            if (TryLoadDurableFromRepoRoot(startDir) is { } repoAssembly)
            {
                return repoAssembly;
            }
        }

        throw new FileNotFoundException("Could not locate compiled Bifrost.Durable.dll in Release output.");
    }

    private static Assembly? TryLoadDurableFromRepoRoot(string startDir)
    {
        var directory = FindSolutionDirectory(startDir);
        if (directory is null)
        {
            return null;
        }

        string releaseDll = Path.Combine(directory.FullName, "src", "Bifrost.Durable", "bin", "Release", "net10.0", "Bifrost.Durable.dll");
        if (!File.Exists(releaseDll))
        {
            return null;
        }

        string durableBinDir = Path.GetDirectoryName(releaseDll)
            ?? throw new InvalidOperationException("Release assembly path has no parent directory.");
        var resolver = new AssemblyDependencyResolver(releaseDll);
        string nugetRoot = Environment.GetEnvironmentVariable("NUGET_PACKAGES")
            ?? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".nuget", "packages");
        AssemblyLoadContext.Default.Resolving += (_, name) => ResolveDurableDependency(resolver, durableBinDir, nugetRoot, name);
        return AssemblyLoadContext.Default.LoadFromAssemblyPath(releaseDll);
    }

    private static DirectoryInfo? FindSolutionDirectory(string startDir)
    {
        var directory = new DirectoryInfo(startDir);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        return directory;
    }

    private static Assembly? ResolveDurableDependency(
        AssemblyDependencyResolver resolver,
        string durableBinDir,
        string nugetRoot,
        AssemblyName name)
    {
        string? depPath = resolver.ResolveAssemblyToPath(name);
        if (depPath is not null && File.Exists(depPath))
        {
            return AssemblyLoadContext.Default.LoadFromAssemblyPath(depPath);
        }

        string sibling = Path.Combine(durableBinDir, $"{name.Name}.dll");
        if (File.Exists(sibling))
        {
            return AssemblyLoadContext.Default.LoadFromAssemblyPath(sibling);
        }

        return ResolveNuGetPackageAssembly(nugetRoot, name.Name);
    }

    private static Assembly? ResolveNuGetPackageAssembly(string nugetRoot, string? simpleName)
    {
        if (simpleName is null)
        {
            return null;
        }

        string pkgDir = Path.Combine(nugetRoot, simpleName.ToLowerInvariant());
        if (!Directory.Exists(pkgDir))
        {
            return null;
        }

        string? found = Directory.EnumerateFiles(pkgDir, $"{simpleName}.dll", SearchOption.AllDirectories)
            .OrderByDescending(p => p, StringComparer.Ordinal)
            .FirstOrDefault();
        return found is not null ? AssemblyLoadContext.Default.LoadFromAssemblyPath(found) : null;
    }

    private static Func<Task> BuildImmediateForkInvoker(
        Assembly durableAssembly,
        int armCount,
        JsonElement seed,
        out WorkflowTransitionTable table,
        out Func<object> resolveJoinInvoker)
    {
        var compiled = CompileImmediateForkService(armCount);
        var bindings = new ForkBenchmarkBindings(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"mode":"fork-bench"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [],
            settingsDoc.RootElement);
        var activation = new WorkflowActivation(manifest, compiled.Coordinator, bindings);
        var catalog = new WorkflowActivationCatalog(activation);
        var wfKey = new VersionedKey("fork-flow", 1);
        table = activation.FindWorkflow(wfKey)!;
        var run = new WorkflowRunIdentity("tenant-bench", $"fork-scope-{armCount}", 1, wfKey, manifest.GraphDigest)
        {
            ActivationId = manifest.Identity,
        };
        var inputs = new WorkflowActivationInputs(CapturedAt, "{}");

        var coordinatorType = durableAssembly.GetType("Bifrost.Durable.Workflow.DurableCoordinator", throwOnError: true)!;
        var ctor = coordinatorType.GetConstructors(BindingFlags.Public | BindingFlags.Instance).Single();
        object coordinator = ctor.Invoke([null, null, catalog, null, null]);

        var getExecution = coordinatorType.GetMethod("GetExecution", BindingFlags.NonPublic | BindingFlags.Static)!;
        object execution = getExecution.Invoke(null, [activation, run, inputs, CapturedAt, null])!;

        var cursorType = coordinatorType.GetNestedType("Cursor", BindingFlags.NonPublic)!;
        var cursorCtor = cursorType.GetConstructors().Single();
        object splitCursor = cursorCtor.Invoke(["split", seed, ImmutableDictionary<string, int>.Empty, null]);

        var enterCursor = coordinatorType.GetMethod("EnterCursorAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var enterCall = Expression.Call(
            Expression.Constant(coordinator, coordinatorType),
            enterCursor,
            Expression.Constant(null, enterCursor.GetParameters()[0].ParameterType),
            Expression.Constant(execution, execution.GetType()),
            Expression.Constant(run),
            Expression.Constant(1L),
            Expression.Constant(splitCursor, cursorType),
            Expression.Constant((Guid?)FixedForkId, typeof(Guid?)),
            Expression.Constant(null, typeof(DispatchIntent)),
            Expression.Constant(CapturedAt),
            Expression.Constant(CancellationToken.None));
        var enterDelegate = Expression.Lambda<Func<Task>>(Expression.Convert(enterCall, typeof(Task))).Compile();

        var armStateType = durableAssembly.GetType("Bifrost.Durable.Workflow.WorkflowForkArmState", throwOnError: true)!;
        var armStateCtor = armStateType.GetConstructors().Single();
        var createImmutableBuilder = typeof(ImmutableArray)
            .GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Single(m => m.Name == nameof(ImmutableArray.CreateBuilder) && m.GetParameters().Length == 1)
            .MakeGenericMethod(armStateType);
        object builder = createImmutableBuilder.Invoke(null, [armCount])!;
        var addMethod = builder.GetType().GetMethod("Add")!;
        for (int i = 0; i < armCount; i++)
        {
            var armElement = DetachedJson.ParseElement($$"""{"armIndex":{{i}},"delta":{{(i + 1) * 10}},"status":"ready"}""");
            object armState = armStateCtor.Invoke([
                $"arm-{i:D2}",
                armElement,
                ImmutableDictionary<string, int>.Empty,
                "join",
                null,
                null,
                "succeeded",
            ]);
            addMethod.Invoke(builder, [armState]);
        }

        object immutableArms = builder.GetType().GetMethod("ToImmutable")!.Invoke(builder, null)!;
        var forkDocType = durableAssembly.GetType("Bifrost.Durable.Workflow.WorkflowForkDocument", throwOnError: true)!;
        var forkDocCtor = forkDocType.GetConstructors().Single();
        object forkDoc = forkDocCtor.Invoke([FixedForkId, run, "split", "join", seed, immutableArms, false]);

        var resolveAfterJoin = coordinatorType.GetMethod("ResolveAfterJoin", BindingFlags.NonPublic | BindingFlags.Static)!;
        var resolveCall = Expression.Call(
            resolveAfterJoin,
            Expression.Constant(execution, execution.GetType()),
            Expression.Constant(forkDoc, forkDocType),
            Expression.Constant(ImmutableDictionary<string, int>.Empty));
        resolveJoinInvoker = Expression.Lambda<Func<object>>(Expression.Convert(resolveCall, typeof(object))).Compile();

        return enterDelegate;
    }

    private static CompiledService CompileImmediateForkService(int armCount)
    {
        const string stateSchema = "fork.state.v1";
        string[] arms = Enumerable.Range(0, armCount).Select(i => $"arm-{i:D2}").ToArray();
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>(armCount + 3);
        nodes.Add(new NodeDefinition(
            "split",
            NodeKind.Fork,
            [.. arms.Select(arm => new EdgeDefinition(EdgeKind.Next, arm, arm))]));
        foreach (string arm in arms)
        {
            nodes.Add(new NodeDefinition(
                arm,
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", "join")],
                Function: new BindingReference($"fork.step.{arm}", [stateSchema], stateSchema)));
        }

        nodes.Add(new NodeDefinition(
            "join",
            NodeKind.Join,
            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
            Function: new BindingReference("fork.merge", [stateSchema, PlatformSchemas.JoinArms], stateSchema),
            JoinSources: [.. arms]));
        nodes.Add(new NodeDefinition("done", NodeKind.End, []));

        var workflow = new WorkflowDefinition(new VersionedKey("fork-flow", 1), stateSchema, "split", nodes.ToImmutable());
        var service = new ServiceDefinition($"fork-bench-{armCount}", 1, [], [], [workflow], [], [], [], []);
        var result = ServiceCompiler.Compile(service);
        return result.Service ?? throw new InvalidOperationException(string.Join("; ", result.Diagnostics));
    }

    private static string Digest(string value) =>
        Utf8Sha256.HexLower(value);

    private void SetupSuspendedEightArmFork()
    {
        const string stateSchema = "fork.state.v1";
        var pool = new PoolDefinition("workers", PoolOrdering.TenantRotation, 64, 8, 1, 64);
        var job = new JobDefinition(
            new VersionedKey("arm-job", 1),
            pool.Key,
            stateSchema,
            stateSchema,
            JobRecovery.Reconcile,
            null,
            null,
            new BindingReference("fork.handler", [stateSchema], stateSchema));
        this.dispatchArmNodes8 = Enumerable.Range(0, 8).Select(i => $"arm-dispatch-{i:D2}").ToArray();
        this.dispatchArmCursors8 = Enumerable.Range(1, 8)
            .Select(i => new Guid(i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1))
            .ToArray();

        var reqBinding = new BindingReference("fork.request", [stateSchema], stateSchema);
        var dlBinding = new BindingReference("fork.deadline", [stateSchema], PlatformSchemas.Instant);
        var redBinding = new BindingReference("fork.reduce", [stateSchema, stateSchema], stateSchema);
        var nodes = ImmutableArray.CreateBuilder<NodeDefinition>(10);
        nodes.Add(new NodeDefinition(
            "split",
            NodeKind.Fork,
            [.. this.dispatchArmNodes8.Select(arm => new EdgeDefinition(EdgeKind.Next, arm, arm))]));
        foreach (string node in this.dispatchArmNodes8)
        {
            nodes.Add(new NodeDefinition(
                node,
                NodeKind.Dispatch,
                [
                    new EdgeDefinition(EdgeKind.Success, "success", "join", redBinding),
                    new EdgeDefinition(EdgeKind.Failure, "failure"),
                    new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                    new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                    new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                ],
                Dispatch: new DispatchDefinition(job.Key, reqBinding, null, dlBinding)));
        }

        nodes.Add(new NodeDefinition(
            "join",
            NodeKind.Join,
            [new EdgeDefinition(EdgeKind.Next, "next", null)],
            Function: new BindingReference("fork.merge", [stateSchema, PlatformSchemas.JoinArms], stateSchema),
            JoinSources: [.. this.dispatchArmNodes8]));

        var workflow = new WorkflowDefinition(new VersionedKey("fork-dispatch", 1), stateSchema, "split", nodes.ToImmutable());
        var service = new ServiceDefinition("fork-dispatch-bench", 1, [pool], [job], [workflow], [], [], [], []);
        var compilation = ServiceCompiler.Compile(service);
        var compiled = compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
        var bindings = new ForkBenchmarkBindings(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"mode":"dispatch"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            compiled.Worker.Jobs.Select(j => new ActivatedJobExecutable(
                j.Key,
                j.Handler.Id,
                Digest("worker"),
                Digest("handler"),
                Digest("in"),
                Digest("out"))),
            settingsDoc.RootElement);
        var activation = new WorkflowActivation(manifest, compiled.Coordinator, bindings);
        var wfKey = new VersionedKey("fork-dispatch", 1);
        var table = activation.FindWorkflow(wfKey)!;
        this.dispatchForkRun8 = new WorkflowRunIdentity("tenant-bench", "fork-dispatch-scope", 1, wfKey, manifest.GraphDigest)
        {
            ActivationId = manifest.Identity,
        };
        this.dispatchForkPlanner8 = new ContinuationPlanner(
            table,
            activation.Coordinator,
            activation.Bind(new WorkflowActivationInputs(CapturedAt, "{}")),
            activation.Manifest,
            Guid.NewGuid);
    }

    private sealed class ForkBenchmarkBindings : IActivatedContinuationBindings
    {
        private static readonly JsonElement PreserializedDeadline = JsonSerializer.SerializeToElement(CapturedAt.AddMinutes(5));

        public ForkBenchmarkBindings(CoordinatorManifest coordinator)
        {
            var requirements = RoleArtifacts.Requirements(coordinator);
            this.ArtifactDigest = Digest("fork-coordinator");
            this.Bindings = requirements.Bindings.Select(b => new ActivationComponent(b.Id, Digest(b.Id))).ToImmutableArray();
            this.Readers = requirements.SchemaIds.Select(s => new ActivationComponent(s, Digest(s))).ToImmutableArray();
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "fork.deadline" => PreserializedDeadline,
                _ => arguments[0],
            };
    }
}
