// =============================================================================
// <copyright file="DurableRecoveryAndEffectsBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using System.Reflection.Emit;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using BenchmarkDotNet.Attributes;

using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Benchmarks.Subsystems.Durable;

/// <summary>
/// Benchmarks crash recovery snapshot component extraction, visit/result JSON scanning,
/// retained artifact SHA-256 stream verification, runtime rewind reconciliation,
/// and deterministic effect/compensation identity hashing.
/// </summary>
[MemoryDiagnoser]
public class DurableRecoveryAndEffectsBenchmarks
{
    private static readonly DateTimeOffset BaseUtc = new(2030, 3, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly Guid SampleIdentity = Guid.Parse("70000000-0000-0000-0000-000000000007");

    private DispatchAddress sampleAddress = null!;
    private string[] runDocumentRows = null!;
    private string[] visitDocumentRows = null!;
    private string[] resultDocumentRows = null!;

    private Func<DispatchAddress, Guid> effectIdentity = null!;
    private Func<string, string, Guid, Guid> compensationIdentity = null!;
    private Func<string, string, string, string> destinationKey = null!;
    private Func<IReadOnlyList<string>> assessRewind = null!;
    private Func<Task> verifyArtifacts50x4KB = null!;
    private Func<string[], int> readComponentsShared100 = null!;

    private Func<string, string, JsonDocument> snapshotParse = null!;
    private Func<JsonElement, string, string, bool, JsonElement> snapshotReadMember = null!;
    private Func<JsonElement, string, string, bool, string> snapshotReadText = null!;
    private Func<JsonElement, JsonElement, string, DispatchAddress> snapshotReadAddress = null!;
    private Func<string, string> snapshotDigest = null!;

    /// <summary>
    /// Creates deterministic recovery fixtures and binds compiled delegates against <c>Strategos.Durable</c>.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        var durableAssembly = ForkJoinPlanningBenchmarks.LoadDurableAssembly();
        this.sampleAddress = new DispatchAddress("tenant-alpha", "orders-scope-42", 3, SampleIdentity);

        this.BindIdentityAndDestinationDelegates(durableAssembly);
        this.BindRewindAssessmentDelegate(durableAssembly);
        this.BindInventoryVerifierDelegate(durableAssembly);
        this.BindSnapshotDelegates(durableAssembly);
        this.BuildSnapshotFixtures();
    }

    /// <summary>
    /// Measures <c>RecoveryPostgresSnapshot</c> activation component extraction across 100 runs sharing one activation.
    /// </summary>
    /// <returns>The deduplicated component count.</returns>
    [Benchmark]
    public int ReadComponents_100SharedActivationRuns() =>
        this.readComponentsShared100(this.runDocumentRows);

    /// <summary>
    /// Measures <c>RecoveryPostgresSnapshot</c> JSON property scanning and SHA-256 verification across 500 visits and 500 results.
    /// </summary>
    /// <returns>The number of verified result receipts.</returns>
    [Benchmark]
    public int SnapshotScan_500VisitsAnd500Results()
    {
        const string visitDiagnostic = "visit-activation-uncovered";
        const string resultDiagnostic = "result-activation-uncovered";
        const string digestDiagnostic = "result-digest-mismatch";

        int verified = 0;
        for (int i = 0; i < this.visitDocumentRows.Length; i++)
        {
            using var doc = this.snapshotParse(this.visitDocumentRows[i], visitDiagnostic);
            var visit = this.snapshotReadMember(doc.RootElement, "Visit", visitDiagnostic, true);
            var intent = this.snapshotReadMember(visit, "Intent", visitDiagnostic, true);
            var run = this.snapshotReadMember(intent, "Run", visitDiagnostic, true);
            _ = this.snapshotReadText(run, "Tenant", visitDiagnostic, true);
            _ = this.snapshotReadText(run, "ActivationId", visitDiagnostic, true);
            var job = this.snapshotReadMember(intent, "Job", visitDiagnostic, true);
            _ = this.snapshotReadMember(job, "Version", visitDiagnostic, true);
            var executable = this.snapshotReadMember(intent, "Executable", visitDiagnostic, true);
            _ = this.snapshotReadText(job, "Name", visitDiagnostic, true);
            _ = this.snapshotReadText(executable, "Handler", visitDiagnostic, true);
            _ = this.snapshotReadText(executable, "ArtifactDigest", visitDiagnostic, true);
            _ = this.snapshotReadText(executable, "HandlerDigest", visitDiagnostic, true);
            _ = this.snapshotReadText(executable, "InputReaderDigest", visitDiagnostic, true);
            _ = this.snapshotReadText(executable, "ResultReaderDigest", visitDiagnostic, true);
            _ = this.snapshotReadMember(visit, "WorkId", visitDiagnostic, true);
            _ = this.snapshotReadAddress(run, intent, visitDiagnostic);
            _ = this.snapshotReadText(intent, "ResultSchema", visitDiagnostic, true);
        }

        for (int i = 0; i < this.resultDocumentRows.Length; i++)
        {
            using var payload = this.snapshotParse(this.resultDocumentRows[i], "result-document-invalid");
            _ = this.snapshotReadText(payload.RootElement, "Id", resultDiagnostic, true);
            _ = this.snapshotReadText(payload.RootElement, "ActivationId", resultDiagnostic, true);
            _ = this.snapshotReadText(payload.RootElement, "Schema", resultDiagnostic, true);
            var location = this.snapshotReadMember(payload.RootElement, "Address", resultDiagnostic, true);
            _ = this.snapshotReadAddress(location, location, resultDiagnostic);
            string json = this.snapshotReadText(payload.RootElement, "Json", digestDiagnostic, true);
            string expected = this.snapshotReadText(payload.RootElement, "Digest", digestDiagnostic, true);
            if (this.snapshotDigest(json) == expected)
            {
                verified++;
            }
        }

        return verified;
    }

    /// <summary>
    /// Measures <c>RecoveryInventoryVerifier.VerifyAsync</c> across 50 retained 4 KB artifacts.
    /// </summary>
    /// <returns>A task representing the inventory verification.</returns>
    [Benchmark]
    public Task VerifyInventory_50x4KB() =>
        this.verifyArtifacts50x4KB();

    /// <summary>
    /// Measures <c>RuntimeRewindReconciliation.Assess</c> across 8 destinations, 100 mutations, and 100 effects.
    /// </summary>
    /// <returns>The reconciliation failure reasons.</returns>
    [Benchmark]
    public IReadOnlyList<string> ReconcileRewind_100Mutations100Effects() =>
        this.assessRewind();

    /// <summary>
    /// Measures <c>RecoveryEffectDestination.Key</c> deterministic JSON + SHA-256 computation.
    /// </summary>
    /// <returns>The lowercase SHA-256 destination key.</returns>
    [Benchmark]
    public string DestinationKey_Compute() =>
        this.destinationKey("stripe-payments", "acct_1N9k2L8x9Qp3", "adapter-v2.4.1");

    /// <summary>
    /// Measures <c>WorkflowEffectJournal.Identity</c> deterministic case GUID computation.
    /// </summary>
    /// <returns>The computed effect case GUID.</returns>
    [Benchmark]
    public Guid EffectJournal_Identity() =>
        this.effectIdentity(this.sampleAddress);

    /// <summary>
    /// Measures <c>DurableCoordinator.CompensationIdentity</c> deterministic document GUID computation.
    /// </summary>
    /// <returns>The computed compensation document GUID.</returns>
    [Benchmark]
    public Guid Coordinator_CompensationIdentity() =>
        this.compensationIdentity("visit", "tenant-alpha", SampleIdentity);

    /// <summary>
    /// Wraps the fixed 4 KB payload in a non-writable <see cref="MemoryStream"/> for the dynamic artifact reader.
    /// </summary>
    /// <param name="payload">The retained artifact bytes.</param>
    /// <returns>A readable stream over the retained bytes.</returns>
    public static Stream CreateArtifactStream(byte[] payload) =>
        new MemoryStream(payload, writable: false);

    private static string Digest(string value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private void BindIdentityAndDestinationDelegates(Assembly durableAssembly)
    {
        var journalType = durableAssembly.GetType("Strategos.Durable.Workflow.Effects.WorkflowEffectJournal", throwOnError: true)!;
        var keyType = durableAssembly.GetType("Strategos.Durable.Workflow.Effects.WorkflowEffectKey", throwOnError: true)!;
        object effectKey = Activator.CreateInstance(
            keyType,
            Guid.Parse("80000000-0000-0000-0000-000000000008"),
            "charge:invoice-2030-0042")!;
        var identityMethod = journalType.GetMethod("Identity", BindingFlags.NonPublic | BindingFlags.Static)!;
        var addrParam = Expression.Parameter(typeof(DispatchAddress), "address");
        this.effectIdentity = Expression.Lambda<Func<DispatchAddress, Guid>>(
            Expression.Call(identityMethod, addrParam, Expression.Constant(effectKey, keyType)),
            addrParam).Compile();

        var coordinatorType = durableAssembly.GetType("Strategos.Durable.Workflow.DurableCoordinator", throwOnError: true)!;
        var compMethod = coordinatorType.GetMethod("CompensationIdentity", BindingFlags.NonPublic | BindingFlags.Static)!;
        this.compensationIdentity = (Func<string, string, Guid, Guid>)Delegate.CreateDelegate(
            typeof(Func<string, string, Guid, Guid>),
            compMethod);

        var destType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryEffectDestination", throwOnError: true)!;
        var keyMethod = destType.GetMethod("Key", BindingFlags.Public | BindingFlags.Static)!;
        this.destinationKey = (Func<string, string, string, string>)Delegate.CreateDelegate(
            typeof(Func<string, string, string, string>),
            keyMethod);
    }

    private void BindRewindAssessmentDelegate(Assembly durableAssembly)
    {
        var epochType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryEpoch", throwOnError: true)!;
        var scopeType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryScope", throwOnError: true)!;
        var dispType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryEvidenceDisposition", throwOnError: true)!;
        var enumType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryEnumeration", throwOnError: true)!;
        var mutEvType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryMutationEvidence", throwOnError: true)!;
        var effEvType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryEffectEvidence", throwOnError: true)!;
        var scopeEvType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryScopeEvidence", throwOnError: true)!;
        var reconcileType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RuntimeRewindReconciliation", throwOnError: true)!;

        object applied = Enum.Parse(dispType, "Applied");
        object epoch = Activator.CreateInstance(epochType, "prod-cluster-1", 4L)!;
        object scope = Activator.CreateInstance(scopeType, "tenant-alpha", "orders-scope")!;
        var restorePoint = BaseUtc;
        var observedThrough = BaseUtc.AddMinutes(10);

        string[] destinations = Enumerable.Range(0, 8).Select(i => $"dest-{i:D2}").ToArray();
        string[] authorities = ["ingress", "workload", .. destinations];
        var enumerations = Array.CreateInstance(enumType, authorities.Length);
        for (int i = 0; i < authorities.Length; i++)
        {
            enumerations.SetValue(
                Activator.CreateInstance(enumType, authorities[i], restorePoint.AddMinutes(-5), observedThrough.AddMinutes(1), true),
                i);
        }

        var mutations = Array.CreateInstance(mutEvType, 100);
        var opIds = new Guid[100];
        for (int i = 0; i < 100; i++)
        {
            opIds[i] = new Guid(i + 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1);
            mutations.SetValue(
                Activator.CreateInstance(mutEvType, opIds[i], $"rcpt-{i:D4}", applied, true, null, null),
                i);
        }

        string validDigest = new('a', 64);
        var effects = Array.CreateInstance(effEvType, 100);
        for (int i = 0; i < 100; i++)
        {
            var effId = new Guid(i + 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 2);
            effects.SetValue(
                Activator.CreateInstance(
                    effEvType,
                    effId,
                    opIds[i],
                    destinations[i % destinations.Length],
                    validDigest,
                    restorePoint.AddSeconds(i),
                    restorePoint.AddHours(1),
                    $"proof-{i:D4}",
                    applied,
                    null,
                    true),
                i);
        }

        object evidence = Activator.CreateInstance(
            scopeEvType,
            epoch,
            scope,
            "evidence-001",
            "rp-001",
            restorePoint,
            observedThrough,
            destinations,
            enumerations,
            mutations,
            effects)!;

        var assessMethod = reconcileType.GetMethod("Assess", BindingFlags.NonPublic | BindingFlags.Static)!;
        this.assessRewind = Expression.Lambda<Func<IReadOnlyList<string>>>(
            Expression.Call(assessMethod, Expression.Constant(evidence, scopeEvType))).Compile();
    }

    private void BindInventoryVerifierDelegate(Assembly durableAssembly)
    {
        var posType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryPosition", throwOnError: true)!;
        var kindType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryReferenceKind", throwOnError: true)!;
        var refType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryReference", throwOnError: true)!;
        var invType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryInventory", throwOnError: true)!;
        var isoType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.IsolatedRecoveryInventory", throwOnError: true)!;
        var readerInterface = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.IRecoveryArtifactReader", throwOnError: true)!;
        var readType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryArtifactRead", throwOnError: true)!;
        var availableType = readType.GetNestedType("Available", BindingFlags.Public)!;
        var verifierType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryInventoryVerifier", throwOnError: true)!;

        byte[] payload = new byte[4096];
        for (int i = 0; i < payload.Length; i++)
        {
            payload[i] = (byte)(i * 31 + 7);
        }

        string sha = Convert.ToHexStringLower(SHA256.HashData(payload));
        object objectKind = Enum.Parse(kindType, "Object");

        var createBuilder = typeof(System.Collections.Immutable.ImmutableArray)
            .GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Single(m => m.Name == "CreateBuilder" && m.GetParameters().Length == 1)
            .MakeGenericMethod(refType);
        object refBuilder = createBuilder.Invoke(null, [50])!;
        var addRef = refBuilder.GetType().GetMethod("Add")!;
        for (int i = 0; i < 50; i++)
        {
            object item = Activator.CreateInstance(
                refType,
                $"tenant-{i % 5:D2}",
                objectKind,
                $"s3://recovery-bucket/artifact-{i:D3}.bin",
                $"ver-{i:D3}",
                (long)payload.Length,
                sha,
                "kms-key-v1")!;
            addRef.Invoke(refBuilder, [item]);
        }

        object immutableRefs = refBuilder.GetType().GetMethod("ToImmutable")!.Invoke(refBuilder, null)!;
        object targetPos = Activator.CreateInstance(posType, "7398472037850231724", 2u, "1/0000001a")!;
        object archivedPos = Activator.CreateInstance(posType, "7398472037850231724", 2u, "1/0000001f")!;
        string manifestDigest = new('b', 64);
        object proposed = Activator.CreateInstance(invType, "backup-001", manifestDigest, targetPos, "rp-1", BaseUtc, immutableRefs)!;
        object isolated = Activator.CreateInstance(isoType, "backup-001", manifestDigest, archivedPos, targetPos, "rp-1", immutableRefs)!;

        object reader = EmitArtifactReader(readerInterface, readType, availableType, refType, payload);
        object verifier = Activator.CreateInstance(verifierType, reader)!;

        var verifyMethod = verifierType.GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m => m.Name == "VerifyAsync" && m.GetParameters().Length == 3);
        var callVerify = Expression.Call(
            Expression.Constant(verifier, verifierType),
            verifyMethod,
            Expression.Constant(proposed, invType),
            Expression.Constant(isolated, isoType),
            Expression.Constant(CancellationToken.None));
        this.verifyArtifacts50x4KB = Expression.Lambda<Func<Task>>(
            Expression.Convert(callVerify, typeof(Task))).Compile();
    }

    private static object EmitArtifactReader(
        Type readerInterface,
        Type readType,
        Type availableType,
        Type referenceType,
        byte[] payload)
    {
        var asmName = new AssemblyName("DurableBenchmarkArtifactReaderDynamic");
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(asmName, AssemblyBuilderAccess.Run);
        var modBuilder = asmBuilder.DefineDynamicModule("Main");
        var typeBuilder = modBuilder.DefineType(
            "InMemoryBenchmarkArtifactReader",
            TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [readerInterface]);

        var payloadField = typeBuilder.DefineField("payload", typeof(byte[]), FieldAttributes.Private | FieldAttributes.InitOnly);
        var ctorBuilder = typeBuilder.DefineConstructor(
            MethodAttributes.Public,
            CallingConventions.Standard,
            [typeof(byte[])]);
        var ctorIl = ctorBuilder.GetILGenerator();
        ctorIl.Emit(OpCodes.Ldarg_0);
        ctorIl.Emit(OpCodes.Call, typeof(object).GetConstructor(Type.EmptyTypes)!);
        ctorIl.Emit(OpCodes.Ldarg_0);
        ctorIl.Emit(OpCodes.Ldarg_1);
        ctorIl.Emit(OpCodes.Stfld, payloadField);
        ctorIl.Emit(OpCodes.Ret);

        var valueTaskType = typeof(ValueTask<>).MakeGenericType(readType);
        var methodBuilder = typeBuilder.DefineMethod(
            "OpenVerifiedVersionAsync",
            MethodAttributes.Public | MethodAttributes.Final | MethodAttributes.Virtual | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
            valueTaskType,
            [referenceType, typeof(CancellationToken)]);
        var createStream = typeof(DurableRecoveryAndEffectsBenchmarks).GetMethod(
            nameof(CreateArtifactStream),
            BindingFlags.Public | BindingFlags.Static)!;
        var availableCtor = availableType.GetConstructor([typeof(Stream)])!;
        var valueTaskCtor = valueTaskType.GetConstructor([readType])!;

        var il = methodBuilder.GetILGenerator();
        il.Emit(OpCodes.Ldarg_0);
        il.Emit(OpCodes.Ldfld, payloadField);
        il.Emit(OpCodes.Call, createStream);
        il.Emit(OpCodes.Newobj, availableCtor);
        il.Emit(OpCodes.Newobj, valueTaskCtor);
        il.Emit(OpCodes.Ret);

        typeBuilder.DefineMethodOverride(
            methodBuilder,
            readerInterface.GetMethod("OpenVerifiedVersionAsync")!);

        var builtType = typeBuilder.CreateType()!;
        return Activator.CreateInstance(builtType, payload)!;
    }

    private void BindSnapshotDelegates(Assembly durableAssembly)
    {
        var snapshotType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryPostgresSnapshot", throwOnError: true)!;
        var reqType = durableAssembly.GetType("Strategos.Durable.Workflow.Recovery.RecoveryComponentRequirement", throwOnError: true)!;

        this.snapshotParse = (Func<string, string, JsonDocument>)Delegate.CreateDelegate(
            typeof(Func<string, string, JsonDocument>),
            snapshotType.GetMethod("Parse", BindingFlags.NonPublic | BindingFlags.Static)!);
        this.snapshotReadMember = (Func<JsonElement, string, string, bool, JsonElement>)Delegate.CreateDelegate(
            typeof(Func<JsonElement, string, string, bool, JsonElement>),
            snapshotType.GetMethod("ReadMember", BindingFlags.NonPublic | BindingFlags.Static)!);
        this.snapshotReadText = (Func<JsonElement, string, string, bool, string>)Delegate.CreateDelegate(
            typeof(Func<JsonElement, string, string, bool, string>),
            snapshotType.GetMethod("ReadText", BindingFlags.NonPublic | BindingFlags.Static)!);
        this.snapshotReadAddress = (Func<JsonElement, JsonElement, string, DispatchAddress>)Delegate.CreateDelegate(
            typeof(Func<JsonElement, JsonElement, string, DispatchAddress>),
            snapshotType.GetMethod("ReadDispatchAddress", BindingFlags.NonPublic | BindingFlags.Static)!);
        this.snapshotDigest = (Func<string, string>)Delegate.CreateDelegate(
            typeof(Func<string, string>),
            snapshotType.GetMethod("Digest", BindingFlags.NonPublic | BindingFlags.Static)!);

        var readActivation = snapshotType.GetMethod("ReadActivation", BindingFlags.NonPublic | BindingFlags.Static)!;
        var helper = typeof(DurableRecoveryAndEffectsBenchmarks)
            .GetMethod(nameof(RunSharedActivationScan), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(reqType);
        var elemParam = Expression.Parameter(typeof(JsonElement), "element");
        var typedEnumerable = typeof(IEnumerable<>).MakeGenericType(reqType);
        var readActivationDel = Expression.Lambda(
            typeof(Func<,>).MakeGenericType(typeof(JsonElement), typedEnumerable),
            Expression.Call(readActivation, elemParam),
            elemParam).Compile();

        var rowsParam = Expression.Parameter(typeof(string[]), "rows");
        this.readComponentsShared100 = Expression.Lambda<Func<string[], int>>(
            Expression.Call(
                helper,
                rowsParam,
                Expression.Constant(this.snapshotParse),
                Expression.Constant(readActivationDel)),
            rowsParam).Compile();
    }

    private static int RunSharedActivationScan<TRequirement>(
        string[] rows,
        Func<string, string, JsonDocument> parse,
        Func<JsonElement, IEnumerable<TRequirement>> readActivation)
    {
        var output = new HashSet<TRequirement>();
        for (int i = 0; i < rows.Length; i++)
        {
            using var doc = parse(rows[i], "snapshot-activation-invalid");
            foreach (var component in readActivation(doc.RootElement))
            {
                output.Add(component);
            }
        }

        return output.Count;
    }

    private void BuildSnapshotFixtures()
    {
        const string stateSchema = "recovery.state.v1";
        var pool = new PoolDefinition("workers", PoolOrdering.TenantRotation, 64, 4, 1, 64);
        var jobs = Enumerable.Range(0, 6)
            .Select(i => new JobDefinition(
                new VersionedKey($"worker-job-{i}", 1),
                pool.Key,
                stateSchema,
                stateSchema,
                JobRecovery.Reconcile,
                null,
                null,
                new BindingReference($"recovery.handler.{i}", [stateSchema], stateSchema)))
            .ToImmutableArray();

        var nodes = System.Collections.Immutable.ImmutableArray.CreateBuilder<NodeDefinition>(jobs.Length);
        for (int i = 0; i < jobs.Length; i++)
        {
            string current = $"step-{i}";
            string? next = i + 1 < jobs.Length ? $"step-{i + 1}" : null;
            nodes.Add(new NodeDefinition(
                current,
                NodeKind.Dispatch,
                [
                    new EdgeDefinition(EdgeKind.Success, "success", next, new BindingReference($"recovery.red.{i}", [stateSchema, stateSchema], stateSchema)),
                    new EdgeDefinition(EdgeKind.Failure, "failure"),
                    new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                    new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                    new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
                ],
                Dispatch: new DispatchDefinition(
                    jobs[i].Key,
                    new BindingReference($"recovery.req.{i}", [stateSchema], stateSchema),
                    null,
                    new BindingReference($"recovery.dl.{i}", [stateSchema], PlatformSchemas.Instant))));
        }

        var workflow = new WorkflowDefinition(new VersionedKey("recover-flow", 1), stateSchema, "step-0", nodes.ToImmutable());
        var service = new ServiceDefinition("recovery-snapshot-bench", 1, [pool], jobs, [workflow], [], [], [], []);
        var compilation = ServiceCompiler.Compile(service);
        var compiled = compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
        var requirements = RoleArtifacts.Requirements(compiled.Coordinator);
        using var settingsDoc = JsonDocument.Parse("""{"maxRetries":3,"region":"us-east-1","timeoutSeconds":120}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            Digest("coordinator-img"),
            requirements.Bindings.Select(b => new ActivationComponent(b.Id, Digest(b.Id))),
            requirements.SchemaIds.Select(s => new ActivationComponent(s, Digest(s))),
            compiled.Worker.Jobs.Select(j => new ActivatedJobExecutable(
                j.Key,
                j.Handler.Id,
                Digest($"worker:{j.Key.Name}"),
                Digest($"handler:{j.Key.Name}"),
                Digest($"in:{j.Key.Name}"),
                Digest($"out:{j.Key.Name}"))),
            settingsDoc.RootElement);

        this.runDocumentRows = new string[100];
        for (int i = 0; i < this.runDocumentRows.Length; i++)
        {
            var runId = new Guid(i + 1, 10, 0, 0, 0, 0, 0, 0, 0, 0, 1);
            this.runDocumentRows[i] = JsonSerializer.Serialize(new
            {
                id = runId,
                run = new
                {
                    tenant = "tenant-alpha",
                    scope = $"order-run-{i:D4}",
                    generation = 1L,
                    workflow = new { name = "recover-flow", version = 1 },
                    graphDigest = manifest.GraphDigest,
                    activationId = manifest.Identity,
                },
                inputs = new { capturedAt = BaseUtc, factsJson = "{}" },
                activationManifest = manifest.CanonicalJson,
                initialState = """{"orderId":1000}""",
                state = new { orderId = 1000 + i, status = "in-flight" },
                revision = 2L,
            });
        }

        var firstExec = manifest.Workers[0];
        this.visitDocumentRows = new string[500];
        this.resultDocumentRows = new string[500];
        string resultBody = JsonSerializer.Serialize(new
        {
            status = "completed",
            processedCount = 128,
            summary = new string('r', 1200),
        });
        string resultDigest = Digest(resultBody);

        for (int i = 0; i < 500; i++)
        {
            var invocationId = new Guid(i + 1, 20, 0, 0, 0, 0, 0, 0, 0, 0, 2);
            var cursorId = new Guid(i + 1, 21, 0, 0, 0, 0, 0, 0, 0, 0, 3);
            var workId = new Guid(i + 1, 22, 0, 0, 0, 0, 0, 0, 0, 0, 4);
            string scope = $"order-run-{i % 100:D4}";

            this.visitDocumentRows[i] = JsonSerializer.Serialize(new
            {
                id = invocationId,
                route = new { pool = "workers", pending = 64, priority = 0 },
                pendingReserved = true,
                visit = new
                {
                    phase = "Completed",
                    workId,
                    lastOutcomeRevision = 1L,
                    cancellationRequested = false,
                    intent = new
                    {
                        run = new
                        {
                            tenant = "tenant-alpha",
                            scope,
                            generation = 1L,
                            workflow = new { name = "recover-flow", version = 1 },
                            graphDigest = manifest.GraphDigest,
                            activationId = manifest.Identity,
                        },
                        node = "step-0",
                        cursorId,
                        invocationId,
                        job = new { name = firstExec.Job.Name, version = firstExec.Job.Version },
                        inputSchema = "recovery.state.v1",
                        resultSchema = "recovery.state.v1",
                        operationKey = invocationId.ToString("N"),
                        admissionDeadline = BaseUtc.AddMinutes(5),
                        executable = new
                        {
                            job = new { name = firstExec.Job.Name, version = firstExec.Job.Version },
                            handler = firstExec.Handler,
                            artifactDigest = firstExec.ArtifactDigest,
                            handlerDigest = firstExec.HandlerDigest,
                            inputReaderDigest = firstExec.InputReaderDigest,
                            resultReaderDigest = firstExec.ResultReaderDigest,
                        },
                    },
                },
            });

            this.resultDocumentRows[i] = JsonSerializer.Serialize(new
            {
                id = string.Create(CultureInfo.InvariantCulture, $"{workId:N}:1"),
                address = new
                {
                    tenant = "tenant-alpha",
                    scope,
                    generation = 1L,
                    invocationId,
                },
                activationId = manifest.Identity,
                schema = "recovery.state.v1",
                digest = resultDigest,
                json = resultBody,
            });
        }
    }
}
