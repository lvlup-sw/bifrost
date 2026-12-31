// =============================================================================
// <copyright file="RoleArtifacts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>Serializes individual role contracts without exposing the service graph to a host.</summary>
public static class RoleArtifacts
{
    private static readonly Comparison<BindingReference> CompareBindingsById =
        static (left, right) => StringComparer.Ordinal.Compare(left.Id, right.Id);

    private static readonly Comparison<LogicalResource> CompareLogicalResources = static (left, right) =>
    {
        var cmp = ((int)left.Kind).CompareTo((int)right.Kind);
        return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left.Name, right.Name);
    };

    /// <summary>Serializes the coordinator manifest.</summary>
    public static string Write(CoordinatorManifest manifest) =>
        JsonSerializer.Serialize(manifest, CompilerJsonContext.Default.CoordinatorManifest);

    /// <summary>Serializes the dispatcher manifest.</summary>
    public static string Write(DispatcherManifest manifest) =>
        JsonSerializer.Serialize(manifest, CompilerJsonContext.Default.DispatcherManifest);

    /// <summary>Serializes the worker manifest.</summary>
    public static string Write(WorkerManifest manifest) =>
        JsonSerializer.Serialize(manifest, CompilerJsonContext.Default.WorkerManifest);

    /// <summary>Serializes the generated job catalog for one role.</summary>
    public static string Write(CompiledJobCatalog catalog) =>
        JsonSerializer.Serialize(catalog, CompilerJsonContext.Default.CompiledJobCatalog);

    /// <summary>Reads the job catalog against the expected role, schema version and graph digest.</summary>
    public static CompiledJobCatalog ReadJobCatalog(string json, ServiceRole role, int schemaVersion, string graphDigest)
    {
        var catalog = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.CompiledJobCatalog);
        RequireRole(catalog?.Header, role, schemaVersion, graphDigest);
        if (catalog!.NormalizationVersion is < 1 or > ServiceCompiler.CurrentNormalizationVersion || catalog.Jobs.IsDefault)
        {
            throw new JsonException("The compiled job catalog is incomplete or uses an unsupported normalization.");
        }

        return catalog;
    }

    /// <summary>Serializes the deployment requirements for one role.</summary>
    public static string Write(RoleRequirements requirements) =>
        JsonSerializer.Serialize(requirements, CompilerJsonContext.Default.RoleRequirements);

    /// <summary>Reads deployment requirements against the expected role, version, and graph.</summary>
    public static RoleRequirements ReadRequirements(string json, ServiceRole role, int schemaVersion, string graphDigest)
    {
        var requirements = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.RoleRequirements);
        RequireRole(requirements?.Header, role, schemaVersion, graphDigest);
        if (requirements!.Bindings.IsDefault || requirements.SchemaIds.IsDefault || requirements.Resources.IsDefault ||
            requirements.Header.RequiredCapabilities.IsDefault)
        {
            throw new JsonException("The role requirements artifact is incomplete.");
        }

        return requirements;
    }

    /// <summary>Discovers coordinator requirements from its role artifact.</summary>
    public static RoleRequirements Requirements(CoordinatorManifest manifest)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        var namedBindings = EnsureSortedUniqueBindings(manifest.Bindings);
        var workflows = manifest.Workflows.IsDefault ? [] : manifest.Workflows;
        var jobs = manifest.Jobs.IsDefault ? [] : manifest.Jobs;
        var schemas = GraphValidator.CreateStringHashSet(workflows.Length + (jobs.Length * 2) + (namedBindings.Length * 2));
        foreach (var workflow in workflows)
        {
            schemas.Add(workflow.StateSchema);
        }

        foreach (var job in jobs)
        {
            schemas.Add(job.InputSchema);
            schemas.Add(job.ResultSchema);
        }

        AddBindingSchemas(schemas, namedBindings);
        return new RoleRequirements(manifest.Header, namedBindings, ToSortedImmutableStrings(schemas), []);
    }

    /// <summary>Discovers dispatcher requirements from its role artifact.</summary>
    public static RoleRequirements Requirements(DispatcherManifest manifest)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        var namedBindings = EnsureSortedUniqueBindings(manifest.Bindings);
        var pools = manifest.Pools.IsDefault ? [] : manifest.Pools;
        var schedules = manifest.Schedules.IsDefault ? [] : manifest.Schedules;
        var jobs = manifest.Jobs.IsDefault ? [] : manifest.Jobs;
        var schemas = GraphValidator.CreateStringHashSet(jobs.Length + (namedBindings.Length * 2));
        foreach (var job in jobs)
        {
            schemas.Add(job.InputSchema);
        }

        AddBindingSchemas(schemas, namedBindings);

        var resourceSet = GraphValidator.CreateHashSet<LogicalResource>(pools.Length + schedules.Length + jobs.Length);
        foreach (var pool in pools)
        {
            resourceSet.Add(new LogicalResource(LogicalResourceKind.Pool, pool.Key));
        }

        foreach (var schedule in schedules)
        {
            resourceSet.Add(new LogicalResource(LogicalResourceKind.Schedule, schedule.Key));
        }

        foreach (var job in jobs)
        {
            AddJobDependencies(resourceSet, job);
        }

        ImmutableArray<LogicalResource> orderedResources;
        if (resourceSet.Count == 0)
        {
            orderedResources = [];
        }
        else
        {
            var resourceArray = new LogicalResource[resourceSet.Count];
            resourceSet.CopyTo(resourceArray);
            Array.Sort(resourceArray, CompareLogicalResources);
            orderedResources = GraphValidator.WrapImmutable(resourceArray);
        }

        return new RoleRequirements(manifest.Header, namedBindings, ToSortedImmutableStrings(schemas), orderedResources);
    }

    private static void AddJobDependencies(HashSet<LogicalResource> resourceSet, DispatchJobContract job)
    {
        if (!job.OperationDependencies.IsDefaultOrEmpty)
        {
            foreach (var name in job.OperationDependencies)
            {
                resourceSet.Add(new LogicalResource(LogicalResourceKind.Dependency, name));
            }
        }

        if (job.Dependency is { } dependency)
        {
            resourceSet.Add(new LogicalResource(LogicalResourceKind.Dependency, dependency));
        }
    }

    /// <summary>Discovers worker requirements from its role artifact.</summary>
    public static RoleRequirements Requirements(WorkerManifest manifest)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        var jobs = manifest.Jobs.IsDefault ? [] : manifest.Jobs;
        var bindingMap = new Dictionary<string, BindingReference>(jobs.Length, StringComparer.Ordinal);
        var schemas = GraphValidator.CreateStringHashSet(jobs.Length * 2);
        foreach (var job in jobs)
        {
            schemas.Add(job.InputSchema);
            schemas.Add(job.ResultSchema);
            TryAddBinding(bindingMap, job.Handler);
        }

        var namedBindings = ToSortedBindings(bindingMap);
        AddBindingSchemas(schemas, namedBindings);
        return new RoleRequirements(manifest.Header, namedBindings, ToSortedImmutableStrings(schemas), []);
    }

    /// <summary>Reads the coordinator role artifact against the deployment's supported schema and graph.</summary>
    public static CoordinatorManifest ReadCoordinator(string json, int roleSchemaVersion, string graphDigest)
    {
        var manifest = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.CoordinatorManifest);
        RequireRole(manifest?.Header, ServiceRole.Coordinator, roleSchemaVersion, graphDigest);
        if (!SupportsCoordinator(manifest!))
        {
            throw new JsonException("The coordinator schema must match its terminal descriptors.");
        }

        return manifest!;
    }

    /// <summary>Reads the dispatcher role artifact against the deployment's supported schema and graph.</summary>
    public static DispatcherManifest ReadDispatcher(string json, int roleSchemaVersion, string graphDigest)
    {
        var manifest = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.DispatcherManifest);
        RequireRole(manifest?.Header, ServiceRole.Dispatcher, roleSchemaVersion, graphDigest);
        return manifest!;
    }

    /// <summary>Reads the worker role artifact against the deployment's supported schema and graph.</summary>
    public static WorkerManifest ReadWorker(string json, int roleSchemaVersion, string graphDigest)
    {
        var manifest = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.WorkerManifest);
        RequireRole(manifest?.Header, ServiceRole.Worker, roleSchemaVersion, graphDigest);
        return manifest!;
    }

    /// <summary>Constructs the transition table from an already verified coordinator artifact.</summary>
    public static WorkflowTransitionTable TransitionsFor(CoordinatorManifest manifest, VersionedKey workflow)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        PortablePlatform.ThrowIfNull(workflow, nameof(workflow));
        if (manifest.Workflows.IsDefault)
        {
            throw new InvalidOperationException("The coordinator manifest workflows collection is uninitialized.");
        }

        WorkflowDefinition? matched = null;
        foreach (var definition in manifest.Workflows)
        {
            if (definition is null)
            {
                throw new InvalidOperationException("The coordinator manifest contains a null workflow definition.");
            }

            if (definition.Key != workflow)
            {
                continue;
            }

            if (matched is not null)
            {
                throw new InvalidOperationException("Sequence contains more than one matching element");
            }

            matched = definition;
        }

        if (matched is null)
        {
            throw new InvalidOperationException("Sequence contains no matching element");
        }

        return new WorkflowTransitionTable(matched);
    }

    /// <summary>Fails startup when the artifact's role, schema, or graph identity differs from its host binding.</summary>
    public static CompilerDiagnostic? CheckCompatibility(
        RoleManifestHeader header, ServiceRole expectedRole, int expectedRoleSchema, string expectedDigest)
    {
        PortablePlatform.ThrowIfNull(header, nameof(header));
        return SupportsHeader(header) &&
            header.Role == expectedRole &&
            header.RoleSchemaVersion == expectedRoleSchema &&
            StringComparer.Ordinal.Equals(header.GraphDigest, expectedDigest)
            ? null
            : new("BF102", "role", "The manifest must match the host role, supported schema version, and graph digest.");
    }

    internal static bool SupportsHeader(RoleManifestHeader header)
    {
        if (header.FormatVersion != header.RoleSchemaVersion)
        {
            return false;
        }

        if (header.FormatVersion == 1)
        {
            return true;
        }

        if (header.FormatVersion != 2 || header.Role != ServiceRole.Coordinator || header.RequiredCapabilities.IsDefault)
        {
            return false;
        }

        foreach (var cap in header.RequiredCapabilities)
        {
            if (StringComparer.Ordinal.Equals(cap, TerminalEmission.Capability))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool SupportsCoordinator(CoordinatorManifest manifest)
    {
        if (manifest.Workflows.IsDefault || manifest.Jobs.IsDefault || manifest.Bindings.IsDefault)
        {
            return false;
        }

        var declaredJobs = GraphValidator.CreateHashSet<VersionedKey>(manifest.Jobs.Length);
        foreach (var job in manifest.Jobs)
        {
            if (job is null)
            {
                return false;
            }

            declaredJobs.Add(job.Key);
        }

        foreach (var flow in manifest.Workflows)
        {
            if (flow is null || flow.Nodes.IsDefault)
            {
                return false;
            }
        }

        bool emits = false;
        foreach (var flow in manifest.Workflows)
        {
            foreach (var node in flow.Nodes)
            {
                if (node?.Dispatch is { } dispatch && !declaredJobs.Contains(dispatch.Job))
                {
                    return false;
                }

                if (node?.Compensation?.Dispatch is { } compDispatch && !declaredJobs.Contains(compDispatch.Job))
                {
                    return false;
                }

                if (node?.Subworkflow?.MaxOutstanding is { } limit &&
                    (limit is < 1 or > 128 || manifest.Header.RequiredCapabilities.IsDefault ||
                        !manifest.Header.RequiredCapabilities.Contains(SubworkflowDefinition.Capability)))
                {
                    return false;
                }

                if (node?.Emit is not { } emission)
                {
                    continue;
                }

                emits = true;
                var projection = emission.Projection;
                if (node.Kind != NodeKind.End || emission.MessageVersion <= 0 || projection is null || projection.InputSchemas.IsDefault
                    || projection.InputSchemas.Length != 2
                    || !StringComparer.Ordinal.Equals(projection.InputSchemas[0], flow.StateSchema)
                    || !StringComparer.Ordinal.Equals(projection.InputSchemas[1], TerminalEmission.ReceiptSchema)
                    || (projection.Expression is null && !HasMatchingBinding(manifest.Bindings, projection)))
                {
                    return false;
                }
            }
        }

        return emits == (manifest.Header.RoleSchemaVersion == 2);
    }

    private static bool HasMatchingBinding(ImmutableArray<BindingReference> bindings, BindingReference projection)
    {
        for (var i = 0; i < bindings.Length; i++)
        {
            var candidate = bindings[i];
            if (StringComparer.Ordinal.Equals(candidate.Id, projection.Id)
                && StringComparer.Ordinal.Equals(candidate.OutputSchema, projection.OutputSchema)
                && InputSchemasEqual(candidate.InputSchemas, projection.InputSchemas))
            {
                return true;
            }
        }

        return false;
    }

    private static bool InputSchemasEqual(ImmutableArray<string> left, ImmutableArray<string> right)
    {
        if (left.IsDefault || left.Length != right.Length)
        {
            return false;
        }

        for (var j = 0; j < left.Length; j++)
        {
            if (!StringComparer.Ordinal.Equals(left[j], right[j]))
            {
                return false;
            }
        }

        return true;
    }

    private static void RequireRole(RoleManifestHeader? header, ServiceRole role, int version, string digest)
    {
        if (header is null || CheckCompatibility(header, role, version, digest) is not null)
        {
            throw new JsonException("The role artifact does not match the deployment role, schema, and graph.");
        }
    }

    internal static CoordinatorManifest Coordinator(ServiceDefinition graph, string digest)
    {
        var keys = new HashSet<VersionedKey>();
        var bindingMap = new Dictionary<string, BindingReference>(StringComparer.Ordinal);
        foreach (var workflow in graph.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                CollectCoordinatorNodeContracts(node, keys, bindingMap);
            }
        }

        var jobBuilder = ImmutableArray.CreateBuilder<CoordinatorJobContract>(keys.Count);
        foreach (var job in graph.Jobs)
        {
            if (keys.Contains(job.Key))
            {
                jobBuilder.Add(new CoordinatorJobContract(job.Key, job.InputSchema, job.ResultSchema));
            }
        }

        return new CoordinatorManifest(
            Header(graph, digest, ServiceRole.Coordinator),
            graph.Workflows,
            jobBuilder.ToImmutable(),
            ToSortedBindings(bindingMap));
    }

    private static void CollectCoordinatorNodeContracts(
        NodeDefinition node,
        HashSet<VersionedKey> keys,
        Dictionary<string, BindingReference> bindingMap)
    {
        TryAddBinding(bindingMap, node.Function);
        if (node.Dispatch is { } dispatch)
        {
            keys.Add(dispatch.Job);
            TryAddBinding(bindingMap, dispatch.Request);
            TryAddBinding(bindingMap, dispatch.Operation);
            TryAddBinding(bindingMap, dispatch.Deadline);
        }

        if (node.Subworkflow is { } subworkflow)
        {
            TryAddBinding(bindingMap, subworkflow.Input);
            TryAddBinding(bindingMap, subworkflow.Completion);
        }

        TryAddBinding(bindingMap, node.Compensation?.Function);
        if (node.Compensation?.Dispatch is { } compDispatch)
        {
            keys.Add(compDispatch.Job);
            TryAddBinding(bindingMap, compDispatch.Request);
            TryAddBinding(bindingMap, compDispatch.Operation);
            TryAddBinding(bindingMap, compDispatch.Deadline);
            TryAddBinding(bindingMap, compDispatch.OnSuccess);
        }

        TryAddBinding(bindingMap, node.Emit?.Projection);
        foreach (var edge in node.Edges)
        {
            TryAddBinding(bindingMap, edge.Function);
        }
    }

    internal static DispatcherManifest Dispatcher(ServiceDefinition graph, string digest)
    {
        var jobs = new DispatchJobContract[graph.Jobs.Length];
        for (var i = 0; i < graph.Jobs.Length; i++)
        {
            var job = graph.Jobs[i];
            jobs[i] = new DispatchJobContract(job.Key, job.Pool, job.InputSchema, job.Recovery, job.Dependency, job.ReceiptRetention)
            {
                Batch = job.Batch,
                OperationDependencies = job.OperationDependencies,
                StandaloneRetry = job.StandaloneRetry,
                ResultSchema = IsPortable(graph) ? job.ResultSchema : null,
            };
        }

        var bindingMap = new Dictionary<string, BindingReference>((graph.Pools.Length * 2) + graph.Schedules.Length, StringComparer.Ordinal);
        foreach (var pool in graph.Pools)
        {
            TryAddBinding(bindingMap, pool.Tenant);
            TryAddBinding(bindingMap, pool.FairnessKey);
        }

        foreach (var schedule in graph.Schedules)
        {
            TryAddBinding(bindingMap, schedule.Input);
        }

        var manifest = new DispatcherManifest(
            Header(graph, digest, ServiceRole.Dispatcher),
            graph.Pools,
            GraphValidator.WrapImmutable(jobs),
            graph.Schedules,
            ToSortedBindings(bindingMap));
        return IsPortable(graph)
            ? (manifest with { Header = manifest.Header with { GraphDigest = ComputeContractDigest(manifest with { Header = manifest.Header with { GraphDigest = string.Empty } }) } }).WithKnownContractDigest(true)
            : manifest.WithKnownContractDigest(false);
    }

    internal static WorkerManifest Worker(ServiceDefinition graph, string digest)
    {
        var jobs = new WorkerJobContract[graph.Jobs.Length];
        for (var i = 0; i < graph.Jobs.Length; i++)
        {
            var job = graph.Jobs[i];
            jobs[i] = new WorkerJobContract(job.Key, job.InputSchema, job.ResultSchema, job.Handler!)
            {
                Batch = job.Batch,
                OperationDependencies = job.OperationDependencies,
            };
        }

        var manifest = new WorkerManifest(
            Header(graph, digest, ServiceRole.Worker),
            GraphValidator.WrapImmutable(jobs));
        return IsPortable(graph)
            ? (manifest with { Header = manifest.Header with { GraphDigest = ComputeContractDigest(manifest with { Header = manifest.Header with { GraphDigest = string.Empty } }) } }).WithKnownContractDigest(true)
            : manifest.WithKnownContractDigest(false);
    }

    /// <summary>Tells whether a declaration is format 4.</summary>
    /// <remarks>
    /// In format 4 only the coordinator binds to the program digest. The dispatcher and the worker bind to the job,
    /// pool and schema contracts that their manifests hold: the digest in their header is the digest of the manifest
    /// itself, with an empty digest in its header. A change to a guard or another workflow expression therefore
    /// leaves both manifests equal, and it needs no new worker build.
    /// </remarks>
    private static bool IsPortable(ServiceDefinition graph) => graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion;

    /// <summary>Verifies once whether an externally deserialized dispatcher manifest carries its own contract-scoped digest.</summary>
    internal static bool VerifyContractScopedDigest(DispatcherManifest manifest) =>
        StringComparer.Ordinal.Equals(
            manifest.Header.GraphDigest,
            ComputeContractDigest(manifest with { Header = manifest.Header with { GraphDigest = string.Empty } }));

    /// <summary>Verifies once whether an externally deserialized worker manifest carries its own contract-scoped digest.</summary>
    internal static bool VerifyContractScopedDigest(WorkerManifest manifest) =>
        StringComparer.Ordinal.Equals(
            manifest.Header.GraphDigest,
            ComputeContractDigest(manifest with { Header = manifest.Header with { GraphDigest = string.Empty } }));

    private static string ComputeContractDigest(DispatcherManifest manifest)
    {
#if BIFROST_ANALYZER
        return ContractDigest(Write(manifest));
#else
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(scope.Writer, manifest, CompilerJsonContext.Default.DispatcherManifest);
        scope.Writer.Flush();
        CanonicalGraphJson.TryCanonicalize(scope.WrittenSpan, out var canonical, out _);
        return Bifrost.Buffers.Utf8Sha256.HexLower(canonical);
#endif
    }

    private static string ComputeContractDigest(WorkerManifest manifest)
    {
#if BIFROST_ANALYZER
        return ContractDigest(Write(manifest));
#else
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(scope.Writer, manifest, CompilerJsonContext.Default.WorkerManifest);
        scope.Writer.Flush();
        CanonicalGraphJson.TryCanonicalize(scope.WrittenSpan, out var canonical, out _);
        return Bifrost.Buffers.Utf8Sha256.HexLower(canonical);
#endif
    }

#if BIFROST_ANALYZER
    /// <summary>Computes the contract digest of a serialized role manifest: the SHA-256 of its RFC 8785 bytes.</summary>
    private static string ContractDigest(string json)
    {
        CanonicalGraphJson.TryCanonicalize(System.Text.Encoding.UTF8.GetBytes(json), out var canonical, out _);
        return CanonicalGraphJson.ComputeDigest(canonical);
    }
#endif

    /// <summary>Adds a binding that the host registers. A position with an expression is evaluated, so the host registers no function for it.</summary>
    private static void TryAddBinding(Dictionary<string, BindingReference> map, BindingReference? binding)
    {
        if (binding is not null && binding.Expression is null && !map.ContainsKey(binding.Id))
        {
            map.Add(binding.Id, binding);
        }
    }

    private static ImmutableArray<BindingReference> ToSortedBindings(Dictionary<string, BindingReference> map)
    {
        if (map.Count == 0)
        {
            return [];
        }

        var array = new BindingReference[map.Count];
        map.Values.CopyTo(array, 0);
        Array.Sort(array, CompareBindingsById);
        return GraphValidator.WrapImmutable(array);
    }

    private static ImmutableArray<BindingReference> EnsureSortedUniqueBindings(ImmutableArray<BindingReference> bindings)
    {
        if (bindings.IsDefault || bindings.IsEmpty)
        {
            return [];
        }

        var alreadySortedUnique = true;
        for (var i = 1; i < bindings.Length; i++)
        {
            if (StringComparer.Ordinal.Compare(bindings[i - 1].Id, bindings[i].Id) < 0)
            {
                continue;
            }

            alreadySortedUnique = false;
            break;
        }

        if (alreadySortedUnique)
        {
            return bindings;
        }

        var map = new Dictionary<string, BindingReference>(bindings.Length, StringComparer.Ordinal);
        foreach (var binding in bindings)
        {
            TryAddBinding(map, binding);
        }

        return ToSortedBindings(map);
    }

    private static void AddBindingSchemas(HashSet<string> schemas, ImmutableArray<BindingReference> bindings)
    {
        for (var i = 0; i < bindings.Length; i++)
        {
            var binding = bindings[i];
            schemas.Add(binding.OutputSchema);
            if (binding.InputSchemas.IsDefault)
            {
                continue;
            }

            foreach (var input in binding.InputSchemas)
            {
                schemas.Add(input);
            }
        }
    }

    private static ImmutableArray<string> ToSortedImmutableStrings(HashSet<string> set)
    {
        if (set.Count == 0)
        {
            return [];
        }

        var array = new string[set.Count];
        set.CopyTo(array);
        Array.Sort(array, StringComparer.Ordinal);
        return GraphValidator.WrapImmutable(array);
    }

    private static ImmutableArray<string> EnsureSortedUniqueStrings(ImmutableArray<string> values)
    {
        if (values.IsDefault || values.IsEmpty)
        {
            return [];
        }

        if (IsStrictlySortedOrdinal(values))
        {
            return values;
        }

        var set = GraphValidator.CreateStringHashSet(values.Length);
        foreach (var item in values)
        {
            set.Add(item);
        }

        return ToSortedImmutableStrings(set);
    }

    private static bool IsStrictlySortedOrdinal(ImmutableArray<string> values)
    {
        for (var i = 1; i < values.Length; i++)
        {
            if (StringComparer.Ordinal.Compare(values[i - 1], values[i]) >= 0)
            {
                return false;
            }
        }

        return true;
    }

    private static RoleManifestHeader Header(ServiceDefinition graph, string digest, ServiceRole role)
    {
        RoleContractDefinition? contract = null;
        foreach (var candidate in graph.RoleContracts)
        {
            if (candidate.Role != role)
            {
                continue;
            }

            contract = candidate;
            break;
        }

        var emitsPortable = role == ServiceRole.Coordinator && IsPortable(graph) && graph.Workflows.Any(w => w.Nodes.Any(n => n.Emit is not null));
        var schema = contract?.SchemaVersion ?? (emitsPortable ? 2 : ServiceCompiler.FormatVersion);
        ImmutableArray<string> capabilities;
        if (contract is null || contract.RequiredCapabilities.IsDefaultOrEmpty)
        {
            capabilities = EnsureSortedUniqueStrings(graph.RequiredCapabilities);
        }
        else if (graph.RequiredCapabilities.IsDefaultOrEmpty)
        {
            capabilities = EnsureSortedUniqueStrings(contract.RequiredCapabilities);
        }
        else
        {
            var capSet = GraphValidator.CreateStringHashSet(graph.RequiredCapabilities.Length + contract.RequiredCapabilities.Length);
            foreach (var cap in graph.RequiredCapabilities)
            {
                capSet.Add(cap);
            }

            foreach (var cap in contract.RequiredCapabilities)
            {
                capSet.Add(cap);
            }

            capabilities = ToSortedImmutableStrings(capSet);
        }

        if (role is ServiceRole.Worker or ServiceRole.Dispatcher &&
            graph.Jobs.Any(job => !job.OperationDependencies.IsDefaultOrEmpty) &&
            !capabilities.Contains(JobDefinition.OperationCapability))
        {
            capabilities = capabilities.Add(JobDefinition.OperationCapability).Sort(StringComparer.Ordinal);
        }

        if (role is ServiceRole.Worker or ServiceRole.Dispatcher &&
            graph.Jobs.Any(job => job.Batch is not null) && !capabilities.Contains(BatchPolicy.Capability))
        {
            capabilities = capabilities.Add(BatchPolicy.Capability).Sort(StringComparer.Ordinal);
        }

        if (role is ServiceRole.Worker or ServiceRole.Dispatcher &&
            graph.Jobs.Any(job => job.Batch?.FlushBeforeDeadline > TimeSpan.Zero) &&
            !capabilities.Contains(BatchPolicy.DeadlineCapability))
        {
            capabilities = capabilities.Add(BatchPolicy.DeadlineCapability).Sort(StringComparer.Ordinal);
        }

        if (role == ServiceRole.Coordinator && graph.Workflows.Any(w => w.Nodes.Any(n => n.Subworkflow?.MaxOutstanding is not null)) &&
            !capabilities.Contains(SubworkflowDefinition.Capability))
        {
            capabilities = capabilities.Add(SubworkflowDefinition.Capability).Sort(StringComparer.Ordinal);
        }

        if (emitsPortable && !capabilities.Contains(TerminalEmission.Capability))
        {
            capabilities = capabilities.Add(TerminalEmission.Capability).Sort(StringComparer.Ordinal);
        }

        return new RoleManifestHeader(schema, schema, role, graph.ServiceKey, digest, capabilities, graph.Imports);
    }
}
