// =============================================================================
// <copyright file="GraphValidator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel.Scheduling;
#else
using Bifrost.Services.Scheduling;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

internal static partial class GraphValidator
{
    private static readonly Comparison<PoolDefinition?> ComparePools =
        static (left, right) => StringComparer.Ordinal.Compare(left?.Key, right?.Key);

    private static readonly Comparison<JobDefinition?> CompareJobs = static (left, right) =>
    {
        var cmp = StringComparer.Ordinal.Compare(left?.Key?.Name, right?.Key?.Name);
        return cmp != 0 ? cmp : Nullable.Compare(left?.Key?.Version, right?.Key?.Version);
    };

    private static readonly Comparison<WorkflowDefinition?> CompareWorkflows = static (left, right) =>
    {
        var cmp = StringComparer.Ordinal.Compare(left?.Key?.Name, right?.Key?.Name);
        return cmp != 0 ? cmp : Nullable.Compare(left?.Key?.Version, right?.Key?.Version);
    };

    private static readonly Comparison<ScheduleDefinition?> CompareSchedules = static (left, right) =>
    {
        var cmp = StringComparer.Ordinal.Compare(left?.Key, right?.Key);
        return cmp != 0 ? cmp : Nullable.Compare(left?.Generation, right?.Generation);
    };

    private static readonly Comparison<RoleContractDefinition?> CompareRoles = static (left, right) =>
    {
        var cmp = Nullable.Compare(left?.Role, right?.Role);
        return cmp != 0 ? cmp : Nullable.Compare(left?.SchemaVersion, right?.SchemaVersion);
    };

    private static readonly Comparison<ModuleReference?> CompareImports = static (left, right) =>
    {
        var cmp = StringComparer.Ordinal.Compare(left?.Key?.Name, right?.Key?.Name);
        return cmp != 0 ? cmp : Nullable.Compare(left?.Key?.Version, right?.Key?.Version);
    };

    private static readonly Comparison<NodeDefinition?> CompareNodes =
        static (left, right) => StringComparer.Ordinal.Compare(left?.Key, right?.Key);

    private static readonly Comparison<EdgeDefinition?> CompareEdges = static (left, right) =>
    {
        var cmp = Nullable.Compare(left?.Kind, right?.Kind);
        return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left?.Label, right?.Label);
    };

    private static readonly Comparison<string?> CompareStrings = StringComparer.Ordinal.Compare;

    internal static ImmutableArray<T> WrapImmutable<T>(T[] items) =>
#if BIFROST_ANALYZER
        ImmutableArray.Create(items);
#else
        System.Runtime.InteropServices.ImmutableCollectionsMarshal.AsImmutableArray(items);
#endif

    internal static HashSet<T> CreateHashSet<T>(int capacity, IEqualityComparer<T>? comparer = null) =>
#if BIFROST_ANALYZER
        new HashSet<T>(comparer);
#else
        new HashSet<T>(capacity, comparer);
#endif

    internal static HashSet<string> CreateStringHashSet(int capacity) =>
#if BIFROST_ANALYZER
        new HashSet<string>(StringComparer.Ordinal);
#else
        new HashSet<string>(capacity, StringComparer.Ordinal);
#endif

    internal static ServiceDefinition Normalize(ServiceDefinition graph)
    {
        var normVersion = graph.NormalizationVersion is null or 1 ? null : graph.NormalizationVersion;
        var effectiveNorm = graph.NormalizationVersion ?? 1;

        var pools = NormalizeSorted(graph.Pools, ComparePools, out var poolsChanged);
        var jobs = NormalizeSorted(graph.Jobs, CompareJobs, out var jobsChanged);
        for (int i = 0; i < jobs.Length; i++)
        {
            if (jobs[i] is not { OperationDependencies.IsDefaultOrEmpty: false } job)
            {
                continue;
            }

            var names = NormalizeSorted(job.OperationDependencies, CompareStrings, out var changed);
            if (!changed)
            {
                continue;
            }

            jobs = jobs.SetItem(i, job with { OperationDependencies = names });
            jobsChanged = true;
        }

        var workflows = NormalizeWorkflows(graph.Workflows, effectiveNorm, out var workflowsChanged);
        var schedules = NormalizeSchedules(graph.Schedules, effectiveNorm, out var schedulesChanged);
        var capabilities = NormalizeSorted(graph.RequiredCapabilities, CompareStrings, out var capsChanged);
        var roles = NormalizeRoles(graph.RoleContracts, out var rolesChanged);
        var imports = NormalizeSorted(graph.Imports, CompareImports, out var importsChanged);

        if (normVersion == graph.NormalizationVersion
            && !poolsChanged && !jobsChanged && !workflowsChanged
            && !schedulesChanged && !capsChanged && !rolesChanged && !importsChanged)
        {
            return graph;
        }

        return graph with
        {
            NormalizationVersion = normVersion,
            Pools = pools,
            Jobs = jobs,
            Workflows = workflows,
            Schedules = schedules,
            RequiredCapabilities = capabilities,
            RoleContracts = roles,
            Imports = imports,
        };
    }

    internal static void Validate(ServiceDefinition graph, List<CompilerDiagnostic> errors)
    {
        var emits = HasAnyEmission(graph.Workflows);
        var portable = graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion;
        if (!portable && graph.FormatVersion != (emits ? 2 : 1))
        {
            Add(errors, "BF102", "formatVersion", "Unsupported service graph format version.");
        }

        if (portable
            ? graph.NormalizationVersion is not null
            : graph.NormalizationVersion is not null and not (>= ServiceCompiler.OrderedJoinNormalizationVersion and <= ServiceCompiler.CurrentNormalizationVersion))
        {
            Add(errors, "BF102", "normalizationVersion", "Unsupported service graph normalization version.");
        }

        if (portable)
        {
            ValidatePortableMembers(graph, errors);
        }
        else if (HasPortableMembers(graph))
        {
            Add(errors, "BF102", "formatVersion", "Only a format 4 declaration has features, schemas, run migrations and expressions.");
        }

        RequireId(graph.ServiceKey, "serviceKey", errors);
        var pools = Index(graph.Pools, static pool => pool.Key, "pools", errors);
        var jobs = Index(graph.Jobs, static job => job.Key, "jobs", errors);
        var workflows = Index(graph.Workflows, static flow => flow.Key, "workflows", errors);
        _ = Index(graph.Schedules, static schedule => (schedule.Key, schedule.Generation), "schedules", errors);
        _ = Index(graph.RoleContracts, static contract => contract.Role, "roles", errors);
        _ = Index(graph.Imports, static reference => reference.Key, "imports", errors);
        ValidateIds(graph.RequiredCapabilities, "capabilities", errors);

        if (emits)
        {
            ValidateTerminalEmissionCapabilities(graph, portable, errors);
        }

        foreach (var role in graph.RoleContracts)
        {
            if (role is null)
            {
                continue;
            }

            if (!IsDefinedRole(role.Role) || role.SchemaVersion != (emits && role.Role == ServiceRole.Coordinator ? 2 : 1))
            {
                Add(errors, "BF102", $"roles/{role.Role}", "Unsupported role or role schema version.");
            }

            ValidateRoleCapabilities(Items(role.RequiredCapabilities), role.Role, errors);
        }

        foreach (var import in graph.Imports)
        {
            if (import is null)
            {
                continue;
            }

            if (!IsLowerHexSha256(import.Digest))
            {
                Add(errors, "BF110", $"imports/{import.Key?.Name}", "A module digest must be a lowercase SHA-256 value.");
            }
        }

        ValidatePools(pools, errors);
        ValidateJobs(jobs, pools, errors);
        ValidateSchedules(graph.Schedules, jobs, workflows, errors);

        foreach (var flow in workflows.Values)
        {
            ValidateWorkflow(flow, jobs, workflows, portable, errors);
        }

        ValidateWorkflowCallCycles(workflows, errors);
        ValidateBindingIds(graph, errors);
    }

    private static bool HasAnyEmission(ImmutableArray<WorkflowDefinition> workflows)
    {
        foreach (var flow in workflows)
        {
            if (flow is not null && HasWorkflowEmission(Items(flow.Nodes)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasWorkflowEmission(ImmutableArray<NodeDefinition> nodes)
    {
        for (var i = 0; i < nodes.Length; i++)
        {
            if (nodes[i]?.Emit is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static void ValidateTerminalEmissionCapabilities(ServiceDefinition graph, bool portable, List<CompilerDiagnostic> errors)
    {
        var nonCoordinatorHasTerminalCap = ContainsString(graph.RequiredCapabilities, TerminalEmission.Capability);
        var coordinatorHasTerminalCap = false;
        foreach (var role in graph.RoleContracts)
        {
            if (role is null || !ContainsString(Items(role.RequiredCapabilities), TerminalEmission.Capability))
            {
                continue;
            }

            if (role.Role == ServiceRole.Coordinator)
            {
                coordinatorHasTerminalCap = true;
            }
            else
            {
                nonCoordinatorHasTerminalCap = true;
            }
        }

        if (nonCoordinatorHasTerminalCap)
        {
            Add(errors, "BF102", "capabilities", "The terminal capability belongs to an emitting coordinator.");
        }

        if (!coordinatorHasTerminalCap && !portable)
        {
            Add(errors, "BF102", "roles/Coordinator", "An emitting graph requires the PostgreSQL terminal emission capability.");
        }
    }

    /// <summary>
    /// Checks the members that only format 4 has. This host supports no feature. Each pinned schema has a unique
    /// identifier and the digest of its shape, and each run migration continues at a node of its workflow.
    /// </summary>
    private static void ValidatePortableMembers(ServiceDefinition graph, List<CompilerDiagnostic> errors)
    {
        foreach (var feature in Items(graph.Features))
        {
            Add(errors, "BF102", "features", $"Unsupported service graph feature '{DisplayId(feature)}'.");
        }

        var schemaIds = CreateStringHashSet(Items(graph.Schemas).Length);
        foreach (var schema in Items(graph.Schemas))
        {
            if (schema is null)
            {
                continue;
            }

            if (!schemaIds.Add(schema.Id))
            {
                Add(errors, "BF101", $"schemas/{DisplayId(schema.Id)}", "A schema identifier is declared more than once.");
            }

            if (schema.Shape is null || !StringComparer.Ordinal.Equals(schema.Digest, CanonicalShapeDigest(schema.Shape)))
            {
                Add(errors, "BF103", $"schemas/{DisplayId(schema.Id)}/digest", "The schema digest must be the SHA-256 of the RFC 8785 bytes of its shape.");
            }
        }

        foreach (var workflow in Items(graph.Workflows))
        {
            if (workflow is not null)
            {
                ValidateWorkflowMigrations(workflow, errors);
            }
        }
    }

    private static void ValidateWorkflowMigrations(WorkflowDefinition workflow, List<CompilerDiagnostic> errors)
    {
        var nodes = Items(workflow.Nodes);
        foreach (var migration in Items(workflow.Migrations))
        {
            if (migration is null || !ContainsNodeWithKey(nodes, migration.Target))
            {
                Add(errors, "BF104", $"workflows/{workflow.Key?.Name}:{workflow.Key?.Version}/migrations/{DisplayId(migration?.Target)}",
                    "A run migration must continue at a node of its workflow.");
            }
        }
    }

    private static bool ContainsNodeWithKey(ImmutableArray<NodeDefinition> nodes, string? target)
    {
        for (var i = 0; i < nodes.Length; i++)
        {
            if (StringComparer.Ordinal.Equals(nodes[i]?.Key, target))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Computes the digest of a schema shape: the SHA-256 of its RFC 8785 bytes, or null when the text has no canonical form.</summary>
    private static string? CanonicalShapeDigest(string shape) =>
        CanonicalGraphJson.TryCanonicalize(System.Text.Encoding.UTF8.GetBytes(shape), out var canonical, out _)
            ? CanonicalGraphJson.ComputeDigest(canonical)
            : null;

    /// <summary>Tells whether a declaration has a member that only format 4 has.</summary>
    private static bool HasPortableMembers(ServiceDefinition graph) =>
        !graph.Features.IsDefault || !graph.Schemas.IsDefault ||
        Items(graph.Workflows).Any(workflow => workflow is not null && !workflow.Migrations.IsDefault) ||
        Bindings(graph).Any(binding => binding.Expression is not null);

    /// <summary>Lists each binding of a declaration: job handlers, pool and schedule selectors, and each workflow position.</summary>
    internal static IEnumerable<BindingReference> Bindings(ServiceDefinition graph)
    {
        var bindings = new List<BindingReference?>();
        foreach (var pool in Items(graph.Pools))
        {
            bindings.Add(pool?.Tenant);
            bindings.Add(pool?.FairnessKey);
        }

        foreach (var job in Items(graph.Jobs))
        {
            bindings.Add(job?.Handler);
        }

        foreach (var schedule in Items(graph.Schedules))
        {
            bindings.Add(schedule?.Input);
        }

        foreach (var workflow in Items(graph.Workflows))
        {
            foreach (var node in Items(workflow?.Nodes ?? default))
            {
                CollectNodeBindings(node, bindings);
            }
        }

        return bindings.OfType<BindingReference>();
    }

    private static void CollectNodeBindings(NodeDefinition? node, List<BindingReference?> bindings)
    {
        if (node is null)
        {
            return;
        }

        bindings.Add(node.Function);
        bindings.Add(node.Dispatch?.Request);
        bindings.Add(node.Dispatch?.Operation);
        bindings.Add(node.Dispatch?.Deadline);
        bindings.Add(node.Subworkflow?.Input);
        bindings.Add(node.Subworkflow?.Completion);
        bindings.Add(node.Compensation?.Function);
        bindings.Add(node.Compensation?.Dispatch?.Request);
        bindings.Add(node.Compensation?.Dispatch?.Operation);
        bindings.Add(node.Compensation?.Dispatch?.Deadline);
        bindings.Add(node.Compensation?.Dispatch?.OnSuccess);
        bindings.Add(node.Emit?.Projection);
        foreach (var edge in Items(node.Edges))
        {
            bindings.Add(edge?.Function);
        }
    }

    /// <summary>Returns a sorted copy; non-null Comparison&lt;T?&gt; is safe for Array.Sort on T[].</summary>
    private static ImmutableArray<T> NormalizeSorted<T>(
        ImmutableArray<T> source,
        Comparison<T?> comparison,
        out bool changed)
    {
        if (source.IsDefault)
        {
            changed = true;
            return [];
        }

        if (source.Length <= 1 || IsSorted(source, comparison))
        {
            changed = false;
            return source;
        }

        var copy = new T[source.Length];
        source.CopyTo(copy);
        Array.Sort(copy, comparison!);
        changed = true;
        return WrapImmutable(copy);
    }

    private static bool IsSorted<T>(ImmutableArray<T> items, Comparison<T?> comparison)
    {
        for (var i = 1; i < items.Length; i++)
        {
            if (comparison(items[i - 1], items[i]) > 0)
            {
                return false;
            }
        }

        return true;
    }

    private static ImmutableArray<ScheduleDefinition> NormalizeSchedules(
        ImmutableArray<ScheduleDefinition> source,
        int normalization,
        out bool changed)
    {
        if (source.IsDefault)
        {
            changed = true;
            return [];
        }

        var needsChange = !IsSorted(source, CompareSchedules) || AnyScheduleNeedsNormalization(source, normalization);
        if (!needsChange)
        {
            changed = false;
            return source;
        }

        var copy = new ScheduleDefinition[source.Length];
        for (var i = 0; i < source.Length; i++)
        {
            copy[i] = NormalizeSchedule(source[i], normalization);
        }

        Array.Sort(copy, CompareSchedules);
        changed = true;
        return WrapImmutable(copy);
    }

    private static bool AnyScheduleNeedsNormalization(ImmutableArray<ScheduleDefinition> source, int normalization)
    {
        for (var i = 0; i < source.Length; i++)
        {
            if (!ReferenceEquals(NormalizeSchedule(source[i], normalization), source[i]))
            {
                return true;
            }
        }

        return false;
    }

    // Keep malformed null entries for the validator to diagnose after normalization.
    private static ScheduleDefinition NormalizeSchedule(ScheduleDefinition schedule, int normalization)
    {
        if (schedule is null)
        {
            return null!;
        }

        var normalized = schedule is { TimeZone: null } ? schedule with { TimeZone = "UTC" } : schedule;
        if (normalization < ServiceCompiler.CurrentNormalizationVersion
            || normalized.Cadence?.Registration is not { PayloadJson: { } payload } registration
            || payload.IndexOf('\r') < 0)
        {
            return normalized;
        }

        return normalized with
        {
            Cadence = normalized.Cadence with { Registration = registration with { PayloadJson = WithLineFeeds(payload) } },
        };
    }

    private static string WithLineFeeds(string text) => text.Replace("\r\n", "\n").Replace('\r', '\n');

    private static ImmutableArray<RoleContractDefinition> NormalizeRoles(
        ImmutableArray<RoleContractDefinition> source,
        out bool changed)
    {
        if (source.IsDefault)
        {
            changed = true;
            return [];
        }

        if (IsSorted(source, CompareRoles) && AreRoleCapabilitiesSorted(source))
        {
            changed = false;
            return source;
        }

        var copy = new RoleContractDefinition[source.Length];
        for (var i = 0; i < source.Length; i++)
        {
            var r = source[i];
            copy[i] = r is null
                ? null!
                : r with { RequiredCapabilities = NormalizeSorted(r.RequiredCapabilities, CompareStrings, out _) };
        }

        Array.Sort(copy, CompareRoles);
        changed = true;
        return WrapImmutable(copy);
    }

    private static bool AreRoleCapabilitiesSorted(ImmutableArray<RoleContractDefinition> source)
    {
        for (var i = 0; i < source.Length; i++)
        {
            var r = source[i];
            if (r is not null && (r.RequiredCapabilities.IsDefault || !IsSorted(r.RequiredCapabilities, CompareStrings)))
            {
                return false;
            }
        }

        return true;
    }

    private static ImmutableArray<WorkflowDefinition> NormalizeWorkflows(
        ImmutableArray<WorkflowDefinition> source,
        int normalization,
        out bool changed)
    {
        if (source.IsDefault)
        {
            changed = true;
            return [];
        }

        var orderChanged = !IsSorted(source, CompareWorkflows);
        WorkflowDefinition[]? copy = orderChanged ? new WorkflowDefinition[source.Length] : null;
        if (copy is not null)
        {
            source.CopyTo(copy);
            Array.Sort(copy, CompareWorkflows);
        }

        var anyFlowChanged = false;
        var count = source.Length;
        for (var i = 0; i < count; i++)
        {
            var current = copy is not null ? copy[i] : source[i];
            var normalized = NormalizeWorkflow(current, normalization, out var flowChanged);
            if (!flowChanged)
            {
                continue;
            }

            if (copy is null)
            {
                copy = new WorkflowDefinition[count];
                source.CopyTo(copy);
            }

            copy[i] = normalized;
            anyFlowChanged = true;
        }

        if (copy is null)
        {
            changed = false;
            return source;
        }

        changed = orderChanged || anyFlowChanged;
        return WrapImmutable(copy);
    }

    private static WorkflowDefinition NormalizeWorkflow(WorkflowDefinition flow, int normalization, out bool changed)
    {
        if (flow is null)
        {
            changed = false;
            return null!;
        }

        if (flow.Nodes.IsDefault)
        {
            changed = true;
            return flow with { Nodes = [] };
        }

        var nodes = flow.Nodes;
        var orderChanged = !IsSorted(nodes, CompareNodes);
        NodeDefinition[]? copy = orderChanged ? new NodeDefinition[nodes.Length] : null;
        if (copy is not null)
        {
            nodes.CopyTo(copy);
            Array.Sort(copy, CompareNodes);
        }

        var anyNodeChanged = false;
        for (var i = 0; i < nodes.Length; i++)
        {
            var node = copy is not null ? copy[i] : nodes[i];
            var normalized = NormalizeNode(node, normalization, out var nodeChanged);
            if (!nodeChanged)
            {
                continue;
            }

            if (copy is null)
            {
                copy = new NodeDefinition[nodes.Length];
                nodes.CopyTo(copy);
            }

            copy[i] = normalized;
            anyNodeChanged = true;
        }

        if (copy is null)
        {
            changed = false;
            return flow;
        }

        changed = orderChanged || anyNodeChanged;
        return flow with { Nodes = WrapImmutable(copy) };
    }

    private static NodeDefinition NormalizeNode(NodeDefinition node, int normalization, out bool changed)
    {
        if (node is null)
        {
            changed = false;
            return null!;
        }

        var edges = node.Edges;
        var edgesChanged = false;
        ImmutableArray<EdgeDefinition> normalizedEdges;
        if (node.Kind is NodeKind.Branch or NodeKind.Fork)
        {
            if (edges.IsDefault)
            {
                normalizedEdges = [];
                edgesChanged = true;
            }
            else
            {
                normalizedEdges = edges;
            }
        }
        else if (node.Kind == NodeKind.Dispatch && normalization >= ServiceCompiler.OrderedJoinNormalizationVersion)
        {
            if (!edges.IsDefault
                && edges.Length == 5
                && edges[0]?.Kind == EdgeKind.Success
                && edges[1]?.Kind == EdgeKind.Failure
                && edges[2]?.Kind == EdgeKind.Cancelled
                && edges[3]?.Kind == EdgeKind.Superseded
                && edges[4]?.Kind == EdgeKind.ReviewRequired)
            {
                normalizedEdges = edges;
            }
            else
            {
                var filled = DispatchOutcomeDefaults.Fill(Items(edges)).ToArray();
                Array.Sort(filled, CompareEdges);
                normalizedEdges = WrapImmutable(filled);
                edgesChanged = true;
            }
        }
        else
        {
            normalizedEdges = NormalizeSorted(edges, CompareEdges, out edgesChanged);
        }

        var joinSources = node.JoinSources;
        var joinsChanged = false;
        ImmutableArray<string> normalizedJoins;
        if (normalization == 1)
        {
            normalizedJoins = NormalizeSorted(joinSources, CompareStrings, out joinsChanged);
        }
        else if (joinSources.IsDefault)
        {
            normalizedJoins = [];
            joinsChanged = true;
        }
        else
        {
            normalizedJoins = joinSources;
        }

        if (!edgesChanged && !joinsChanged)
        {
            changed = false;
            return node;
        }

        changed = true;
        return node with
        {
            Edges = normalizedEdges,
            JoinSources = normalizedJoins,
        };
    }

    private static void ValidatePools(Dictionary<string, PoolDefinition> pools, List<CompilerDiagnostic> errors)
    {
        foreach (var entry in pools)
        {
            var key = entry.Key;
            var pool = entry.Value;
            if (!IsPortableId(key))
            {
                Add(errors, "BF103", $"pools/{DisplayId(key)}", "A stable portable identifier is required.");
            }

            if (!IsDefinedOrdering(pool.Ordering) || pool.MinimumCapacity < 1 || pool.PerTenantConcurrency < 1 ||
                pool.Capacity < pool.MinimumCapacity || pool.MaximumCapacity < pool.Capacity)
            {
                Add(errors, "BF103", $"pools/{DisplayId(key)}", "The pool must specify a supported ordering and valid capacity bounds.");
            }

            if (pool.Tenant is { } selector)
            {
                var input = Items(selector.InputSchemas);
                Binding1(selector, "pools", DisplayId(key), "tenant", PlatformSchemas.Tenant, input.Length > 0 ? input[0] : string.Empty, errors);
            }

            if (pool.FairnessKey is not { } fairness)
            {
                continue;
            }

            var fairnessInput = Items(fairness.InputSchemas);
            Binding1(fairness, "pools", DisplayId(key), "fairnessKey", PlatformSchemas.FairnessKey, fairnessInput.Length > 0 ? fairnessInput[0] : string.Empty, errors);
        }
    }

    /// <summary>
    /// Jobs hold the launch permit while requesting their inline dependencies; a cycle can block every worker.
    /// </summary>
    private static void ValidateOperationOrder(IEnumerable<JobDefinition> jobs, List<CompilerDiagnostic> errors)
    {
        var edges = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        var incoming = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var job in jobs)
        {
            if (job.Dependency is not { } held || job.OperationDependencies.IsDefaultOrEmpty) continue;
            if (!edges.TryGetValue(held, out var destinations)) edges.Add(held, destinations = []);
            if (!incoming.ContainsKey(held)) incoming.Add(held, 0);
            AddOperationDependencyEdges(held, job.OperationDependencies, destinations, incoming);
        }

        var ready = new Queue<string>();
        foreach (var pair in incoming)
        {
            if (pair.Value == 0) ready.Enqueue(pair.Key);
        }

        int remaining = incoming.Count;
        while (ready.Count != 0)
        {
            --remaining;
            if (!edges.TryGetValue(ready.Dequeue(), out var destinations)) continue;
            EnqueueReleasedDestinations(destinations, incoming, ready);
        }

        if (remaining != 0)
            Add(errors, "BF127", "jobs", "Launch and operation dependencies must form an acyclic acquisition order.");
    }

    private static void AddOperationDependencyEdges(
        string held,
        ImmutableArray<string> operationDependencies,
        List<string> destinations,
        Dictionary<string, int> incoming)
    {
        foreach (var name in operationDependencies)
        {
            if (name is null || name == held) continue;
            destinations.Add(name);
            incoming.TryGetValue(name, out var count);
            incoming[name] = count + 1;
        }
    }

    private static void EnqueueReleasedDestinations(
        List<string> destinations,
        Dictionary<string, int> incoming,
        Queue<string> ready)
    {
        foreach (var name in destinations)
        {
            if (--incoming[name] == 0) ready.Enqueue(name);
        }
    }

    private static void ValidateJobs(
        Dictionary<VersionedKey, JobDefinition> jobs, Dictionary<string, PoolDefinition> pools, List<CompilerDiagnostic> errors)
    {
        if (HasAnyInlineOperationDependencies(jobs.Values))
            ValidateOperationOrder(jobs.Values, errors);

        foreach (var entry in jobs)
        {
            var key = entry.Key;
            var job = entry.Value;
            if (job.Pool is null || !pools.ContainsKey(job.Pool))
            {
                Add(errors, "BF104", $"jobs/{key.Name}:{key.Version}/pool", "The job must reference a declared pool.");
            }

            if (!IsPortableId(job.InputSchema))
            {
                Add(errors, "BF103", $"jobs/{key.Name}:{key.Version}/inputSchema", "A stable portable identifier is required.");
            }

            if (!IsPortableId(job.ResultSchema))
            {
                Add(errors, "BF103", $"jobs/{key.Name}:{key.Version}/resultSchema", "A stable portable identifier is required.");
            }

            if (!IsDefinedRecovery(job.Recovery) || job.ReceiptRetention is { Ticks: <= 0 })
            {
                Add(errors, "BF103", $"jobs/{key.Name}:{key.Version}", "The job recovery and receipt retention policy is invalid.");
            }

            if (job.StandaloneRetry is { } standalone && Retry.Error(standalone.MaxAttempts, standalone.Delay) is { } error)
            {
                Add(errors, "BF103", $"jobs/{key.Name}:{key.Version}/standaloneRetry", error);
            }

            if (job.Batch is { } batch && (!batch.IsValid || !IsPortableId(batch.KeySelector)))
            {
                Add(errors, "BF121", $"jobs/{key.Name}:{key.Version}/batch",
                    "Declare a portable key selector, 1–10000 items, 1 ms to 365 days, a positive payload size and 1–1000 attempts.");
            }

            if (!job.OperationDependencies.IsDefault && !AreValidOperationDependencies(job.OperationDependencies, job.Dependency))
            {
                Add(errors, "BF127", $"jobs/{key.Name}:{key.Version}/operationDependencies",
                    "Declare unique portable operation dependencies distinct from the launch dependency.");
            }

            if (job.Dependency is not null && !IsPortableId(job.Dependency))
            {
                Add(errors, "BF103", $"jobs/{key.Name}:{key.Version}/dependency", "A stable portable identifier is required.");
            }

            if (!IsValidBinding1(job.Handler, job.ResultSchema, job.InputSchema))
            {
                BindingSlow(job.Handler, $"jobs/{key.Name}:{key.Version}/handler", job.ResultSchema, errors, job.InputSchema);
            }
        }
    }

    private static bool HasAnyInlineOperationDependencies(Dictionary<VersionedKey, JobDefinition>.ValueCollection jobs)
    {
        foreach (var job in jobs)
        {
            if (job.Dependency is not null && !job.OperationDependencies.IsDefaultOrEmpty)
            {
                return true;
            }
        }

        return false;
    }

    private static bool AreValidOperationDependencies(ImmutableArray<string> names, string? launchDependency)
    {
        if (names.IsEmpty)
        {
            return false;
        }

        for (var i = 0; i < names.Length; i++)
        {
            var name = names[i];
            if (!IsPortableId(name) || name == launchDependency)
            {
                return false;
            }
        }

        return !HasDuplicateStrings(names);
    }

    private static void ValidateSchedules(
        ImmutableArray<ScheduleDefinition> schedules,
        Dictionary<VersionedKey, JobDefinition> jobs,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        List<CompilerDiagnostic> errors)
    {
        foreach (var schedule in schedules)
        {
            if (schedule is null)
            {
                continue;
            }

            if (!IsPortableId(schedule.Key))
            {
                Add(errors, "BF103", $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}", "A stable portable identifier is required.");
            }

            if (!ScheduleOccurrenceCalculator.IsValid(schedule))
            {
                Add(errors, "BF103", $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}", "A schedule requires a valid generation, cadence, time zone and missed-fire policy.");
            }

            if (schedule.Target == ScheduleTargetKind.Workflow)
            {
                ValidateWorkflowScheduleTarget(schedule, workflows, errors);
                continue;
            }

            if (!PortablePlatform.IsDefined(schedule.Target))
            {
                Add(errors, "BF103", $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}", "A schedule targets a job or a workflow.");
                continue;
            }

            if (schedule.Job is null || !jobs.TryGetValue(schedule.Job, out var job))
            {
                Add(errors, "BF104", $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}/job", "The schedule's versioned job was not declared.");
            }
            else if (job.Batch is not null)
            {
                Add(errors, "BF121", $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}/job", "A batch job accepts independent producer submissions only.");
            }
            else if (!IsValidBinding1(schedule.Input, job.InputSchema, PlatformSchemas.Occurrence))
            {
                BindingSlow(schedule.Input, $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}/input", job.InputSchema, errors, PlatformSchemas.Occurrence);
            }
        }
    }

    private static void ValidateWorkflowScheduleTarget(
        ScheduleDefinition schedule,
        Dictionary<VersionedKey, WorkflowDefinition> workflows,
        List<CompilerDiagnostic> errors)
    {
        var at = $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}";
        if (schedule.Job is null || !workflows.TryGetValue(schedule.Job, out var workflow))
        {
            Add(errors, "BF112", $"{at}/workflow", "The schedule's workflow is not included in this service.");
        }
        else if (!IsValidBinding1(schedule.Input, workflow.StateSchema, PlatformSchemas.Occurrence))
        {
            Add(errors, "BF112", $"{at}/input",
                "The schedule's input projection must map the occurrence to the workflow's state schema.");
        }
    }

    private static bool IsValidBinding1(BindingReference? binding, string output, string input0)
    {
        if (binding is null || !IsPortableId(binding.Id) || !IsPortableId(binding.OutputSchema))
        {
            return false;
        }

        var schemas = Items(binding.InputSchemas);
        return schemas.Length == 1
            && IsPortableId(schemas[0])
            && StringComparer.Ordinal.Equals(binding.OutputSchema, output)
            && StringComparer.Ordinal.Equals(schemas[0], input0);
    }

    private static bool IsValidBinding2(BindingReference? binding, string output, string input0, string input1)
    {
        if (binding is null || !IsPortableId(binding.Id) || !IsPortableId(binding.OutputSchema))
        {
            return false;
        }

        var schemas = Items(binding.InputSchemas);
        return schemas.Length == 2
            && IsPortableId(schemas[0])
            && IsPortableId(schemas[1])
            && StringComparer.Ordinal.Equals(binding.OutputSchema, output)
            && StringComparer.Ordinal.Equals(schemas[0], input0)
            && StringComparer.Ordinal.Equals(schemas[1], input1);
    }

    private static void Binding1(
        BindingReference? binding,
        string prefix,
        string key,
        string leaf,
        string output,
        string input0,
        List<CompilerDiagnostic> errors)
    {
        if (!IsValidBinding1(binding, output, input0))
        {
            BindingSlow(binding, $"{prefix}/{key}/{leaf}", output, errors, input0);
        }
    }

    private static void BindingSlow(BindingReference? binding, string path, string output, List<CompilerDiagnostic> errors, params string[] inputs)
    {
        if (binding is null)
        {
            Add(errors, "BF104", path, "The named binding is missing.");
            return;
        }

        RequireId(binding.Id, $"{path}/id", errors);
        RequireId(binding.OutputSchema, $"{path}/outputSchema", errors);
        ValidateIds(Items(binding.InputSchemas), $"{path}/inputSchemas", errors, requireUnique: false);
        var actualInputs = Items(binding.InputSchemas);
        if (!StringComparer.Ordinal.Equals(binding.OutputSchema, output) || !InputsMatch(actualInputs, inputs))
        {
            Add(errors, "BF105", path, "The binding's input and output schemas do not match the transition contract.");
        }
    }

    private static bool InputsMatch(ImmutableArray<string> actualInputs, string[] expectedInputs)
    {
        if (actualInputs.Length != expectedInputs.Length)
        {
            return false;
        }

        for (var i = 0; i < expectedInputs.Length; i++)
        {
            if (!StringComparer.Ordinal.Equals(actualInputs[i], expectedInputs[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateBindingIds(ServiceDefinition graph, List<CompilerDiagnostic> errors)
    {
        var coordinatorSeen = new Dictionary<string, BindingReference>(StringComparer.Ordinal);
        HashSet<string>? coordinatorReported = null;
        foreach (var flow in graph.Workflows)
        {
            if (flow is null)
            {
                continue;
            }

            foreach (var node in Items(flow.Nodes))
            {
                CheckCoordinatorNodeSignatures(node, coordinatorSeen, ref coordinatorReported, errors);
            }
        }

        var dispatcherSeen = new Dictionary<string, BindingReference>(StringComparer.Ordinal);
        HashSet<string>? dispatcherReported = null;
        foreach (var pool in graph.Pools)
        {
            if (pool is null)
            {
                continue;
            }

            CheckSignature(dispatcherSeen, ref dispatcherReported, pool.Tenant, "dispatcher", errors);
            CheckSignature(dispatcherSeen, ref dispatcherReported, pool.FairnessKey, "dispatcher", errors);
        }

        foreach (var schedule in graph.Schedules)
        {
            if (schedule is null)
            {
                continue;
            }

            CheckSignature(dispatcherSeen, ref dispatcherReported, schedule.Input, "dispatcher", errors);
        }
    }

    private static void CheckCoordinatorNodeSignatures(
        NodeDefinition? node,
        Dictionary<string, BindingReference> coordinatorSeen,
        ref HashSet<string>? coordinatorReported,
        List<CompilerDiagnostic> errors)
    {
        if (node is null)
        {
            return;
        }

        CheckSignature(coordinatorSeen, ref coordinatorReported, node.Function, "coordinator", errors);
        if (node.Dispatch is { } dispatch)
        {
            CheckSignature(coordinatorSeen, ref coordinatorReported, dispatch.Request, "coordinator", errors);
            CheckSignature(coordinatorSeen, ref coordinatorReported, dispatch.Operation, "coordinator", errors);
            CheckSignature(coordinatorSeen, ref coordinatorReported, dispatch.Deadline, "coordinator", errors);
        }

        if (node.Subworkflow is { } subworkflow)
        {
            CheckSignature(coordinatorSeen, ref coordinatorReported, subworkflow.Input, "coordinator", errors);
            CheckSignature(coordinatorSeen, ref coordinatorReported, subworkflow.Completion, "coordinator", errors);
        }

        CheckSignature(coordinatorSeen, ref coordinatorReported, node.Compensation?.Function, "coordinator", errors);
        CheckSignature(coordinatorSeen, ref coordinatorReported, node.Emit?.Projection, "coordinator", errors);
        foreach (var edge in Items(node.Edges))
        {
            CheckSignature(coordinatorSeen, ref coordinatorReported, edge?.Function, "coordinator", errors);
        }
    }

    private static void CheckSignature(
        Dictionary<string, BindingReference> seen,
        ref HashSet<string>? reported,
        BindingReference? binding,
        string role,
        List<CompilerDiagnostic> errors)
    {
        if (binding is null || !IsPortableId(binding.Id))
        {
            return;
        }

        if (!seen.TryGetValue(binding.Id, out var first))
        {
            seen.Add(binding.Id, binding);
            return;
        }

        if (!SameSignature(binding, first) && (reported ??= new HashSet<string>(StringComparer.Ordinal)).Add(binding.Id))
        {
            Add(errors, "BF105", $"bindings/{role}/{binding.Id}", "A repeated binding id must retain the same schema signature in this role.");
        }
    }

    internal static bool SameSignature(BindingReference left, BindingReference right)
    {
        if (!StringComparer.Ordinal.Equals(left.OutputSchema, right.OutputSchema))
        {
            return false;
        }

        var a = Items(left.InputSchemas);
        var b = Items(right.InputSchemas);
        if (a.Length != b.Length)
        {
            return false;
        }

        for (var i = 0; i < a.Length; i++)
        {
            if (!StringComparer.Ordinal.Equals(a[i], b[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> values) => values.IsDefault ? [] : values;

    private static Dictionary<TKey, T> Index<T, TKey>(
        ImmutableArray<T> items,
        Func<T, TKey> key,
        string path,
        List<CompilerDiagnostic> errors)
        where T : class
        where TKey : notnull
    {
        var source = Items(items);
        var result = new Dictionary<TKey, T>(source.Length);
        for (var i = 0; i < source.Length; i++)
        {
            var item = source[i];
            if (item is null || key(item) is not { } id)
            {
                Add(errors, "BF103", path, "A declaration requires a non-null key.");
            }
            else if (result.ContainsKey(id))
            {
                Add(errors, "BF101", $"{path}/{DiagnosticKey(id)}", "Duplicate declaration key.");
            }
            else
            {
                result.Add(id, item);
            }
        }

        return result;
    }

    private static Dictionary<string, T> IndexByString<T>(
        ImmutableArray<T> items,
        Func<T, string> key,
        string prefix,
        string middle,
        string suffix,
        List<CompilerDiagnostic> errors)
        where T : class
    {
        var source = Items(items);
        var result = new Dictionary<string, T>(source.Length, StringComparer.Ordinal);
        for (var i = 0; i < source.Length; i++)
        {
            var item = source[i];
            if (item is null || key(item) is not { } id)
            {
                Add(errors, "BF103", FormatSubPath(prefix, middle, suffix), "A declaration requires a non-null key.");
            }
            else if (result.ContainsKey(id))
            {
                Add(errors, "BF101", $"{FormatSubPath(prefix, middle, suffix)}/{DisplayId(id)}", "Duplicate declaration key.");
            }
            else
            {
                result.Add(id, item);
            }
        }

        return result;
    }

    private static string FormatSubPath(string prefix, string middle, string suffix) =>
        string.IsNullOrEmpty(suffix) ? $"{prefix}/{middle}" : $"{prefix}/{middle}/{suffix}";

    private static void ValidateRoleCapabilities(ImmutableArray<string> ids, ServiceRole role, List<CompilerDiagnostic> errors)
    {
        var hasDuplicate = false;
        for (var i = 0; i < ids.Length; i++)
        {
            if (!IsPortableId(ids[i]))
            {
                Add(errors, "BF103", $"roles/{role}/capabilities", "A stable portable identifier is required.");
            }
        }

        if (ids.Length > 1)
        {
            hasDuplicate = HasDuplicateStrings(ids);
        }

        if (hasDuplicate)
        {
            Add(errors, "BF101", $"roles/{role}/capabilities", "Duplicate identifier.");
        }
    }

    private static void ValidateIds(ImmutableArray<string> ids, string path, List<CompilerDiagnostic> errors, bool requireUnique = true)
    {
        for (var i = 0; i < ids.Length; i++)
        {
            RequireId(ids[i], path, errors);
        }

        if (requireUnique && ids.Length > 1 && HasDuplicateStrings(ids))
        {
            Add(errors, "BF101", path, "Duplicate identifier.");
        }
    }

    private static bool HasDuplicateStrings(ImmutableArray<string> ids)
    {
        if (ids.Length <= 8)
        {
            return HasDuplicateStringsSmall(ids);
        }

        var seen = CreateStringHashSet(ids.Length);
        for (var i = 0; i < ids.Length; i++)
        {
            if (!seen.Add(ids[i]))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasDuplicateStringsSmall(ImmutableArray<string> ids)
    {
        for (var i = 0; i < ids.Length; i++)
        {
            for (var j = i + 1; j < ids.Length; j++)
            {
                if (StringComparer.Ordinal.Equals(ids[i], ids[j]))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool ContainsString(ImmutableArray<string> items, string target)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (StringComparer.Ordinal.Equals(items[i], target))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsLowerHexSha256(string? digest)
    {
        if (digest is not { Length: 64 })
        {
            return false;
        }

        for (var i = 0; i < 64; i++)
        {
            var ch = digest[i];
            if (ch is not (>= '0' and <= '9' or >= 'a' and <= 'f'))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsDefinedRole(ServiceRole role) => (uint)role <= (uint)ServiceRole.Worker;

    private static bool IsDefinedOrdering(PoolOrdering ordering) => (uint)ordering <= (uint)PoolOrdering.PoolWidePriority;

    private static bool IsDefinedRecovery(JobRecovery recovery) => (uint)recovery <= (uint)JobRecovery.Idempotent;

    private static bool IsDefinedNodeKind(NodeKind kind) => (uint)kind <= (uint)NodeKind.Signal;

    private static bool IsDefinedEdgeKind(EdgeKind kind) => (uint)kind <= (uint)EdgeKind.TimedOut;

    internal static string DisplayId(string? id) => id is not null && IsPortableId(id) ? id : "<invalid>";

    private static string DiagnosticKey<TKey>(TKey id) => id switch
    {
        string text => DisplayId(text),
        VersionedKey version => $"{version.Name}:{version.Version}",
        ValueTuple<string, long> schedule => $"{DisplayId(schedule.Item1)}:{schedule.Item2}",
        ServiceRole role => role.ToString(),
        _ => "<invalid>",
    };

    private static bool IsPortableId(string? id)
    {
        if (id is not { Length: > 0 and <= 128 } || !PortablePlatform.IsAsciiLetterOrDigit(id[0]))
        {
            return false;
        }

        for (var i = 1; i < id.Length; i++)
        {
            var ch = id[i];
            if (!PortablePlatform.IsAsciiLetterOrDigit(ch) && ch is not ('.' or '_' or ':' or '-'))
            {
                return false;
            }
        }

        return true;
    }

    private static void RequireId(string? id, string path, List<CompilerDiagnostic> errors)
    {
        if (!IsPortableId(id))
        {
            Add(errors, "BF103", path, "A stable portable identifier is required.");
        }
    }

    private static void Add(List<CompilerDiagnostic> errors, string code, string path, string message) => errors.Add(new(code, path, message));
}
