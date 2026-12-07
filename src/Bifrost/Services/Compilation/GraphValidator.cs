// =============================================================================
// <copyright file="GraphValidator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel.Scheduling;
#else
using Strategos.Services.Scheduling;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

internal static partial class GraphValidator
{
    internal static ServiceDefinition Normalize(ServiceDefinition graph) => graph with
    {
        NormalizationVersion = graph.NormalizationVersion is null or 1 ? null : graph.NormalizationVersion,
        Pools = [.. Items(graph.Pools).OrderBy(pool => pool?.Key, StringComparer.Ordinal)],
        Jobs = [.. Items(graph.Jobs).OrderBy(job => job?.Key?.Name, StringComparer.Ordinal).ThenBy(job => job?.Key?.Version)],
        Workflows = [.. Items(graph.Workflows).OrderBy(flow => flow?.Key?.Name, StringComparer.Ordinal).ThenBy(flow => flow?.Key?.Version)
            .Select(flow => NormalizeWorkflow(flow, graph.NormalizationVersion ?? 1))],
        Schedules = [.. Items(graph.Schedules).OrderBy(schedule => schedule?.Key, StringComparer.Ordinal).ThenBy(schedule => schedule?.Generation)
            .Select(schedule => schedule is { TimeZone: null } ? schedule with { TimeZone = "UTC" } : schedule)],
        RequiredCapabilities = [.. Items(graph.RequiredCapabilities).OrderBy(static item => item, StringComparer.Ordinal)],
        RoleContracts = [.. Items(graph.RoleContracts).OrderBy(role => role?.Role).ThenBy(role => role?.SchemaVersion)
            .Select(role => role is null ? role! : role with
            {
                RequiredCapabilities = [.. Items(role.RequiredCapabilities).OrderBy(static item => item, StringComparer.Ordinal)],
            })],
        Imports = [.. Items(graph.Imports).OrderBy(import => import?.Key?.Name, StringComparer.Ordinal).ThenBy(import => import?.Key?.Version)],
    };

    internal static void Validate(ServiceDefinition graph, List<CompilerDiagnostic> errors)
    {
        bool emits = graph.Workflows.OfType<WorkflowDefinition>().Any(flow => flow.Nodes.Any(node => node?.Emit is not null));
        if (graph.FormatVersion != (emits ? 2 : 1))
        {
            Add(errors, "BF102", "formatVersion", "Unsupported service graph format version.");
        }

        if (graph.NormalizationVersion is not (null or ServiceCompiler.CurrentNormalizationVersion))
        {
            Add(errors, "BF102", "normalizationVersion", "Unsupported service graph normalization version.");
        }

        RequireId(graph.ServiceKey, "serviceKey", errors);
        var pools = Index(graph.Pools, pool => pool.Key, "pools", errors);
        var jobs = Index(graph.Jobs, job => job.Key, "jobs", errors);
        var workflows = Index(graph.Workflows, flow => flow.Key, "workflows", errors);
        _ = Index(graph.Schedules, schedule => (schedule.Key, schedule.Generation), "schedules", errors);
        _ = Index(graph.RoleContracts, contract => contract.Role, "roles", errors);
        _ = Index(graph.Imports, reference => reference.Key, "imports", errors);
        ValidateIds(graph.RequiredCapabilities, "capabilities", errors);

        if (emits && (graph.RequiredCapabilities.Contains(TerminalEmission.Capability) || graph.RoleContracts.OfType<RoleContractDefinition>().Any(role =>
            role.Role != ServiceRole.Coordinator && role.RequiredCapabilities.Contains(TerminalEmission.Capability))))
        {
            Add(errors, "BF102", "capabilities", "The terminal capability belongs to an emitting coordinator.");
        }

        if (emits && !graph.RoleContracts.OfType<RoleContractDefinition>().Any(role => role.Role == ServiceRole.Coordinator &&
            role.RequiredCapabilities.Contains(TerminalEmission.Capability, StringComparer.Ordinal)))
        {
            Add(errors, "BF102", "roles/Coordinator", "An emitting graph requires the PostgreSQL terminal emission capability.");
        }

        foreach (var role in graph.RoleContracts.OfType<RoleContractDefinition>())
        {
            var path = $"roles/{role.Role}";
            if (!PortablePlatform.IsDefined(role.Role) || role.SchemaVersion != (emits && role.Role == ServiceRole.Coordinator ? 2 : 1))
            {
                Add(errors, "BF102", path, "Unsupported role or role schema version.");
            }

            ValidateIds(role.RequiredCapabilities, $"{path}/capabilities", errors);
        }

        foreach (var import in graph.Imports.OfType<ModuleReference>())
        {
            if (import.Digest is not { Length: 64 } || import.Digest.Any(character => character is not (>= '0' and <= '9' or >= 'a' and <= 'f')))
            {
                Add(errors, "BF110", $"imports/{import.Key?.Name}", "A module digest must be a lowercase SHA-256 value.");
            }
        }

        ValidatePools(pools, errors);
        ValidateJobs(jobs, pools, errors);
        ValidateSchedules(graph.Schedules, jobs, errors);

        foreach (var flow in workflows.Values)
        {
            ValidateWorkflow(flow, jobs, workflows, errors);
        }

        ValidateWorkflowCallCycles(workflows, errors);
        ValidateBindingIds(graph, errors);
    }

    private static WorkflowDefinition NormalizeWorkflow(WorkflowDefinition flow, int normalization) => flow is null ? flow! : flow with
    {
        Nodes = [.. Items(flow.Nodes).OrderBy(node => node?.Key, StringComparer.Ordinal).Select(node => node is null ? node! : node with
        {
            Edges = node.Kind is NodeKind.Branch or NodeKind.Fork
                ? Items(node.Edges)
                : [.. (node.Kind == NodeKind.Dispatch && normalization == ServiceCompiler.CurrentNormalizationVersion
                    ? DispatchOutcomeDefaults.Fill(Items(node.Edges)) : Items(node.Edges))
                    .OrderBy(edge => edge?.Kind).ThenBy(edge => edge?.Label, StringComparer.Ordinal)],
            JoinSources = normalization == 1 ? [.. Items(node.JoinSources).OrderBy(static item => item, StringComparer.Ordinal)] : Items(node.JoinSources),
        })],
    };

    private static void ValidatePools(Dictionary<string, PoolDefinition> pools, List<CompilerDiagnostic> errors)
    {
        foreach (var entry in pools)
        {
            var key = entry.Key;
            var pool = entry.Value;
            var path = $"pools/{DisplayId(key)}";
            RequireId(key, path, errors);
            if (!PortablePlatform.IsDefined(pool.Ordering) || pool.MinimumCapacity < 1 || pool.PerTenantConcurrency < 1 ||
                pool.Capacity < pool.MinimumCapacity || pool.MaximumCapacity < pool.Capacity)
            {
                Add(errors, "BF103", path, "The pool must specify a supported ordering and valid capacity bounds.");
            }

            if (pool.Tenant is { } selector)
            {
                Binding(selector, $"{path}/tenant", PlatformSchemas.Tenant, errors, Items(selector.InputSchemas).Length > 0 ? selector.InputSchemas[0] : "");
            }

            if (pool.FairnessKey is { } fairness)
            {
                Binding(fairness, $"{path}/fairnessKey", PlatformSchemas.FairnessKey, errors, Items(fairness.InputSchemas).Length > 0 ? fairness.InputSchemas[0] : "");
            }
        }
    }

    private static void ValidateJobs(
        Dictionary<VersionedKey, JobDefinition> jobs, Dictionary<string, PoolDefinition> pools, List<CompilerDiagnostic> errors)
    {
        foreach (var entry in jobs)
        {
            var key = entry.Key;
            var job = entry.Value;
            var path = $"jobs/{key.Name}:{key.Version}";
            if (job.Pool is null || !pools.ContainsKey(job.Pool))
            {
                Add(errors, "BF104", $"{path}/pool", "The job must reference a declared pool.");
            }

            RequireId(job.InputSchema, $"{path}/inputSchema", errors);
            RequireId(job.ResultSchema, $"{path}/resultSchema", errors);
            if (!PortablePlatform.IsDefined(job.Recovery) || job.ReceiptRetention is { Ticks: <= 0 })
            {
                Add(errors, "BF103", path, "The job recovery and receipt retention policy is invalid.");
            }

            if (job.StandaloneRetry is { MaxAttempts: <= 0 } or { Delay.Ticks: < 0 })
            {
                Add(errors, "BF103", $"{path}/standaloneRetry", "Standalone attempts require a positive limit and nonnegative delay.");
            }

            if (job.Dependency is not null)
            {
                RequireId(job.Dependency, $"{path}/dependency", errors);
            }

            Binding(job.Handler, $"{path}/handler", job.ResultSchema, errors, job.InputSchema);
        }
    }

    private static void ValidateSchedules(ImmutableArray<ScheduleDefinition> schedules,
        Dictionary<VersionedKey, JobDefinition> jobs, List<CompilerDiagnostic> errors)
    {
        foreach (var schedule in schedules.OfType<ScheduleDefinition>())
        {
            var path = $"schedules/{DisplayId(schedule.Key)}:{schedule.Generation}";
            RequireId(schedule.Key, path, errors);
            if (!ScheduleOccurrenceCalculator.IsValid(schedule))
            {
                Add(errors, "BF103", path, "A schedule requires a valid generation, cadence, time zone and missed-fire policy.");
            }

            if (schedule.Job is null || !jobs.TryGetValue(schedule.Job, out var job))
            {
                Add(errors, "BF104", $"{path}/job", "The schedule's versioned job was not declared.");
            }
            else
            {
                Binding(schedule.Input, $"{path}/input", job.InputSchema, errors, PlatformSchemas.Occurrence);
            }
        }
    }

    private static void Binding(BindingReference? binding, string path, string output, List<CompilerDiagnostic> errors, params string[] inputs)
    {
        if (binding is null)
        {
            Add(errors, "BF104", path, "The named binding is missing.");
            return;
        }

        RequireId(binding.Id, $"{path}/id", errors);
        RequireId(binding.OutputSchema, $"{path}/outputSchema", errors);
        ValidateIds(Items(binding.InputSchemas), $"{path}/inputSchemas", errors, requireUnique: false);
        if (!StringComparer.Ordinal.Equals(binding.OutputSchema, output) ||
            !Items(binding.InputSchemas).SequenceEqual(inputs, StringComparer.Ordinal))
        {
            Add(errors, "BF105", path, "The binding's input and output schemas do not match the transition contract.");
        }
    }

    private static void ValidateBindingIds(ServiceDefinition graph, List<CompilerDiagnostic> errors)
    {
        var coordinator = graph.Workflows.OfType<WorkflowDefinition>().SelectMany(flow => flow.Nodes)
            .OfType<NodeDefinition>().SelectMany(node => RoleArtifacts.CoordinatorBindings(node with
            {
                Edges = [.. node.Edges.OfType<EdgeDefinition>()],
            }));
        var dispatcher = graph.Pools.OfType<PoolDefinition>().SelectMany(pool => new[] { pool.Tenant, pool.FairnessKey })
            .Concat(graph.Schedules.OfType<ScheduleDefinition>().Select(schedule => schedule.Input)).OfType<BindingReference>();
        CheckSignatures(coordinator, "coordinator", errors);
        CheckSignatures(dispatcher, "dispatcher", errors);
    }

    private static void CheckSignatures(IEnumerable<BindingReference> bindings, string role, List<CompilerDiagnostic> errors)
    {
        foreach (var group in bindings.Where(binding => IsPortableId(binding.Id)).GroupBy(binding => binding.Id, StringComparer.Ordinal))
        {
            var first = group.First();
            if (group.Skip(1).Any(binding => !SameSignature(binding, first)))
            {
                Add(errors, "BF105", $"bindings/{role}/{group.Key}", "A repeated binding id must retain the same schema signature in this role.");
            }
        }
    }

    internal static bool SameSignature(BindingReference left, BindingReference right) =>
        StringComparer.Ordinal.Equals(left.OutputSchema, right.OutputSchema) &&
        Items(left.InputSchemas).SequenceEqual(Items(right.InputSchemas), StringComparer.Ordinal);

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> values) => values.IsDefault ? [] : values;

    private static Dictionary<TKey, T> Index<T, TKey>(
        ImmutableArray<T> items, Func<T, TKey> key, string path, List<CompilerDiagnostic> errors)
        where T : class
        where TKey : notnull
    {
        var result = new Dictionary<TKey, T>();
        foreach (var item in Items(items))
        {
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

    private static void ValidateIds(ImmutableArray<string> ids, string path, List<CompilerDiagnostic> errors, bool requireUnique = true)
    {
        foreach (var id in ids)
        {
            RequireId(id, path, errors);
        }

        if (requireUnique && ids.Distinct(StringComparer.Ordinal).Count() != ids.Length)
        {
            Add(errors, "BF101", path, "Duplicate identifier.");
        }
    }

    internal static string DisplayId(string? id) => IsPortableId(id) ? id! : "<invalid>";

    private static string DiagnosticKey<TKey>(TKey id) => id switch
    {
        string text => DisplayId(text),
        VersionedKey version => $"{version.Name}:{version.Version}",
        ValueTuple<string, long> schedule => $"{DisplayId(schedule.Item1)}:{schedule.Item2}",
        ServiceRole role => role.ToString(),
        _ => "<invalid>",
    };

    private static bool IsPortableId(string? id) =>
        id is { Length: > 0 and <= 128 } && PortablePlatform.IsAsciiLetterOrDigit(id[0]) &&
        id.All(character => PortablePlatform.IsAsciiLetterOrDigit(character) || character is '.' or '_' or ':' or '-');

    private static void RequireId(string? id, string path, List<CompilerDiagnostic> errors)
    {
        if (!IsPortableId(id))
        {
            Add(errors, "BF103", path, "A stable portable identifier is required.");
        }
    }

    private static void Add(List<CompilerDiagnostic> errors, string code, string path, string message) => errors.Add(new(code, path, message));
}
