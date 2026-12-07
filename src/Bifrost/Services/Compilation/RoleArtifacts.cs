// =============================================================================
// <copyright file="RoleArtifacts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

/// <summary>Serializes individual role contracts without exposing the service graph to a host.</summary>
public static class RoleArtifacts
{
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
        if (catalog!.NormalizationVersion is not (1 or 2) || catalog.Jobs.IsDefault)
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
        return BuildRequirements(manifest.Header, manifest.Bindings, manifest.Workflows.Select(workflow => workflow.StateSchema)
            .Concat(manifest.Jobs.SelectMany(job => new[] { job.InputSchema, job.ResultSchema })), []);
    }

    /// <summary>Discovers dispatcher requirements from its role artifact.</summary>
    public static RoleRequirements Requirements(DispatcherManifest manifest)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        var resources = manifest.Pools.Select(pool => new LogicalResource(LogicalResourceKind.Pool, pool.Key))
            .Concat(manifest.Schedules.Select(schedule => new LogicalResource(LogicalResourceKind.Schedule, schedule.Key)))
            .Concat(manifest.Jobs.Select(job => job.Dependency).OfType<string>()
                .Select(dependency => new LogicalResource(LogicalResourceKind.Dependency, dependency)));
        return BuildRequirements(manifest.Header, manifest.Bindings, manifest.Jobs.Select(job => job.InputSchema), resources);
    }

    /// <summary>Discovers worker requirements from its role artifact.</summary>
    public static RoleRequirements Requirements(WorkerManifest manifest)
    {
        PortablePlatform.ThrowIfNull(manifest, nameof(manifest));
        return BuildRequirements(manifest.Header, manifest.Jobs.Select(job => job.Handler),
            manifest.Jobs.SelectMany(job => new[] { job.InputSchema, job.ResultSchema }), []);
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
        return new WorkflowTransitionTable(manifest.Workflows.Single(definition => definition.Key == workflow));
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

    internal static bool SupportsHeader(RoleManifestHeader header) =>
        header.FormatVersion == header.RoleSchemaVersion &&
        (header.FormatVersion == 1 || (header.FormatVersion == 2 && header.Role == ServiceRole.Coordinator &&
            !header.RequiredCapabilities.IsDefault && header.RequiredCapabilities.Contains(TerminalEmission.Capability, StringComparer.Ordinal)));

    internal static bool SupportsCoordinator(CoordinatorManifest manifest)
    {
        if (manifest.Workflows.IsDefault || manifest.Bindings.IsDefault || manifest.Workflows.Any(flow => flow is null || flow.Nodes.IsDefault))
        {
            return false;
        }

        bool emits = false;
        foreach (var flow in manifest.Workflows)
        {
            foreach (var node in flow.Nodes)
            {
                if (node?.Emit is not { } emission)
                {
                    continue;
                }

                emits = true;
                var projection = emission.Projection;
                if (node.Kind != NodeKind.End || emission.MessageVersion <= 0 || projection is null || projection.InputSchemas.IsDefault ||
                    !projection.InputSchemas.SequenceEqual(new[] { flow.StateSchema, TerminalEmission.ReceiptSchema }, StringComparer.Ordinal) ||
                    !manifest.Bindings.Any(binding => binding.Id == projection.Id && binding.OutputSchema == projection.OutputSchema &&
                        !binding.InputSchemas.IsDefault && binding.InputSchemas.SequenceEqual(projection.InputSchemas, StringComparer.Ordinal)))
                {
                    return false;
                }
            }
        }

        return emits == (manifest.Header.RoleSchemaVersion == 2);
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
        var keys = new HashSet<VersionedKey>(graph.Workflows.SelectMany(workflow => workflow.Nodes)
            .Select(node => node.Dispatch?.Job)
            .OfType<VersionedKey>());
        return new(
            Header(graph, digest, ServiceRole.Coordinator),
            graph.Workflows,
            [.. graph.Jobs.Where(job => keys.Contains(job.Key)).Select(job => new CoordinatorJobContract(job.Key, job.InputSchema, job.ResultSchema))],
            Unique(graph.Workflows.SelectMany(workflow => workflow.Nodes).SelectMany(CoordinatorBindings)));
    }

    internal static DispatcherManifest Dispatcher(ServiceDefinition graph, string digest) => new(
        Header(graph, digest, ServiceRole.Dispatcher),
        graph.Pools,
        [.. graph.Jobs.Select(job => new DispatchJobContract(job.Key, job.Pool, job.InputSchema, job.Recovery, job.Dependency, job.ReceiptRetention)
            { StandaloneRetry = job.StandaloneRetry })],
        graph.Schedules,
        Unique(graph.Pools.SelectMany(pool => new[] { pool.Tenant, pool.FairnessKey })
            .Concat(graph.Schedules.Select(schedule => schedule.Input)).OfType<BindingReference>()));

    internal static WorkerManifest Worker(ServiceDefinition graph, string digest) => new(
        Header(graph, digest, ServiceRole.Worker),
        [.. graph.Jobs.Select(job => new WorkerJobContract(job.Key, job.InputSchema, job.ResultSchema, job.Handler!))]);

    internal static IEnumerable<BindingReference> CoordinatorBindings(NodeDefinition node)
    {
        BindingReference?[] bindings =
        [
            node.Function, node.Dispatch?.Request, node.Dispatch?.Operation, node.Dispatch?.Deadline,
            node.Subworkflow?.Input, node.Subworkflow?.Completion, node.Compensation?.Function, node.Emit?.Projection,
        ];
        return bindings.Concat(node.Edges.Select(edge => edge.Function))
            .OfType<BindingReference>();
    }

    private static RoleRequirements BuildRequirements(
        RoleManifestHeader header,
        IEnumerable<BindingReference> bindings,
        IEnumerable<string> schemas,
        IEnumerable<LogicalResource> resources)
    {
        var namedBindings = Unique(bindings);
        return new(
            header,
            namedBindings,
            [.. schemas.Concat(namedBindings.SelectMany(binding => binding.InputSchemas.Append(binding.OutputSchema)))
                .Distinct(StringComparer.Ordinal).OrderBy(static item => item, StringComparer.Ordinal)],
            [.. resources.Distinct().OrderBy(resource => resource.Kind).ThenBy(resource => resource.Name, StringComparer.Ordinal)]);
    }

    private static ImmutableArray<BindingReference> Unique(IEnumerable<BindingReference> bindings) =>
        [.. bindings.GroupBy(binding => binding.Id, StringComparer.Ordinal).Select(group => group.First()).OrderBy(binding => binding.Id, StringComparer.Ordinal)];

    private static RoleManifestHeader Header(ServiceDefinition graph, string digest, ServiceRole role)
    {
        var contract = graph.RoleContracts.FirstOrDefault(contract => contract.Role == role);
        var schema = contract?.SchemaVersion ?? ServiceCompiler.FormatVersion;
        return new(schema, schema, role,
            graph.ServiceKey, digest,
            [.. graph.RequiredCapabilities.Concat(contract?.RequiredCapabilities ?? []).Distinct(StringComparer.Ordinal).OrderBy(static item => item, StringComparer.Ordinal)],
            graph.Imports);
    }
}
