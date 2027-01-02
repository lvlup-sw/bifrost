// =============================================================================
// <copyright file="WorkflowTarget.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Buffers;
using Bifrost.Contracts.Generated;
using Bifrost.Discovery;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Schema.Tool;

[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
internal sealed record WorkflowRegistration(string Tenant, string DeploymentId, HandlerDiscoveryManifestV1 Discovery,
    IReadOnlyDictionary<string, int[]> Readers, IReadOnlyDictionary<string, string> WorkerBindings);

internal sealed record DispatchTarget(string Name, int Version, string Schema, string Pool, bool Portable);

internal sealed record WaitTarget(string Kind, string? Signal, string? Schema, string? Grant, TimeSpan? Timeout);

internal sealed record SignalTarget(string Name, string Schema);

internal sealed record WorkflowPosition(string Tenant, string DeploymentId, string Digest, string Name, int Version,
    string StateSchema, int[] ReaderVersions, string[] Steps, SignalTarget[] Signals, string[] Pools, string[] Handlers,
    IReadOnlyDictionary<string, DispatchTarget> Dispatches, IReadOnlyDictionary<string, WaitTarget> Waits,
    string? Problem);

/// <summary>Compiles exported data only. The source application and handler assemblies are never loaded.</summary>
[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
internal sealed record WorkflowTarget(Guid Candidate, string Target, WorkflowRegistration[] Registrations, WorkflowPosition[] Workflows)
{
    internal string Hash() => Utf8Sha256.HexLower(JsonSerializer.SerializeToUtf8Bytes(this));

    internal static WorkflowTarget Compile(WorkflowRegistration[] registrations)
    {
        ArgumentNullException.ThrowIfNull(registrations);
        var deployments = new HashSet<(string Tenant, string Deployment)>();
        var workflows = new List<WorkflowPosition>();
        foreach (var registration in registrations)
        {
            Validate(registration);
            if (!deployments.Add((registration.Tenant, registration.DeploymentId)))
            {
                throw new InvalidDataException("Duplicate deployment.");
            }

            AddWorkflows(registration, workflows);
        }

        if (workflows.Count == 0)
        {
            throw new InvalidDataException("The target has no workflows.");
        }

        return new(typeof(WorkflowTarget).Module.ModuleVersionId, SchemaMigrator.CurrentTarget("workflow"), registrations, [.. workflows]);
    }

    internal void Verify()
    {
        var expected = Compile(this.Registrations);
        if (this.Hash() != expected.Hash())
        {
            throw new InvalidDataException("Regenerate the manifest with this tool.");
        }
    }

    private static void Validate(WorkflowRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.DeploymentId);
        ArgumentNullException.ThrowIfNull(registration.Discovery);
        ArgumentNullException.ThrowIfNull(registration.Readers);
        ArgumentNullException.ThrowIfNull(registration.WorkerBindings);
        var discovery = registration.Discovery;
        if (discovery.ServiceDefinitionsJson is not { Count: > 0 } || discovery.Jobs is null ||
            discovery.SupportedProtocolVersions is null || DiscoveryContracts.Check(discovery) is not null ||
            (discovery.ProtocolVersion != "1.0" && !discovery.SupportedProtocolVersions.Contains("1.0", StringComparer.Ordinal)) ||
            registration.Readers.Any(static pair => pair.Value is null || pair.Value.Length == 0 || Array.Exists(pair.Value, static version => version < 1)))
        {
            throw new InvalidDataException("Incomplete discovery or reader metadata.");
        }
    }

    private static void AddWorkflows(WorkflowRegistration registration, List<WorkflowPosition> workflows)
    {
        var services = new List<CompiledService>();
        foreach (string document in registration.Discovery.ServiceDefinitionsJson)
        {
            var service = ServiceCompiler.CompileJson(document).Service ?? throw new InvalidDataException("Invalid service definition.");
            services.Add(service);
        }

        string digest = services.Count == 1 ? services[0].Digest :
            Utf8Sha256.HexLower(string.Join("\n", services.Select(static service => service.Digest).Order(StringComparer.Ordinal)));
        var keys = new HashSet<VersionedKey>();
        foreach (var service in services)
        {
            AddService(registration, service, digest, keys, workflows);
        }
    }

    private static void AddService(WorkflowRegistration registration, CompiledService service, string digest,
        HashSet<VersionedKey> keys, List<WorkflowPosition> workflows)
    {
        var pools = service.Dispatcher.Jobs.Select(static job => job.Pool).Distinct(StringComparer.Ordinal).ToArray();
        var handlers = service.Worker.Jobs.Select(static job => job.Handler.Id).ToArray();
        string? problem = ValidateJobs(registration, service);
        foreach (var workflow in service.Coordinator.Workflows)
        {
            if (!keys.Add(workflow.Key))
            {
                throw new InvalidDataException("Ambiguous workflow registration.");
            }

            registration.Readers.TryGetValue(workflow.StateSchema, out var versions);
            workflows.Add(new(registration.Tenant, registration.DeploymentId, digest, workflow.Key.Name, workflow.Key.Version,
                workflow.StateSchema, versions ?? [], workflow.Nodes.Select(static node => node.Key).ToArray(),
                SignalSchemas(workflow), pools, handlers, Dispatches(workflow, service), Waits(workflow), problem));
        }
    }

    private static Dictionary<string, DispatchTarget> Dispatches(WorkflowDefinition workflow, CompiledService service)
    {
        var jobs = service.Dispatcher.Jobs.ToDictionary(static job => job.Key);
        var contracts = service.Worker.Jobs.ToDictionary(static job => job.Key);
        var steps = new Dictionary<string, DispatchTarget>(StringComparer.Ordinal);
        foreach (var node in workflow.Nodes)
        {
            if (node.Dispatch is { } dispatch && jobs.TryGetValue(dispatch.Job, out var job))
            {
                steps.Add(node.Key, new(job.Key.Name, job.Key.Version, contracts[job.Key].InputSchema, job.Pool, service.Graph.FormatVersion == 4));
            }
        }

        return steps;
    }

    private static Dictionary<string, WaitTarget> Waits(WorkflowDefinition workflow) =>
        workflow.Nodes.Where(static node => node.Kind is NodeKind.Sleep or NodeKind.Signal or NodeKind.Approval)
            .ToDictionary(static node => node.Key, static node => new WaitTarget(node.Kind.ToString(),
                node.Signal?.SignalName, node.Signal?.PayloadSchema, node.ApprovalGrant,
                node.Timeout), StringComparer.Ordinal);

    private static SignalTarget[] SignalSchemas(WorkflowDefinition workflow) =>
        [.. workflow.Nodes.Select(static node => node.Signal).OfType<SignalDefinition>()
            .Select(static signal => new SignalTarget(signal.SignalName, signal.PayloadSchema))];

    private static string? ValidateJobs(WorkflowRegistration registration, CompiledService service)
    {
        foreach (var job in service.Worker.Jobs)
        {
            var problem = JobProblem(registration, service, job);
            if (problem is not null)
            {
                return problem;
            }
        }

        return null;
    }

    private static string? JobProblem(WorkflowRegistration registration, CompiledService service, WorkerJobContract job)
    {
        string key = string.Create(CultureInfo.InvariantCulture, $"{job.Key.Name}@{job.Key.Version}");
        if (!registration.Discovery.Jobs.Contains(key, StringComparer.Ordinal))
        {
            return "missing-handler";
        }

        if (!registration.WorkerBindings.TryGetValue(key, out string? binding) || binding != job.Handler.Id)
        {
            return "incompatible-binding";
        }

        if (registration.Discovery.JobContracts is not { } contracts)
        {
            return service.Graph.FormatVersion == 4 ? "missing-metadata" : null;
        }

        var contract = contracts.SingleOrDefault(item => item.JobName == job.Key.Name && item.JobVersion == job.Key.Version);
        if (contract is null || contract.RequestSchemaId != job.InputSchema || contract.ResultSchemaId != job.ResultSchema)
        {
            return "incompatible-payload";
        }

        if (service.Graph.FormatVersion == 4 &&
            (!Matches(service, job.InputSchema, contract.RequestSchemaDigest) || !Matches(service, job.ResultSchema, contract.ResultSchemaDigest)))
        {
            return "incompatible-payload";
        }

        return null;
    }

    private static bool Matches(CompiledService service, string schema, string digest) =>
        service.Graph.Schemas.Any(item => item.Id == schema && item.Digest == digest);
}
