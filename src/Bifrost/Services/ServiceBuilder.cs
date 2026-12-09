// =============================================================================
// <copyright file="ServiceBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Collects a service declaration into a portable immutable graph.</summary>
internal sealed class ServiceBuilder
{
    private readonly List<PoolBuilder> pools = [];
    private readonly List<Func<JobDefinition>> jobs = [];
    private readonly List<Func<WorkflowDefinition>> workflows = [];
    private readonly List<Func<ScheduleDefinition>> schedules = [];
    private readonly List<string> capabilities = [];
    private readonly List<RoleContractDefinition> roles = [];
    private readonly List<ModuleReference> imports = [];

    /// <summary>Starts a declaration using the given service key.</summary>
    internal ServiceBuilder(string serviceKey) => this.ServiceKey = PortableIdentity.RequireIdentifier(serviceKey);

    /// <summary>The stable service key.</summary>
    public string ServiceKey { get; }

    internal int? NormalizationVersion { get; private set; }

    /// <summary>Selects the canonical normalization contract for this service graph.</summary>
    public ServiceBuilder NormalizeWith(int version)
    {
        this.NormalizationVersion = version;
        return this;
    }

    /// <summary>Declares a job pool.</summary>
    public PoolBuilder Pool(string key)
    {
        var pool = new PoolBuilder(this, PortableIdentity.RequireIdentifier(key));
        this.pools.Add(pool);
        return pool;
    }

    /// <summary>Declares a typed job. Its versioned key is independent of both CLR types.</summary>
    public JobBuilder<TRequest, TResult> Job<TRequest, TResult>(
        string key, int version, Schema<TRequest> input, Schema<TResult> result)
    {
        PortablePlatform.ThrowIfNull(input, nameof(input));
        PortablePlatform.ThrowIfNull(result, nameof(result));
        var job = new JobBuilder<TRequest, TResult>(this, new VersionedKey(key, version), input, result);
        this.jobs.Add(job.Build);
        return job;
    }

    /// <summary>Declares a workflow with a versioned key and typed state.</summary>
    public WorkflowBuilder<TState> Workflow<TState>(string key, int version, Schema<TState> state)
    {
        PortablePlatform.ThrowIfNull(state, nameof(state));
        var workflow = new WorkflowBuilder<TState>(this, new VersionedKey(key, version), state);
        this.workflows.Add(workflow.Build);
        return workflow;
    }

    /// <summary>Declares a schedule targeting an existing typed job.</summary>
    public ScheduleBuilder<TRequest> Schedule<TRequest, TResult>(
        string key, long generation, JobBuilder<TRequest, TResult> job, CadenceDefinition cadence)
    {
        PortablePlatform.ThrowIfNull(job, nameof(job));
        PortablePlatform.ThrowIfNull(cadence, nameof(cadence));
        this.RequireOwn(job.Service);
        if (generation is < 1 or > 9007199254740991)
        {
            throw new ArgumentOutOfRangeException(nameof(generation));
        }

        var schedule = new ScheduleBuilder<TRequest>(PortableIdentity.RequireIdentifier(key), generation, job.Key, job.Input, cadence);
        this.schedules.Add(schedule.Build);
        return schedule;
    }

    /// <summary>Declares a schedule that starts one run of a workflow per occurrence.</summary>
    public ScheduleBuilder<TState> Schedule<TState>(
        string key, long generation, WorkflowBuilder<TState> workflow, CadenceDefinition cadence)
    {
        PortablePlatform.ThrowIfNull(workflow, nameof(workflow));
        this.RequireOwn(workflow.Service);
        return this.ScheduleWorkflow(key, generation, workflow.Key, workflow.State, cadence);
    }

    /// <summary>Declares a schedule that starts a workflow identified by key and state schema.</summary>
    internal ScheduleBuilder<TState> ScheduleWorkflow<TState>(
        string key, long generation, VersionedKey workflow, Schema<TState> state, CadenceDefinition cadence)
    {
        PortablePlatform.ThrowIfNull(workflow, nameof(workflow));
        PortablePlatform.ThrowIfNull(state, nameof(state));
        PortablePlatform.ThrowIfNull(cadence, nameof(cadence));
        if (generation is < 1 or > 9007199254740991)
        {
            throw new ArgumentOutOfRangeException(nameof(generation));
        }

        var schedule = new ScheduleBuilder<TState>(PortableIdentity.RequireIdentifier(key), generation, workflow, state, cadence)
        {
            Target = ScheduleTargetKind.Workflow,
        };
        this.schedules.Add(schedule.Build);
        return schedule;
    }

    /// <summary>Declares a capability needed by the service.</summary>
    public ServiceBuilder RequireCapability(string capability)
    {
        this.capabilities.Add(PortableIdentity.RequireIdentifier(capability));
        return this;
    }

    /// <summary>Declares a role's expected schema version and required capabilities.</summary>
    public ServiceBuilder RequireRole(ServiceRole role, int schemaVersion, params string[] requiredCapabilities)
    {
        PortablePlatform.ThrowIfNegativeOrZero(schemaVersion, nameof(schemaVersion));
        PortablePlatform.ThrowIfNull(requiredCapabilities, nameof(requiredCapabilities));
        this.roles.Add(new(role, schemaVersion,
            [.. requiredCapabilities.Select(PortableIdentity.RequireIdentifier).OrderBy(static item => item, StringComparer.Ordinal)]));
        return this;
    }

    /// <summary>Declares a required portable module and its immutable content digest.</summary>
    public ServiceBuilder Import(string key, int version, string digest)
    {
        PortablePlatform.ThrowIfNullOrWhiteSpace(digest, nameof(digest));
        this.imports.Add(new(new VersionedKey(key, version), digest));
        return this;
    }

    /// <summary>Copies declarations into an immutable snapshot for compilation.</summary>
    public ServiceDefinition Build()
    {
        var workflows = this.workflows.Select(build => build()).OrderBy(flow => flow.Key.Name, StringComparer.Ordinal)
            .ThenBy(flow => flow.Key.Version).ToImmutableArray();
        bool emits = workflows.Any(flow => flow.Nodes.Any(node => node.Emit is not null));
        var roles = this.roles.AsEnumerable();
        if (emits && !this.roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            roles = roles.Append(new RoleContractDefinition(ServiceRole.Coordinator, 2, [TerminalEmission.Capability]));
        }

        return new(
            this.ServiceKey,
            emits ? 2 : 1,
            [.. this.pools.Select(pool => pool.Build()).OrderBy(pool => pool.Key, StringComparer.Ordinal)],
            [.. this.jobs.Select(build => build()).OrderBy(job => job.Key.Name, StringComparer.Ordinal).ThenBy(job => job.Key.Version)],
            workflows,
            [.. this.schedules.Select(build => build()).OrderBy(schedule => schedule.Key, StringComparer.Ordinal).ThenBy(schedule => schedule.Generation)],
            [.. this.capabilities.OrderBy(static item => item, StringComparer.Ordinal)],
            [.. roles.OrderBy(role => role.Role).ThenBy(role => role.SchemaVersion)],
            [.. this.imports.OrderBy(module => module.Key.Name, StringComparer.Ordinal).ThenBy(module => module.Key.Version)])
        {
            NormalizationVersion = this.NormalizationVersion,
        };
    }

    internal void RequireOwn(ServiceBuilder other)
    {
        if (!ReferenceEquals(this, other))
        {
            throw new ArgumentException("The referenced declaration must belong to the same service.");
        }
    }

    internal static BindingReference Bind(string id, Delegate method, string output, params string[] inputs)
    {
        PortablePlatform.ThrowIfNull(method, nameof(method));
        if (method.Target is not null || !method.Method.IsStatic || method.GetInvocationList().Length != 1)
        {
            throw new ArgumentException("Use a named static method, without captured state, for a portable binding.", nameof(method));
        }

        return new(PortableIdentity.RequireIdentifier(id), [.. inputs], output);
    }

    internal static BindingReference DeclareBinding(string id, string output, params string[] inputs) =>
        new(PortableIdentity.RequireIdentifier(id), [.. inputs], output);
}
