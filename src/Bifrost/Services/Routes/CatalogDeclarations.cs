// =============================================================================
// <copyright file="CatalogDeclarations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

namespace Bifrost.Services.Routes;

/// <summary>Sets compatibility, capabilities, and module pins for a service catalog.</summary>
public sealed class ServiceOptions
{
    /// <summary>Gets the normalization contract. Omit to retain the historical default.</summary>
    public int? NormalizationVersion { get; init; }

    /// <summary>Gets the capabilities that each host role requires.</summary>
    public ImmutableArray<string> RequiredCapabilities { get; init; } = [];

    /// <summary>Gets the schema and additional capabilities for each explicitly declared role.</summary>
    public ImmutableArray<RoleContractDefinition> RoleContracts { get; init; } = [];

    /// <summary>Gets the modules pinned by version and content digest.</summary>
    public ImmutableArray<ModuleReference> Imports { get; init; } = [];
}

/// <summary>A named projection from a particular input schema to a pool key.</summary>
public abstract class PoolKeySelector
{
    private protected PoolKeySelector(string inputSchema) => this.InputSchema = inputSchema;

    /// <summary>Gets the portable input schema of the projection.</summary>
    public string InputSchema { get; }
}

/// <summary>Associates a pool key selector with its input contract.</summary>
public sealed class PoolKeySelector<TInput>(string inputSchema, Func<TInput, string> select) : PoolKeySelector(inputSchema)
{
    /// <summary>Gets the named static projection.</summary>
    public Func<TInput, string> Select { get; } = select;
}

/// <summary>A schedule target, a job or a workflow, whose input type matches the schedule's occurrence projection.</summary>
public interface IScheduleTarget<TRequest>
{
    /// <summary>Gets the stable target name.</summary>
    string Key { get; }

    /// <summary>Gets the explicit target version.</summary>
    int Version { get; }

    /// <summary>Gets the portable schema of the request, or of the workflow's state.</summary>
    string InputSchema { get; }
}

/// <summary>Targets a schedule at an included workflow, which starts one run per occurrence with the projected state.</summary>
/// <typeparam name="TWorkflow">The workflow declaration, which carries <see cref="WorkflowAttribute"/>.</typeparam>
/// <typeparam name="TState">The workflow's state type.</typeparam>
public sealed class WorkflowTarget<TWorkflow, TState> : IScheduleTarget<TState>
    where TWorkflow : IWorkflow<TState>
{
    private readonly WorkflowAttribute identity = (WorkflowAttribute?)Attribute.GetCustomAttribute(typeof(TWorkflow), typeof(WorkflowAttribute))
        ?? throw new InvalidOperationException($"Declare {typeof(TWorkflow).Name} with [Workflow(key, version, stateSchema)].");

    /// <summary>Gets the workflow key.</summary>
    public string Key => this.identity.Key;

    /// <summary>Gets the workflow version.</summary>
    public int Version => this.identity.Version;

    /// <summary>Gets the workflow's state schema.</summary>
    public string InputSchema => this.identity.StateSchema;
}

/// <summary>Describes the target, input projection and delivery policy of a catalog schedule.</summary>
public abstract class CatalogSchedule<TRequest>
{
    private protected CatalogSchedule(string key, long generation)
    {
        Key = key;
        Generation = generation;
    }

    /// <summary>Gets the stable schedule name.</summary>
    public string Key { get; }

    /// <summary>Gets the generation of this schedule.</summary>
    public long Generation { get; }

    /// <summary>Gets the catalog job that receives each scheduled request, or the workflow that each occurrence starts.</summary>
    public required IScheduleTarget<TRequest> Target { get; init; }

    /// <summary>Gets the IANA time zone used to interpret this schedule.</summary>
    public string? TimeZone { get; init; } = "UTC";

    /// <summary>Gets the policy applied to missed occurrences.</summary>
    public MissedOccurrencePolicy Missed { get; init; }

    /// <summary>Gets the limit when replaying missed occurrences.</summary>
    public int? ReplayLimit { get; init; }

    /// <summary>Gets the named projection from an occurrence to the job's request or the workflow's initial state.</summary>
    public required Func<ScheduleOccurrence, TRequest> Input { get; init; }
}

/// <summary>Dispatches a typed job or starts a workflow on a fixed portable cadence.</summary>
public sealed class Schedule<TRequest>(string key, long generation) : CatalogSchedule<TRequest>(key, generation)
{
    /// <summary>Gets the recurrence or single occurrence.</summary>
    public required CadenceDefinition Cadence { get; init; }
}

/// <summary>Dispatches or starts once at a positive offset from the installation anchor supplied to Compile.</summary>
public sealed class InstallRelativeSchedule<TRequest>(string key, long generation) : CatalogSchedule<TRequest>(key, generation)
{
    /// <summary>Gets the delay from installation to the single due instant.</summary>
    public required TimeSpan OnceAfterInstall { get; init; }
}
