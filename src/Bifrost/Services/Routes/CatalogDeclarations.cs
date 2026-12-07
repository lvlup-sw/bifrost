// =============================================================================
// <copyright file="CatalogDeclarations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

namespace Strategos.Services.Routes;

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

/// <summary>A schedule target whose input type matches the schedule's occurrence projection.</summary>
public interface IScheduledJob<TRequest>
{
    /// <summary>Gets the stable job name.</summary>
    string Key { get; }

    /// <summary>Gets the explicit job version.</summary>
    int Version { get; }

    /// <summary>Gets the portable request schema.</summary>
    string InputSchema { get; }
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

    /// <summary>Gets the catalog job that receives each scheduled request.</summary>
    public required IScheduledJob<TRequest> Job { get; init; }

    /// <summary>Gets the IANA time zone used to interpret this schedule.</summary>
    public string? TimeZone { get; init; } = "UTC";

    /// <summary>Gets the policy applied to missed occurrences.</summary>
    public MissedOccurrencePolicy Missed { get; init; }

    /// <summary>Gets the limit when replaying missed occurrences.</summary>
    public int? ReplayLimit { get; init; }

    /// <summary>Gets the named projection from an occurrence to the job's request.</summary>
    public required Func<ScheduleOccurrence, TRequest> Input { get; init; }
}

/// <summary>Dispatches a typed job on a fixed portable cadence.</summary>
public sealed class Schedule<TRequest>(string key, long generation) : CatalogSchedule<TRequest>(key, generation)
{
    /// <summary>Gets the recurrence or single occurrence.</summary>
    public required CadenceDefinition Cadence { get; init; }
}

/// <summary>Dispatches once at a positive offset from the installation anchor supplied to Compile.</summary>
public sealed class InstallRelativeSchedule<TRequest>(string key, long generation) : CatalogSchedule<TRequest>(key, generation)
{
    /// <summary>Gets the delay from installation to the single due instant.</summary>
    public required TimeSpan OnceAfterInstall { get; init; }
}
