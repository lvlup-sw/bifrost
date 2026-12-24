// =============================================================================
// <copyright file="CompilationResult.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json.Serialization;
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

/// <summary>A stable location and message for a failure to bind or compile a portable definition.</summary>
public sealed record CompilerDiagnostic(string Code, string Path, string Message)
{
    /// <summary>The source location, when available. It is independent of the normalized diagnostic identity.</summary>
    public DeclarationSourceLocation? Source { get; init; }
}

/// <summary>The result of compiling one service. A rejected graph never produces role artifacts.</summary>
public sealed record ServiceCompilation(CompiledService? Service, ImmutableArray<CompilerDiagnostic> Diagnostics)
{
    /// <summary>Whether a valid compiled service was emitted.</summary>
    public bool IsSuccess => this.Service is not null;
}

/// <summary>The authoritative normalized graph and artifacts emitted from it.</summary>
public sealed record CompiledService(
    ServiceDefinition Graph,
    string Digest,
    string PortableJson,
    CoordinatorManifest Coordinator,
    DispatcherManifest Dispatcher,
    WorkerManifest Worker,
    ImmutableArray<WorkflowTransitionTable> Transitions,
    ImmutableArray<ResolvedModule> Modules)
{
    /// <summary>Returns the generated job and dispatch catalog for the requested host role.</summary>
    public CompiledJobCatalog JobsFor(ServiceRole role) => JobCatalogCompiler.Compile(this, role);
}

/// <summary>A statically pinned and validated module graph.</summary>
public sealed record ResolvedModule(VersionedKey Key, string Digest, ServiceDefinition Graph);

/// <summary>Identity and deployment compatibility shared by the role artifacts.</summary>
public sealed record RoleManifestHeader(
    int FormatVersion,
    int RoleSchemaVersion,
    ServiceRole Role,
    string ServiceKey,
    string GraphDigest,
    ImmutableArray<string> RequiredCapabilities,
    ImmutableArray<ModuleReference> Imports);

/// <summary>Coordinator requirements. Does not carry dispatch policy or worker implementations.</summary>
public sealed record CoordinatorManifest(
    RoleManifestHeader Header,
    ImmutableArray<WorkflowDefinition> Workflows,
    ImmutableArray<CoordinatorJobContract> Jobs,
    ImmutableArray<BindingReference> Bindings);

/// <summary>The job schemas used to issue a typed request or interpret an outcome.</summary>
public sealed record CoordinatorJobContract(VersionedKey Key, string InputSchema, string ResultSchema);

/// <summary>Dispatcher requirements. Does not carry workflow reducers or worker bindings.</summary>
public sealed record DispatcherManifest(
    RoleManifestHeader Header,
    ImmutableArray<PoolDefinition> Pools,
    ImmutableArray<DispatchJobContract> Jobs,
    ImmutableArray<ScheduleDefinition> Schedules,
    ImmutableArray<BindingReference> Bindings);

/// <summary>Portable dispatch policy and job routing, with limits supplied by deployment.</summary>
public sealed record DispatchJobContract(
    VersionedKey Key,
    string Pool,
    string InputSchema,
    JobRecovery Recovery,
    string? Dependency,
    TimeSpan? ReceiptRetention)
{
    /// <summary>Gets the optional policy for grouping independent submissions into one handler call.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public BatchPolicy? Batch { get; init; }

    /// <summary>Logical resources charged per explicit metered operation, independently of launch.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<string> OperationDependencies { get; init; }

    /// <summary>The authored retry policy for durable standalone invocations, when supplied.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RetryPolicy? StandaloneRetry { get; init; }

    /// <summary>Gets the declared result schema of the job version, when known.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ResultSchema { get; init; }
}

/// <summary>Worker requirements. Does not carry workflow or scheduler bindings.</summary>
public sealed record WorkerManifest(
    RoleManifestHeader Header,
    ImmutableArray<WorkerJobContract> Jobs);

/// <summary>The complete schema contract and named handler for one job version.</summary>
public sealed record WorkerJobContract(VersionedKey Key, string InputSchema, string ResultSchema, BindingReference Handler)
{
    /// <summary>Gets the optional policy for grouping independent submissions into one handler call.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public BatchPolicy? Batch { get; init; }

    /// <summary>Logical resources charged per explicit metered operation, independently of launch.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<string> OperationDependencies { get; init; }
}
