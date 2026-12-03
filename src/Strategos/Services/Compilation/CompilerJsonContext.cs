// =============================================================================
// <copyright file="CompilerJsonContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;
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

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    UseStringEnumConverter = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    AllowDuplicateProperties = false)]
[JsonSerializable(typeof(ServiceDefinition))]
[JsonSerializable(typeof(CoordinatorManifest))]
[JsonSerializable(typeof(DispatcherManifest))]
[JsonSerializable(typeof(WorkerManifest))]
[JsonSerializable(typeof(RoleRequirements))]
[JsonSerializable(typeof(CompiledJobCatalog))]
internal sealed partial class CompilerJsonContext : JsonSerializerContext;
