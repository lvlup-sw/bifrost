// =============================================================================
// <copyright file="CompilerJsonContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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
