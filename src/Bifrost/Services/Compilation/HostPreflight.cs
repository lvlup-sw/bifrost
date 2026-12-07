// =============================================================================
// <copyright file="HostPreflight.cs" company="Levelup Software">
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
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

/// <summary>Names deployable resources independently of physical names and provider configuration.</summary>
public enum LogicalResourceKind
{
    /// <summary>A logical allocation pool.</summary>
    Pool,

    /// <summary>A logical schedule registration.</summary>
    Schedule,

    /// <summary>A named job dependency.</summary>
    Dependency,
}

/// <summary>A resource identified by its contract kind and logical name.</summary>
public sealed record LogicalResource(LogicalResourceKind Kind, string Name);

/// <summary>Names and portable signatures required by one compiled host role.</summary>
public sealed record RoleRequirements(
    RoleManifestHeader Header,
    ImmutableArray<BindingReference> Bindings,
    ImmutableArray<string> SchemaIds,
    ImmutableArray<LogicalResource> Resources);

/// <summary>The execution implementation selected by a host.</summary>
public enum HostExecutionMode
{
    /// <summary>The host owns an in-process execution implementation.</summary>
    Local,

    /// <summary>The host uses explicitly registered durable execution infrastructure.</summary>
    Durable,
}

/// <summary>Identity metadata from the bindings, codecs, capabilities and logical resources registered by a host.</summary>
/// <remarks>Leave connection strings, endpoints, credentials and physical resource names in host configuration.</remarks>
public sealed record HostRegistration(
    HostExecutionMode Mode,
    ImmutableArray<BindingReference> Bindings,
    ImmutableArray<string> SchemaIds,
    ImmutableArray<string> Capabilities,
    ImmutableArray<LogicalResource> Resources);

/// <summary>Validates explicit host registrations against one compiled role before startup.</summary>
public static partial class HostPreflight
{
    /// <summary>Reports missing, mismatched or ambiguous registrations using only compiled requirement names.</summary>
    public static ImmutableArray<CompilerDiagnostic> Check(
        RoleRequirements requirements, HostRegistration registration, HostExecutionMode requiredMode)
    {
        PortablePlatform.ThrowIfNull(requirements, nameof(requirements));
        PortablePlatform.ThrowIfNull(registration, nameof(registration));
        if (!PortablePlatform.IsDefined(requiredMode))
        {
            throw new ArgumentOutOfRangeException(nameof(requiredMode));
        }

        var diagnostics = ImmutableArray.CreateBuilder<CompilerDiagnostic>();
        if (registration.Mode != requiredMode)
        {
            diagnostics.Add(new("BF200", "execution", "The host must explicitly register the required execution mode."));
        }

        if (registration.Mode == HostExecutionMode.Local && requirements.Header.Role == ServiceRole.Coordinator && requirements.Header.RoleSchemaVersion == 2)
        {
            diagnostics.Add(new("BF204", $"capabilities/{TerminalEmission.Capability}", "Terminal emission requires durable PostgreSQL execution."));
        }

        var bindings = Items(registration.Bindings).ToLookup(binding => binding.Id, StringComparer.Ordinal);
        foreach (var required in requirements.Bindings)
        {
            var matching = bindings[required.Id];
            if (!matching.Any())
            {
                diagnostics.Add(new("BF201", $"bindings/{required.Id}", "The required binding is missing."));
            }
            else if (!HasUniqueSignature(matching, required))
            {
                diagnostics.Add(new("BF202", $"bindings/{required.Id}", "The binding must have one registration with the compiled schema signature."));
            }
        }

        AddMissing(diagnostics, requirements.SchemaIds, registration.SchemaIds, "schemas", "BF203");
        AddMissing(diagnostics, requirements.Header.RequiredCapabilities, registration.Capabilities, "capabilities", "BF204");
        var resources = Items(registration.Resources).ToLookup(resource => resource.Name, StringComparer.Ordinal);
        foreach (var required in requirements.Resources)
        {
            var matching = resources[required.Name];
            if (!matching.Contains(required))
            {
                diagnostics.Add(matching.Any()
                    ? new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource is registered with a different kind.")
                    : new("BF205", $"resources/{required.Kind}/{required.Name}", "The required logical resource is missing."));
            }
            else if (matching.Count(resource => resource == required) != 1)
            {
                diagnostics.Add(new("BF206", $"resources/{required.Kind}/{required.Name}", "The logical resource must have one registration."));
            }
        }

        return diagnostics.ToImmutable();
    }

    private static bool HasUniqueSignature(IEnumerable<BindingReference> registrations, BindingReference required) =>
        registrations.Take(2).ToArray() is { Length: 1 } matches &&
        StringComparer.Ordinal.Equals(matches[0].OutputSchema, required.OutputSchema) &&
        Items(matches[0].InputSchemas).SequenceEqual(required.InputSchemas, StringComparer.Ordinal);

    private static void AddMissing(
        ImmutableArray<CompilerDiagnostic>.Builder diagnostics,
        ImmutableArray<string> required, ImmutableArray<string> configured, string category, string code)
    {
        var registered = new HashSet<string>(Items(configured), StringComparer.Ordinal);
        foreach (var id in required.Where(id => !registered.Contains(id)))
        {
            diagnostics.Add(new(code, $"{category}/{id}", "The required registration is missing."));
        }
    }

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> value) => value.IsDefault ? [] : value;
}
