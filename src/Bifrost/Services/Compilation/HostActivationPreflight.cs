// =============================================================================
// <copyright file="HostActivationPreflight.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Services;

namespace Bifrost.Services.Compilation;

/// <summary>Minimum deployment guarantees selected separately from the execution backend.</summary>
public sealed record HostProfile
{
    /// <summary>Allows local execution and independent role testing.</summary>
    public static HostProfile Development { get; } = new() { RequiresDurableContinuation = false, RequiresWorkerDeployment = false };

    /// <summary>Requires durable continuation and a compatible worker deployment.</summary>
    public static HostProfile Production { get; } = new() { RequiresDurableContinuation = true, RequiresWorkerDeployment = true };

    /// <summary>Gets a value indicating whether the host must provide durable continuation.</summary>
    public required bool RequiresDurableContinuation { get; init; }

    /// <summary>Gets a value indicating whether the host must observe a compatible worker deployment.</summary>
    public required bool RequiresWorkerDeployment { get; init; }
}

/// <summary>The identity and available replica count of an observed worker deployment.</summary>
public sealed record HostWorkerDeployment(string ServiceKey, string GraphDigest, int AvailableReplicas)
{
    /// <summary>The immutable activation this worker deployment is ready to serve, when scoped.</summary>
    public string? ActivationId { get; init; }
}

/// <summary>The public source location of a role registration or deployment setting.</summary>
public sealed class HostConfigurationSource
{
    private readonly string? declaration;

    private HostConfigurationSource(string? declaration) => this.declaration = declaration;

    /// <summary>Reports locations as JSON pointers rooted at the checked configuration object.</summary>
    public static HostConfigurationSource Json { get; } = new(null);

    internal static HostConfigurationSource Unspecified { get; } = new("C# declaration");

    /// <summary>Captures a C# declaration with its basename and line, excluding the directory.</summary>
    public static HostConfigurationSource CSharp([CallerFilePath] string file = "", [CallerLineNumber] int line = 0)
    {
        ArgumentNullException.ThrowIfNull(file);
        int separator = Math.Max(file.LastIndexOf('/'), file.LastIndexOf('\\'));
        string name = file[(separator + 1)..];
        if (name.Length is < 4 or > 128 || !name.EndsWith(".cs", StringComparison.OrdinalIgnoreCase)
            || name.Any(value => !char.IsAsciiLetterOrDigit(value) && value is not ('_' or '.' or '-')))
        {
            name = "C# declaration";
        }

        return new(line > 0 ? FormattableString.Invariant($"{name}:{line}") : name);
    }

    /// <summary>Formats a known configuration field's JSON pointer or the captured C# declaration.</summary>
    public string At(string jsonPointer) => this.declaration ?? jsonPointer;
}

/// <summary>The compiled role and source registration to check before granting startup authority.</summary>
public sealed record HostActivationCheck(
    RoleRequirements Requirements,
    HostRegistration Registration,
    ServiceRole Role,
    string GraphDigest,
    HostConfigurationSource Source,
    int RoleSchemaVersion = 1,
    HostExecutionMode? RequiredMode = null)
{
    // Typed hosts supply actual bound readers. Manifest-only checks have no CLR metadata.
    internal ImmutableArray<JsonTypeInfo> SerializerContracts { get; init; } = [];

    // A host that runs a format 4 program sets this, so its readers must also follow the declared data profile.
    internal bool PortableProfile { get; init; }

    /// <summary>
    /// Gets the expected worker manifest digest when it differs from <see cref="GraphDigest"/>, such as for a format 4
    /// program where each role advertises the digest of its own role manifest.
    /// </summary>
    public string? WorkerGraphDigest { get; init; }

    /// <summary>The exact activation that worker readiness must cover, when pinned.</summary>
    public string? ActivationId { get; init; }
}

/// <summary>A redacted discrepancy between a role requirement and its observed registration.</summary>
public sealed record HostPreflightDiagnostic(
    ServiceRole Role, string Code, string Requirement, string Observed, string Location, string Message)
{
    /// <inheritdoc/>
    public override string ToString() => $"{Role} {Code} {Requirement}: {Message} Observed {Observed}. Location {Location}.";
}

/// <summary>Separates invalid configuration from an unavailable compatible deployment.</summary>
public sealed record HostPreflightReport(
    ImmutableArray<HostPreflightDiagnostic> ConfigurationErrors,
    ImmutableArray<HostPreflightDiagnostic> ReadinessIssues)
{
    /// <summary>Gets whether the role and deployment satisfy their configuration contracts.</summary>
    public bool IsConfigurationValid => this.ConfigurationErrors.IsDefaultOrEmpty;

    /// <summary>Gets whether this role is configured and currently able to serve.</summary>
    public bool IsReady => this.IsConfigurationValid && this.ReadinessIssues.IsDefaultOrEmpty;
}

/// <summary>Checks the activation profile, compiled role and deployment observations.</summary>
public static partial class HostPreflight
{
    /// <summary>Checks a serving role's selected immutable executable against its deployment contract.</summary>
    public static HostPreflightDiagnostic? CheckExecutable(HostActivationCheck activation, ActivationManifest? executable)
    {
        ArgumentNullException.ThrowIfNull(activation);
        if (executable is null)
        {
            return Failure(activation, "BF217", "activation", "missing registration", "/activation",
                "The deployment profile requires a verified current executable.");
        }

        if (!StringComparer.Ordinal.Equals(executable.Service, activation.Requirements.Header.ServiceKey))
        {
            return Failure(activation, "BF217", "activation/service", "different service", "/activation/service",
                "The current executable must belong to the compiled service.");
        }

        return StringComparer.Ordinal.Equals(executable.GraphDigest, activation.GraphDigest)
            ? null
            : Failure(activation, "BF217", "activation/graph-digest", "different digest", "/activation/graphDigest",
                "The current executable must implement the configured graph digest.");
    }

    /// <summary>Returns the same redacted validation and readiness assessment for CI and host startup.</summary>
    public static HostPreflightReport Check(
        HostActivationCheck activation, HostProfile profile, HostWorkerDeployment? workerDeployment = null,
        HostConfigurationSource? deploymentSource = null)
    {
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentNullException.ThrowIfNull(profile);
        ArgumentNullException.ThrowIfNull(activation.Requirements);
        ArgumentNullException.ThrowIfNull(activation.Registration);
        ArgumentNullException.ThrowIfNull(activation.Source);

        List<HostPreflightDiagnostic>? configuration = null;
        List<HostPreflightDiagnostic>? readiness = null;
        var header = activation.Requirements.Header;
        if (header.Role != activation.Role)
        {
            (configuration ??= []).Add(Failure(activation, "BF208", "role", "different role", "/role",
                "The role artifact must match the deployment role."));
        }

        if (!RoleArtifacts.SupportsHeader(header) || header.RoleSchemaVersion != activation.RoleSchemaVersion)
        {
            (configuration ??= []).Add(Failure(activation, "BF209", "role/schema", "incompatible schema", "/roleSchemaVersion",
                "The role artifact requires a supported format and matching role schema."));
        }

        if (!IsDigest(activation.GraphDigest) || !StringComparer.Ordinal.Equals(header.GraphDigest, activation.GraphDigest))
        {
            (configuration ??= []).Add(Failure(activation, "BF210", "graph-digest", "invalid or different digest", "/graphDigest",
                "The role artifact must match the configured graph digest."));
        }

        foreach (var reader in activation.SerializerContracts)
        {
            ValidateReaderContract(activation, reader, ref configuration);
        }

        var registration = activation.Registration;
        var validRegistrationMode = (uint)registration.Mode <= (uint)HostExecutionMode.Durable;
        var requiredMode = activation.RequiredMode ?? (validRegistrationMode ? registration.Mode : HostExecutionMode.Local);
        bool validRequiredMode = (uint)requiredMode <= (uint)HostExecutionMode.Durable;
        if (!validRequiredMode)
        {
            (configuration ??= []).Add(Failure(activation, "BF200", "execution", "invalid required mode", "/requiredMode",
                "The host must select a supported execution mode."));
        }

        var preflightErrors = Check(
            activation.Requirements,
            registration,
            validRequiredMode ? requiredMode : HostExecutionMode.Local);
        for (var i = 0; i < preflightErrors.Length; i++)
        {
            var error = preflightErrors[i];
            if (error.Code != "BF200" || validRequiredMode)
            {
                (configuration ??= []).Add(RegistrationFailure(activation, error));
            }
        }

        if (profile.RequiresDurableContinuation && registration.Mode != HostExecutionMode.Durable
            && requiredMode != HostExecutionMode.Durable)
        {
            (configuration ??= []).Add(Failure(activation, "BF207", "durable-continuation", ObservedMode(registration.Mode),
                "/registration/mode", "The deployment profile requires durable continuation."));
        }

        if (workerDeployment is null)
        {
            if (profile.RequiresWorkerDeployment)
            {
                (configuration ??= []).Add(Failure(activation, "BF211", "worker-deployment", "missing registration", "/workerDeployment",
                    "The deployment profile requires a compatible worker deployment.", deploymentSource));
            }
        }
        else
        {
            CheckWorker(activation, workerDeployment, deploymentSource, ref configuration, ref readiness);
        }

        return new(
            configuration is null ? ImmutableArray<HostPreflightDiagnostic>.Empty : ImmutableArray.CreateRange(configuration),
            readiness is null ? ImmutableArray<HostPreflightDiagnostic>.Empty : ImmutableArray.CreateRange(readiness));
    }

    private static void CheckWorker(HostActivationCheck activation, HostWorkerDeployment worker,
        HostConfigurationSource? source, ref List<HostPreflightDiagnostic>? configuration,
        ref List<HostPreflightDiagnostic>? readiness)
    {
        if (!StringComparer.Ordinal.Equals(worker.ServiceKey, activation.Requirements.Header.ServiceKey))
        {
            (configuration ??= []).Add(Failure(activation, "BF212", "worker-deployment/service", "different service",
                "/workerDeployment/serviceKey", "The worker must belong to the compiled service.", source));
        }
        else if (!IsDigest(worker.GraphDigest) || !StringComparer.Ordinal.Equals(worker.GraphDigest, activation.WorkerGraphDigest ?? activation.GraphDigest))
        {
            (configuration ??= []).Add(Failure(activation, "BF212", "worker-deployment/graph-digest", "invalid or different digest",
                "/workerDeployment/graphDigest", "The worker must advertise the configured graph digest.", source));
        }
        else if (activation.ActivationId is { } expected && !StringComparer.Ordinal.Equals(worker.ActivationId, expected))
        {
            (configuration ??= []).Add(Failure(activation, "BF212", "worker-deployment/activation", "different or missing activation",
                "/workerDeployment/activationId", "The worker readiness observation must cover the pinned activation.", source));
        }
        else if (worker.AvailableReplicas < 0)
        {
            (configuration ??= []).Add(Failure(activation, "BF213", "worker-deployment/replicas", "negative count",
                "/workerDeployment/availableReplicas", "The replica count must be nonnegative.", source));
        }
        else if (worker.AvailableReplicas == 0)
        {
            (readiness ??= []).Add(Failure(activation, "BF214", "worker-deployment/replicas", "zero available replicas",
                "/workerDeployment/availableReplicas", "The compatible worker deployment is registered and needs a replica to serve.", source));
        }
    }

    private static void ValidateReaderContract(
        HostActivationCheck activation,
        JsonTypeInfo reader,
        ref List<HostPreflightDiagnostic>? configuration)
    {
        try
        {
            ValidateSerializerContract(reader);
            if (activation.PortableProfile)
            {
                ValidatePortableProfile(reader);
            }
        }
        catch (Exception error) when (error is InvalidOperationException or NotSupportedException)
        {
            (configuration ??= []).Add(Failure(activation, "BF119", "serializer", "unverified reader",
                "/registration/schemaIds", error.Message.Contains("data profile", StringComparison.Ordinal)
                    ? "Register a serializer that follows the data profile of a portable program: JsonPropertyName or camel case names, integer enums, JSON numbers, and the portable instant and duration converters."
                    : "Use verifiable JSON metadata and versioned workflow union converters."));
        }
    }

    private static HostPreflightDiagnostic RegistrationFailure(HostActivationCheck activation, CompilerDiagnostic error)
    {
        var slashIndex = error.Path.IndexOf('/');
        string category = slashIndex < 0 ? error.Path : error.Path[..slashIndex];
        string pointer = error.Code switch
        {
            "BF200" => "/registration/mode",
            "BF202" => ResolveBindingPointer(activation, error.Path, category),
            _ => $"/registration/{category}",
        };

        string observed = error.Code switch
        {
            "BF200" => ObservedMode(activation.Registration.Mode),
            "BF202" => "conflicting or duplicate binding",
            "BF206" => "conflicting or duplicate resource",
            _ => "missing registration",
        };
        return Failure(activation, error.Code, error.Path, observed, pointer, error.Message);
    }

    private static string ResolveBindingPointer(HostActivationCheck activation, string errorPath, string category)
    {
        string basePointer = $"/registration/{category}";
        var bindings = Items(activation.Registration.Bindings);
        var expectedId = errorPath.AsSpan("bindings/".Length);
        for (var i = 0; i < bindings.Length; i++)
        {
            if (bindings[i].Id.AsSpan().SequenceEqual(expectedId))
            {
                return FormattableString.Invariant($"{basePointer}/{i}");
            }
        }

        return basePointer;
    }

    private static string ObservedMode(HostExecutionMode mode) => mode switch
    {
        HostExecutionMode.Durable => "durable backend",
        HostExecutionMode.Local => "local backend",
        _ => "invalid backend mode",
    };

    private static bool IsDigest(string value)
    {
        if (value is not { Length: 64 })
        {
            return false;
        }

        for (var i = 0; i < 64; i++)
        {
            if (!char.IsAsciiHexDigitLower(value[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static HostPreflightDiagnostic Failure(HostActivationCheck activation, string code, string requirement,
        string observed, string pointer, string message, HostConfigurationSource? source = null) =>
        new(activation.Role, code, requirement, observed, (source ?? activation.Source).At(pointer), message);
}
