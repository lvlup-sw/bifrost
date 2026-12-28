// =============================================================================
// <copyright file="ActivationManifest.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Services.Compilation;

/// <summary>A named immutable component and the SHA-256 of its executable artifact or reader.</summary>
public sealed record ActivationComponent(string Name, string Digest);

/// <summary>The immutable implementation and readers for a specific job in a service activation.</summary>
public sealed record ActivatedJobExecutable(
    VersionedKey Job, string Handler, string ArtifactDigest, string HandlerDigest, string InputReaderDigest, string ResultReaderDigest);

/// <summary>The immutable executable identity of a compiled graph under one deployment's effective settings.</summary>
public sealed class ActivationManifest
{
    private const int FormatVersion = 1;
    private readonly ImmutableDictionary<VersionedKey, ActivatedJobExecutable> workers;

    private ActivationManifest(
        string service, string graphDigest, string coordinatorArtifact, ImmutableArray<ActivationComponent> bindings,
        ImmutableArray<ActivationComponent> readers, ImmutableArray<ActivatedJobExecutable> workerEntries, JsonElement settings)
    {
        Service = service;
        GraphDigest = graphDigest;
        CoordinatorArtifact = coordinatorArtifact;
        CoordinatorBindings = bindings;
        CoordinatorReaders = readers;
        Workers = workerEntries;
        workers = workerEntries.ToImmutableDictionary(entry => entry.Job);

        using var json = Bifrost.Buffers.PooledJsonWriterScope.Rent();
        var writer = json.Writer;
        writer.WriteStartObject();
        writer.WriteNumber("formatVersion", FormatVersion);
        writer.WriteString("service", Service);
        writer.WriteString("graphDigest", GraphDigest);
        writer.WriteString("coordinatorArtifact", CoordinatorArtifact);
        WriteComponents(writer, "coordinatorBindings", CoordinatorBindings);
        WriteComponents(writer, "coordinatorReaders", CoordinatorReaders);
        writer.WriteStartArray("workers");
        foreach (var worker in Workers)
        {
            writer.WriteStartObject();
            writer.WriteString("job", worker.Job.Name);
            writer.WriteNumber("version", worker.Job.Version);
            writer.WriteString("handler", worker.Handler);
            writer.WriteString("artifactDigest", worker.ArtifactDigest);
            writer.WriteString("handlerDigest", worker.HandlerDigest);
            writer.WriteString("inputReaderDigest", worker.InputReaderDigest);
            writer.WriteString("resultReaderDigest", worker.ResultReaderDigest);
            writer.WriteEndObject();
        }

        writer.WriteEndArray();
        writer.WritePropertyName("settings");
        WriteSettledValue(writer, settings);
        writer.WriteEndObject();
        writer.Flush();

        Identity = Bifrost.Buffers.Utf8Sha256.HexLower(json.WrittenSpan);
        CanonicalJson = Encoding.UTF8.GetString(json.WrittenSpan);
        EffectiveSettings = ParseSettledSettings(settings);
    }

    /// <summary>The compiled service identity.</summary>
    public string Service { get; }

    /// <summary>The normalized graph digest, independent of implementation artifacts.</summary>
    public string GraphDigest { get; }

    /// <summary>The SHA-256 of the activation artifact.</summary>
    public string Identity { get; }

    /// <summary>The deployment-verified coordinator executable or image digest.</summary>
    public string CoordinatorArtifact { get; }

    /// <summary>The immutable projection, reducer, and local operation implementations required by this coordinator.</summary>
    public ImmutableArray<ActivationComponent> CoordinatorBindings { get; }

    /// <summary>The immutable schema readers required by this coordinator.</summary>
    public ImmutableArray<ActivationComponent> CoordinatorReaders { get; }

    /// <summary>The immutable job executables and readers, without any loaded worker assemblies.</summary>
    public ImmutableArray<ActivatedJobExecutable> Workers { get; }

    /// <summary>The pinned non-secret deployment settings.</summary>
    public JsonElement EffectiveSettings { get; }

    /// <summary>The exact activation artifact covered by the identity digest.</summary>
    public string CanonicalJson { get; }

    /// <summary>Creates an activation from verified deployment digests and compatible compiled role contracts.</summary>
    /// <remarks>Obtain component digests from the deployed artifacts. Keep credentials out of effective settings.</remarks>
    public static ActivationManifest Create(
        CoordinatorManifest coordinator, WorkerManifest worker, string coordinatorArtifact,
        IEnumerable<ActivationComponent> coordinatorBindings, IEnumerable<ActivationComponent> coordinatorReaders,
        IEnumerable<ActivatedJobExecutable> workerExecutables, JsonElement effectiveSettings)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(worker);
        ArgumentNullException.ThrowIfNull(coordinatorBindings);
        ArgumentNullException.ThrowIfNull(coordinatorReaders);
        ArgumentNullException.ThrowIfNull(workerExecutables);
        var graph = coordinator.Header.GraphDigest;
        RequireDigest(coordinatorArtifact);
        RequireDigest(graph);
        if (!RoleArtifacts.SupportsCoordinator(coordinator) || RoleArtifacts.CheckCompatibility(coordinator.Header, ServiceRole.Coordinator, coordinator.Header.RoleSchemaVersion, graph) is not null ||
            !SameWorker(coordinator, worker) ||
            !StringComparer.Ordinal.Equals(coordinator.Header.ServiceKey, worker.Header.ServiceKey))
        {
            throw new ArgumentException("Activation roles must agree on service and graph identity.");
        }

        if (effectiveSettings.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException("Effective activation settings must be an object.", nameof(effectiveSettings));
        }

        var requirements = RoleArtifacts.Requirements(coordinator);
        var bound = ValidateComponents(coordinatorBindings, requirements.Bindings.Select(binding => binding.Id), "coordinator-bindings");
        var readers = ValidateComponents(coordinatorReaders, requirements.SchemaIds, "coordinator-readers");
        var expected = worker.Jobs.ToImmutableDictionary(job => job.Key);
        var executables = workerExecutables.OrderBy(item => item.Job.Name, StringComparer.Ordinal)
            .ThenBy(item => item.Job.Version).ToImmutableArray();
        if (executables.Length != expected.Count || executables.Select(entry => entry.Job).Distinct().Count() != expected.Count)
        {
            throw new ArgumentException("The activation must contain exactly one executable for every compiled job.");
        }

        foreach (var executable in executables)
        {
            if (!expected.TryGetValue(executable.Job, out var contract) || contract.Handler.Id != executable.Handler)
            {
                throw new ArgumentException("An activation executable does not match the compiled job handler.");
            }

            RequireDigest(executable.ArtifactDigest);
            RequireDigest(executable.HandlerDigest);
            RequireDigest(executable.InputReaderDigest);
            RequireDigest(executable.ResultReaderDigest);
        }

        return new(coordinator.Header.ServiceKey, graph, coordinatorArtifact, bound, readers, executables, effectiveSettings);
    }

    /// <summary>Gets the immutable executable registered for the exact versioned job identity.</summary>
    public ActivatedJobExecutable GetExecutable(VersionedKey job) =>
        workers.GetValueOrDefault(job) ?? throw new InvalidOperationException("The activation does not contain the requested job.");

    /// <summary>
    /// Tells whether a worker manifest belongs to the program of a coordinator. A legacy worker carries the digest of the
    /// whole graph, so it must equal the digest of the coordinator. A format 4 worker carries the digest of its own
    /// manifest (task 2.5), so a changed guard needs no new worker build: its digest must be the digest of its own
    /// manifest, which proves the manifest unchanged, and each job that the coordinator dispatches must be a job of the
    /// worker with the same two schemas.
    /// </summary>
    private static bool SameWorker(CoordinatorManifest coordinator, WorkerManifest worker)
    {
        if (!RoleArtifacts.CarriesOwnDigest(worker))
        {
            return RoleArtifacts.CheckCompatibility(worker.Header, ServiceRole.Worker, ServiceCompiler.FormatVersion, coordinator.Header.GraphDigest) is null;
        }

        if (RoleArtifacts.CheckCompatibility(worker.Header, ServiceRole.Worker, ServiceCompiler.FormatVersion, worker.Header.GraphDigest) is not null)
        {
            return false;
        }

        if (coordinator.Jobs.IsDefault || worker.Jobs.IsDefault)
        {
            return false;
        }

        var jobs = worker.Jobs.ToDictionary(job => job.Key);
        return coordinator.Jobs.All(jobs, static (jobs, job) => jobs.TryGetValue(job.Key, out var contract)
            && StringComparer.Ordinal.Equals(contract.InputSchema, job.InputSchema)
            && StringComparer.Ordinal.Equals(contract.ResultSchema, job.ResultSchema));
    }

    private static void RequireDigest(string digest)
    {
        if (digest is null || digest.Length != 64 || digest.Any(character => !char.IsAsciiHexDigitLower(character)))
        {
            throw new ArgumentException("An activation artifact digest must be lowercase SHA-256.");
        }
    }

    private static ImmutableArray<ActivationComponent> ValidateComponents(
        IEnumerable<ActivationComponent> components, IEnumerable<string> requirements, string kind)
    {
        var ordered = components.OrderBy(component => component.Name, StringComparer.Ordinal).ToImmutableArray();
        if (!ordered.Select(component => component.Name)
            .SequenceEqual(requirements.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal), StringComparer.Ordinal))
        {
            throw new ArgumentException($"The activation must match the compiled {kind}.");
        }

        foreach (var component in ordered)
        {
            RequireDigest(component.Digest);
        }

        return ordered;
    }

    private static void WriteComponents(Utf8JsonWriter writer, string name, ImmutableArray<ActivationComponent> components)
    {
        writer.WriteStartObject(name);
        foreach (var component in components)
        {
            writer.WriteString(component.Name, component.Digest);
        }

        writer.WriteEndObject();
    }

    private static void WriteSettledValue(Utf8JsonWriter writer, JsonElement value)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.Object:
                var seen = new HashSet<string>(StringComparer.Ordinal);
                writer.WriteStartObject();
                foreach (var property in value.EnumerateObject().OrderBy(property => property.Name, StringComparer.Ordinal))
                {
                    if (!seen.Add(property.Name))
                    {
                        throw new ArgumentException("Effective activation settings cannot contain duplicate names.");
                    }

                    writer.WritePropertyName(property.Name);
                    WriteSettledValue(writer, property.Value);
                }

                writer.WriteEndObject();
                break;
            case JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var item in value.EnumerateArray())
                {
                    WriteSettledValue(writer, item);
                }

                writer.WriteEndArray();
                break;
            default:
                value.WriteTo(writer);
                break;
        }
    }

    private static JsonElement ParseSettledSettings(JsonElement settings)
    {
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.Rent();
        WriteSettledValue(scope.Writer, settings);
        scope.Writer.Flush();
        return Bifrost.Buffers.DetachedJson.ParseElement(scope.WrittenSpan);
    }
}
