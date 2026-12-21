using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Contracts;
using Bifrost.Execution.Continuation;

namespace Bifrost.PrAssurance;

[Service(ServiceKey, Portable = true)]
[Services.Routes.IncludesWorkflow(typeof(ReviewGeneration))]
[Services.Routes.IncludesWorkflow(typeof(RepairFinding))]
internal static partial class AssuranceDefinition
{
    internal const string ServiceKey = "pr-assurance";
    internal const string Pool = "reviews";
    internal const string Job = "static-review";
    internal const string InputSchema = "assurance.review-request.v1";
    internal const string ResultSchema = "assurance.evidence-artifact.v1";
    internal const string StateSchema = "assurance.evaluation.v1";
    internal const string Handler = "assurance.static-review";
    internal const string Flow = "review-generation";

    internal static Services.Routes.Pool Reviews { get; } = new(Pool)
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new() { Default = 16, Minimum = 1, Maximum = 64 },
    };

    internal static Services.Routes.Job<ReviewRequest, ArtifactRefV1> StaticReview { get; } =
        new(Job, 1)
        {
            InputSchema = InputSchema,
            ResultSchema = ResultSchema,
            Pool = Reviews,
            HandlerKey = Handler,
            Recovery = JobRecovery.Idempotent,
        };

    internal static Services.Routes.Pool Repairs { get; } = new("repairs")
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 32 },
    };

    internal static Services.Routes.Job<RepairRequest, Patch> PreparePatch { get; } =
        new("prepare-patch", 1)
        { InputSchema = RepairFinding.InputSchema, ResultSchema = RepairFinding.ResultSchema, Pool = Repairs, HandlerKey = "assurance.repair.run" };

    internal static CompiledService CheckDefinition()
    {
        var csharp = CompiledService;
        var portable = Require(ServiceCompiler.CompileJson(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "assurance.bifrost.json"))));
        if (portable.Graph.FormatVersion != 4 || ProgramDefinition.PortableJson != portable.PortableJson || ProgramDefinition.Digest != portable.Digest || RoleArtifacts.Write(ProgramDefinition.Coordinator) != RoleArtifacts.Write(portable.Coordinator) ||
            RoleArtifacts.Write(ProgramDefinition.Dispatcher) != RoleArtifacts.Write(portable.Dispatcher) ||
            RoleArtifacts.Write(ProgramDefinition.Worker) != RoleArtifacts.Write(portable.Worker))
        {
            throw new InvalidOperationException("PR Assurance C# and portable definition artifacts differ.");
        }

        var generated = Bifrost.Generated.ServiceCatalog.For(ServiceKey);
        if (generated.GraphDigest != csharp.Digest || generated.Role != "Coordinator" ||
            generated.ManifestJson != RoleArtifacts.Write(csharp.Coordinator) ||
            generated.RequirementsJson != RoleArtifacts.Write(RoleArtifacts.Requirements(csharp.Coordinator)))
        {
            throw new InvalidOperationException("The source analyzer and portable PR Assurance declaration differ.");
        }

        var original = Require(ServiceCompiler.CompileJson(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "review-only.bifrost.json"))));
        var review = csharp.Graph.Workflows.Single(flow => flow.Key.Name == Flow);
        var reviewOnly = csharp.Graph with
        {
            FormatVersion = 1,
            Pools = [csharp.Graph.Pools.Single(pool => pool.Key == Pool)],
            Jobs = [csharp.Graph.Jobs.Single(job => job.Key.Name == Job)],
            Workflows = [review with { Nodes = [.. review.Nodes.Select(node => node with { Emit = null })] }],
            RoleContracts = [],
        };
        if (Require(ServiceCompiler.Compile(reviewOnly)).PortableJson != original.PortableJson)
        {
            throw new InvalidOperationException("The original format-1 review contract changed.");
        }

        return ProgramDefinition;
    }

    internal static CompiledService ProgramDefinition { get; } =
        Require(ServiceCompiler.CompileJson(AssuranceDefinitionPortableExpressions.Document));

    internal static WorkflowRunIdentity Run(ReviewSnapshot snapshot, string graphDigest) =>
        new(snapshot.Tenant, snapshot.Scope, snapshot.Generation, new VersionedKey(Flow, 1), graphDigest);

    private static CompiledService Require(ServiceCompilation result) => result.Service ??
        throw new InvalidOperationException(string.Join("\n", result.Diagnostics));

    [Services.Routes.Binding("assurance.request")]
    internal static ReviewRequest Request(ReviewState state) => new(state.Snapshot, state.Summary);

    [Services.Routes.Binding("assurance.operation")]
    internal static OperationKey Operation(ReviewState state) => new(state.Operation);

    [Services.Routes.Binding("assurance.deadline")]
    internal static DateTimeOffset Deadline(ReviewState state) => state.Deadline;

    [Services.Routes.Binding("assurance.select-evidence")]
    internal static ReviewState SelectEvidence(ReviewState state, ArtifactRefV1 artifact) => state with { Evidence = artifact, PendingReview = null };

    internal static string ImageDigest { get; } = Convert.ToHexStringLower(
        SHA256.HashData(File.ReadAllBytes(typeof(AssuranceDefinition).Assembly.Location)));

    internal static WorkflowActivationCatalog Activation(CompiledService service, RuntimeBindings bindings)
    {
        var workers = service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, ImageDigest,
            ComponentDigest(job.Handler.Id), ComponentDigest(job.InputSchema), ComponentDigest(job.ResultSchema)));
        var activation = ActivationManifest.Create(service.Coordinator, service.Worker, ImageDigest,
            bindings.Bindings, bindings.Readers, workers, AssuranceJson.Element(new { }));
        return new WorkflowActivationCatalog(new WorkflowActivation(activation, service, bindings));
    }

    internal static string MessageDigest(string schema) => ProgramDefinition.Graph.Schemas.Single(entry => entry.Id == schema).Digest;

    internal static string ComponentDigest(string name) => AssuranceIdentity.Digest(ImageDigest, name);

    internal sealed class RuntimeBindings : IActivatedContinuationBindings, Bifrost.Durable.Workflow.IDurableResultReader
    {
        public string ArtifactDigest => ImageDigest;

        public ImmutableArray<ActivationComponent> Bindings => [];

        public ImmutableArray<ActivationComponent> Readers { get; } = RoleArtifacts.Requirements(ProgramDefinition.Coordinator).SchemaIds
            .Order(StringComparer.Ordinal).Select(schema => new ActivationComponent(schema, ComponentDigest(schema))).ToImmutableArray();

        public bool Accepts(string schema, string readerDigest, JsonElement value)
        {
            if (schema is not (ResultSchema or RepairFinding.ResultSchema) || readerDigest != ComponentDigest(schema))
            {
                return false;
            }

            try
            {
                if (schema == RepairFinding.ResultSchema &&
                    (value.ValueKind != JsonValueKind.Object || !value.TryGetProperty("artifact", out value)))
                {
                    return false;
                }

                _ = WireJson.Deserialize<ArtifactRefV1>(Encoding.UTF8.GetBytes(value.GetRawText()));
                return true;
            }
            catch (JsonException)
            {
                return false;
            }
        }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            throw new InvalidOperationException($"The portable program must evaluate {binding.Id}.");
    }
}

internal static class AssuranceJson
{
    internal static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web)
    {
        TypeInfoResolver = new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver(),
    };

    internal static JsonSerializerOptions State { get; } = new(Options)
    {
        Converters = { new PortableInstantConverter() },
    };

    internal static JsonSerializerOptions WorkerWire { get; } = new(Options)
    {
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault,
        Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() },
    };

    internal static T Read<T>(JsonElement value) => value.Deserialize<T>(Options) ??
        throw new JsonException("A typed PR Assurance value is required.");

    internal static JsonElement Element<T>(T value) => JsonSerializer.SerializeToElement(value, Options);
}

internal static class AssuranceIdentity
{
    internal static string Digest(params string[] parts)
    {
        var value = new StringBuilder();
        foreach (var part in parts)
        {
            value.Append(part.Length.ToString(System.Globalization.CultureInfo.InvariantCulture)).Append(':').Append(part);
        }

        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value.ToString())));
    }
}

/// <summary>The authenticated pull request revision and policy reviewed by the worker.</summary>
public sealed record ReviewSnapshot(string Tenant, long Installation, string Repository, int Pull, string Head, string Base, string Policy, long Generation)
{
    internal string ReviewOperation() => "review." + this.IdentityDigest();

    internal string RepairOperation() => "repair." + AssuranceIdentity.Digest(this.IdentityDigest(), RepairFinding.Finding);

    internal string IdentityDigest() => AssuranceIdentity.Digest(this.Scope,
        this.Generation.ToString(System.Globalization.CultureInfo.InvariantCulture), this.Head, this.Base, this.Policy);

    internal string Scope => ScopeFor(this.Tenant, this.Installation, this.Repository, this.Pull);

    internal static string ScopeFor(string tenant, long installation, string repository, int pull) => "pr." +
        AssuranceIdentity.Digest(tenant, installation.ToString(System.Globalization.CultureInfo.InvariantCulture), repository,
            pull.ToString(System.Globalization.CultureInfo.InvariantCulture));
}

internal sealed record ReviewState(
    ReviewSnapshot Snapshot, string Summary, DateTimeOffset Deadline, string Operation, ArtifactRefV1? Evidence = null, string? PendingReview = null)
{
    public DateTimeOffset? ReceivedAt { get; init; }
}

internal sealed record ReviewRequest(ReviewSnapshot Snapshot, string Summary);

internal sealed record ReviewEvidence(ReviewSnapshot Snapshot, ImmutableArray<string> Observations);

internal sealed record AssuranceEvent(string Repository, int Pull, string Head, string Base, string Policy, long Generation, string Summary, DateTimeOffset Deadline, DateTimeOffset ReceivedAt);

internal sealed class AssuranceAuthority
{
    private readonly ImmutableHashSet<string> repositories;
    private readonly ImmutableHashSet<string> grants;

    internal AssuranceAuthority(string tenant, long installation, IEnumerable<string> repositories, IEnumerable<string> grants)
    {
        _ = new OperationKey(tenant);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(installation);
        this.Tenant = tenant;
        this.Installation = installation;
        this.repositories = repositories.Select(RepositoryName).ToImmutableHashSet(StringComparer.Ordinal);
        this.grants = grants.ToImmutableHashSet(StringComparer.Ordinal);
    }

    internal string Tenant { get; }

    internal long Installation { get; }

    internal string RequireRepository(string repository, string grant)
    {
        var normalized = RepositoryName(repository);
        if (!this.repositories.Contains(normalized) || !this.grants.Contains(grant))
        {
            throw new UnauthorizedAccessException("The installation and repository grant do not authorize this operation.");
        }

        return normalized;
    }

    internal static string RepositoryName(string repository)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(repository);
        var parts = repository.Split('/');
        if (parts.Length != 2 || parts.Any(part => part.Length is < 1 or > 100 || part is "." or ".." ||
            part.Any(character => !char.IsAsciiLetterOrDigit(character) && character is not ('.' or '_' or '-'))))
        {
            throw new ArgumentException("Repository must use an owner/name identifier.", nameof(repository));
        }

        return repository.ToLowerInvariant();
    }
}
