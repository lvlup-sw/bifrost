using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Strategos.Builders;
using Strategos.Services;
using Strategos.Services.Compilation;
using Bifrost.Contracts;
using Strategos.Execution.Continuation;

namespace Strategos.PrAssurance;

[Service(ServiceKey)]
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
        PendingCapacity = new(16, 1, 64),
    };

    internal static Services.Routes.Job<ReviewRequest, ArtifactRefV1> StaticReview { get; } =
        new(Job, 1, InputSchema, ResultSchema)
        {
            Pool = Reviews,
            HandlerKey = Handler,
            Recovery = JobRecovery.Idempotent,
        };

    internal static Services.Routes.Pool Repairs { get; } = new("repairs")
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new(8, 1, 32),
    };

    internal static Services.Routes.Job<RepairRequest, Patch> PreparePatch { get; } =
        new("prepare-patch", 1, RepairFinding.InputSchema, RepairFinding.ResultSchema)
        { Pool = Repairs, HandlerKey = "assurance.repair.run" };

    // The original fluent declaration remains an independent compatibility fixture.
    private static void DefineFluentBaseline(ServiceBuilder service, bool emit)
    {
        var reviews = service.Pool(Pool).PerTenantConcurrency(1).PendingCapacity(16, 1, 64);
        var review = service.Job(Job, 1, new Schema<ReviewRequest>(InputSchema), new Schema<ArtifactRefV1>(ResultSchema))
            .In(reviews).Handler(Handler).Recovery(JobRecovery.Idempotent);
        var workflow = service.Workflow(Flow, 1, new Schema<ReviewState>(StateSchema))
            .Dispatch("review", review, step => step
                .Request("assurance.request", Request)
                .Operation("assurance.operation", Operation)
                .Deadline("assurance.deadline", Deadline)
                .OnSuccess("assurance.select-evidence", SelectEvidence, "done"));
        if (emit)
        {
            workflow.End("done", "assurance.emit-review-assessed", new Schema<ReviewAssessed>(AssuranceCaseHandler.Assessed), 1, ReviewGeneration.Assess);
        }
        else
        {
            workflow.End("done");
        }
    }

    private static CompiledService CompileFluentBaseline()
    {
        var builder = Service.Create(ServiceKey);
        DefineFluentBaseline(builder, emit: false);
        var original = Require(ServiceCompiler.Compile(builder.Build()));
        var reviewOnly = Require(ServiceCompiler.CompileJson(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "review-only.bifrost.json"))));
        if (original.PortableJson != reviewOnly.PortableJson)
        {
            throw new InvalidOperationException("The original review workflow changed.");
        }

        builder = Service.Create(ServiceKey);
        DefineFluentBaseline(builder, emit: true);
        var repairs = builder.Pool("repairs").PerTenantConcurrency(1).PendingCapacity(8, 1, 32);
        var patch = builder.Job("prepare-patch", 1, new Schema<RepairRequest>(RepairFinding.InputSchema), new Schema<Patch>(RepairFinding.ResultSchema))
            .In(repairs).Handler("assurance.repair.run");
        builder.Workflow("repair-finding", 1, new Schema<RepairState>(RepairFinding.StateSchema))
            .Approval("authorize-repair", RepairFinding.SpendGrant, "prepare-patch", "closed-without-change", p => p.Timeout(TimeSpan.FromHours(24)))
            .Dispatch("prepare-patch", patch, d => d.Request("repair.request", RepairFinding.BuildRequest)
                .Operation("repair.operation", RepairFinding.Operation).Deadline("repair.deadline", RepairFinding.Deadline)
                .OnSuccess("repair.attach-patch", RepairFinding.AttachPatch, "approve-patch"))
            .Approval("approve-patch", RepairFinding.ApplyGrant, "publication-authorized", "closed-without-change", p => p.Timeout(TimeSpan.FromHours(24)))
            .End("publication-authorized", "assurance.emit-patch-authorized", new Schema<PatchAuthorized>(AssuranceCaseHandler.Authorized), 1, RepairFinding.AuthorizePatch)
            .End("closed-without-change", "assurance.emit-repair-closed", new Schema<RepairClosed>(AssuranceCaseHandler.Closed), 1, RepairFinding.Close);
        return Require(ServiceCompiler.Compile(builder.Build()));
    }

    internal static CompiledService CheckDefinition()
    {
        var csharp = CompileFluentBaseline();
        var portable = Require(ServiceCompiler.CompileJson(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "assurance.bifrost.json"))));
        if (CompiledService.PortableJson != csharp.PortableJson || csharp.Digest != portable.Digest || RoleArtifacts.Write(csharp.Coordinator) != RoleArtifacts.Write(portable.Coordinator) ||
            RoleArtifacts.Write(csharp.Dispatcher) != RoleArtifacts.Write(portable.Dispatcher) ||
            RoleArtifacts.Write(csharp.Worker) != RoleArtifacts.Write(portable.Worker))
        {
            throw new InvalidOperationException("PR Assurance C# and portable definition artifacts differ.");
        }

        var generated = Strategos.Generated.ServiceCatalog.For(ServiceKey);
        if (generated.GraphDigest != csharp.Digest || generated.Role != "Coordinator" ||
            generated.ManifestJson != RoleArtifacts.Write(csharp.Coordinator) ||
            generated.RequirementsJson != RoleArtifacts.Write(RoleArtifacts.Requirements(csharp.Coordinator)))
        {
            throw new InvalidOperationException("The source analyzer and portable PR Assurance declaration differ.");
        }

        return CompiledService;
    }

    internal static WorkflowRunIdentity Run(ReviewSnapshot snapshot, string graphDigest) =>
        new(snapshot.Tenant, snapshot.Scope, snapshot.Generation, new VersionedKey(Flow, 1), graphDigest);

    private static CompiledService Require(ServiceCompilation result) => result.Service ??
        throw new InvalidOperationException(string.Join("\n", result.Diagnostics));

    [Services.Routes.Binding("assurance.request")]
    internal static ReviewRequest Request(ReviewState state) => new(state.Snapshot, state.Summary);

    [Services.Routes.Binding("assurance.operation")]
    internal static OperationKey Operation(ReviewState state) => new("review." + state.Snapshot.IdentityDigest());

    [Services.Routes.Binding("assurance.deadline")]
    internal static DateTimeOffset Deadline(ReviewState state) => state.Deadline;

    [Services.Routes.Binding("assurance.select-evidence")]
    internal static ReviewState SelectEvidence(ReviewState state, ArtifactRefV1 artifact) => state with { Evidence = artifact };

    internal static string ImageDigest { get; } = Convert.ToHexStringLower(
        SHA256.HashData(File.ReadAllBytes(typeof(AssuranceDefinition).Assembly.Location)));

    internal static WorkflowActivationCatalog Activation(CompiledService service, RuntimeBindings bindings)
    {
        var workers = service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, ImageDigest,
            ComponentDigest(job.Handler.Id), ComponentDigest(job.InputSchema), ComponentDigest(job.ResultSchema)));
        var activation = ActivationManifest.Create(service.Coordinator, service.Worker, ImageDigest,
            bindings.Bindings, bindings.Readers, workers, AssuranceJson.Element(new { }));
        return new WorkflowActivationCatalog(new WorkflowActivation(activation, service.Coordinator, bindings));
    }

    internal static string ComponentDigest(string name) => AssuranceIdentity.Digest(ImageDigest, name);

    internal sealed class RuntimeBindings : IActivatedContinuationBindings, Strategos.Durable.Workflow.IDurableResultReader
    {
        internal static HostRegistration Registration { get; } = new(HostExecutionMode.Durable,
            [
                new("assurance.request", [StateSchema], InputSchema),
                new("assurance.operation", [StateSchema], PlatformSchemas.OperationKey),
                new("assurance.deadline", [StateSchema], PlatformSchemas.Instant),
                new("assurance.select-evidence", [StateSchema, ResultSchema], StateSchema),
                new("assurance.emit-review-assessed", [StateSchema, TerminalEmission.ReceiptSchema], AssuranceCaseHandler.Assessed),
                new("assurance.emit-patch-authorized", [RepairFinding.StateSchema, TerminalEmission.ReceiptSchema], AssuranceCaseHandler.Authorized),
                new("assurance.emit-repair-closed", [RepairFinding.StateSchema, TerminalEmission.ReceiptSchema], AssuranceCaseHandler.Closed),
                new("repair.request", [RepairFinding.StateSchema], RepairFinding.InputSchema),
                new("repair.operation", [RepairFinding.StateSchema], PlatformSchemas.OperationKey),
                new("repair.deadline", [RepairFinding.StateSchema], PlatformSchemas.Instant),
                new("repair.attach-patch", [RepairFinding.StateSchema, RepairFinding.ResultSchema], RepairFinding.StateSchema),
            ],
            [StateSchema, InputSchema, ResultSchema, RepairFinding.StateSchema, RepairFinding.InputSchema, RepairFinding.ResultSchema,
                PlatformSchemas.OperationKey, PlatformSchemas.Instant, TerminalEmission.ReceiptSchema, AssuranceCaseHandler.Assessed,
                AssuranceCaseHandler.Authorized, AssuranceCaseHandler.Closed], [TerminalEmission.Capability], []);

        public string ArtifactDigest => ImageDigest;

        public ImmutableArray<ActivationComponent> Bindings { get; } = Registration.Bindings
            .OrderBy(binding => binding.Id, StringComparer.Ordinal).Select(binding => new ActivationComponent(binding.Id, ComponentDigest(binding.Id)))
            .ToImmutableArray();

        public ImmutableArray<ActivationComponent> Readers { get; } = Registration.SchemaIds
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

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context)
        {
            if (binding.InputSchemas is [RepairFinding.StateSchema, ..] && !arguments.IsDefaultOrEmpty)
            {
                var repair = AssuranceJson.Read<RepairState>(arguments[0]);
                return binding.Id switch
                {
                    "assurance.emit-patch-authorized" => AssuranceJson.Element(RepairFinding.AuthorizePatch(repair, AssuranceJson.Read<CompletionReceipt>(arguments[1]))),
                    "assurance.emit-repair-closed" => AssuranceJson.Element(RepairFinding.Close(repair, AssuranceJson.Read<CompletionReceipt>(arguments[1]))),
                    "repair.request" when binding.InputSchemas.Length == 1 && binding.OutputSchema == RepairFinding.InputSchema => AssuranceJson.Element(RepairFinding.BuildRequest(repair)),
                    "repair.operation" when binding.InputSchemas.Length == 1 && binding.OutputSchema == PlatformSchemas.OperationKey => AssuranceJson.Element(RepairFinding.Operation(repair).Value),
                    "repair.deadline" when binding.InputSchemas.Length == 1 && binding.OutputSchema == PlatformSchemas.Instant => AssuranceJson.Element(RepairFinding.Deadline(repair)),
                    "repair.attach-patch" when binding.InputSchemas is [RepairFinding.StateSchema, RepairFinding.ResultSchema] && binding.OutputSchema == RepairFinding.StateSchema => AssuranceJson.Element(RepairFinding.AttachPatch(repair, AssuranceJson.Read<Patch>(arguments[1]))),
                    _ => throw new InvalidOperationException("No matching repair binding."),
                };
            }

            if (arguments.IsDefaultOrEmpty || binding.InputSchemas[0] != StateSchema)
            {
                throw new InvalidOperationException("The PR Assurance state binding does not match its contract.");
            }

            var state = AssuranceJson.Read<ReviewState>(arguments[0]);
            return binding.Id switch
            {
                "assurance.emit-review-assessed" => AssuranceJson.Element(ReviewGeneration.Assess(state, AssuranceJson.Read<CompletionReceipt>(arguments[1]))),
                "assurance.request" when binding.InputSchemas.Length == 1 && binding.OutputSchema == InputSchema =>
                    AssuranceJson.Element(Request(state)),
                "assurance.operation" when binding.InputSchemas.Length == 1 && binding.OutputSchema == PlatformSchemas.OperationKey =>
                    AssuranceJson.Element(Operation(state).Value),
                "assurance.deadline" when binding.InputSchemas.Length == 1 && binding.OutputSchema == PlatformSchemas.Instant =>
                    AssuranceJson.Element(Deadline(state)),
                "assurance.select-evidence" when binding.InputSchemas is [StateSchema, ResultSchema] && binding.OutputSchema == StateSchema =>
                    AssuranceJson.Element(SelectEvidence(state, AssuranceJson.Read<ArtifactRefV1>(arguments[1]))),
                _ => throw new InvalidOperationException("No matching PR Assurance binding."),
            };
        }
    }
}

internal static class AssuranceJson
{
    internal static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web)
    {
        TypeInfoResolver = new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver(),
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
    internal string IdentityDigest() => AssuranceIdentity.Digest(this.Scope,
        this.Generation.ToString(System.Globalization.CultureInfo.InvariantCulture), this.Head, this.Base, this.Policy);

    internal string Scope => ScopeFor(this.Tenant, this.Installation, this.Repository, this.Pull);

    internal static string ScopeFor(string tenant, long installation, string repository, int pull) => "pr." +
        AssuranceIdentity.Digest(tenant, installation.ToString(System.Globalization.CultureInfo.InvariantCulture), repository,
            pull.ToString(System.Globalization.CultureInfo.InvariantCulture));
}

internal sealed record ReviewState(ReviewSnapshot Snapshot, string Summary, DateTimeOffset Deadline, ArtifactRefV1? Evidence = null)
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
