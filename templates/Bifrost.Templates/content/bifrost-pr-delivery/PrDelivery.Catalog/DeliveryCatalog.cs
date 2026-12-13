using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

namespace PrDelivery.Catalog;

/// <summary>
/// The pr-delivery service: one pool of isolated fixers, the prepare-patch job and the deliver-pull-request workflow.
/// The Bifrost generator compiles this catalog into the service graph and its role manifests at build time.
/// </summary>
[Service(ServiceKey)]
[IncludesWorkflow<DeliverPullRequest>]
public static partial class DeliveryCatalog
{
    /// <summary>The service key.</summary>
    public const string ServiceKey = "pr-delivery";

    /// <summary>The schema of <see cref="DeliveryState"/>.</summary>
    public const string StateSchema = "delivery.state.v1";

    /// <summary>The schema of <see cref="PatchRequest"/>.</summary>
    public const string RequestSchema = "delivery.patch-request.v1";

    /// <summary>The schema of <see cref="Patch"/>.</summary>
    public const string PatchSchema = "delivery.patch.v1";

    /// <summary>The schema of <see cref="PatchReady"/>.</summary>
    public const string PatchReadySchema = "delivery.patch-ready.v1";

    /// <summary>The handler key of the prepare-patch job.</summary>
    public const string PrepareHandler = "delivery.prepare-patch";

    /// <summary>The terminal message contract of a finished run.</summary>
    public static MessageContract<PatchReady> PatchReadyMessage { get; } = new(PatchReadySchema, 1);

    /// <summary>The isolated fixers. One run for each pull request at a time.</summary>
    public static Pool Fixers { get; } = new("fixers")
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new() { Default = 16, Minimum = 1, Maximum = 64 },
    };

    /// <summary>The job that builds a patch for one revision in an isolated worker.</summary>
    public static Job<PatchRequest, Patch> PreparePatch { get; } = new("prepare-patch", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = PatchSchema,
        Pool = Fixers,
        HandlerKey = PrepareHandler,
        Recovery = JobRecovery.Idempotent,
    };

    /// <summary>The worker revision. Raise it when the handler changes, then build a new image and pin it.</summary>
    public const string WorkerRevision = "1";

    /// <summary>
    /// The digest that pins the worker executable. Every role computes it from the compiled graph and
    /// <see cref="WorkerRevision"/>, so the coordinator and the worker image agree without a shared build.
    /// </summary>
    public static string ArtifactDigest => field ??= DeliveryIdentity.Digest(ServiceKey, CompiledService.Digest, WorkerRevision);

    /// <summary>The PostgreSQL schemas of the workflow documents, messages and queues. The coordinator and the runner share them.</summary>
    public static DurableWorkflowSchemas Schemas { get; } = new()
    {
        Documents = "pr_delivery_documents",
        Messages = "pr_delivery_messages",
        Queues = "pr_delivery_queues",
    };

    /// <summary>
    /// The worker deployment manifest that the runner loads: it binds each job of this activation, for one tenant, to a
    /// worker image pinned by digest. Pin the SHA-256 of these bytes in the runner configuration.
    /// </summary>
    /// <param name="tenant">The tenant of the installation.</param>
    /// <param name="image">The worker image as <c>name@sha256:digest</c>.</param>
    /// <param name="workerIdentity">The container user, for example <c>65534:65534</c>.</param>
    public static byte[] WorkerDeployments(string tenant, string image, string workerIdentity = "65534:65534")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(image);
        var manifest = Activation(new()).Current.Manifest;
        var json = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower, WriteIndented = true };
        return JsonSerializer.SerializeToUtf8Bytes(new
        {
            contract = "bifrost-worker-deployments/v1",
            bindings = manifest.Workers.Select(executable => new
            {
                tenant,
                activation_id = manifest.Identity,
                executable,
                image,
                worker_identity = workerIdentity,
            }),
        }, json);
    }

    /// <summary>The digest of one activated component.</summary>
    public static string ComponentDigest(string name) => DeliveryIdentity.Digest(ArtifactDigest, name);

    /// <summary>The activation that the coordinator, the dispatcher, the runner and the worker share.</summary>
    public static WorkflowActivationCatalog Activation(RuntimeBindings bindings)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        var service = CompiledService;
        var workers = service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, ArtifactDigest,
            ComponentDigest(job.Handler.Id), ComponentDigest(job.InputSchema), ComponentDigest(job.ResultSchema)));
        var manifest = ActivationManifest.Create(service.Coordinator, service.Worker, ArtifactDigest,
            bindings.Bindings, bindings.Readers, workers, DeliveryJson.Element(new { }));
        return new WorkflowActivationCatalog(new WorkflowActivation(manifest, service.Coordinator, bindings));
    }

    /// <summary>Builds the job request from the run state.</summary>
    [Binding("delivery.request")]
    public static PatchRequest Request(DeliveryState state) => new(state.Revision, state.Files);

    /// <summary>One operation for each revision, so a retried dispatch reuses the same work.</summary>
    [Binding("delivery.operation")]
    public static OperationKey Operation(DeliveryState state) => new("patch." + state.Revision.Digest());

    /// <summary>The admission deadline that intake set.</summary>
    [Binding("delivery.deadline")]
    public static DateTimeOffset Deadline(DeliveryState state) => state.Deadline;

    /// <summary>
    /// Keeps the worker's patch when it belongs to the run's revision and edits only the files that intake gave the worker.
    /// Each edit names a given file once, carries the SHA-256 of its given content, and stays within the request limits.
    /// </summary>
    [Binding("delivery.attach-patch")]
    public static DeliveryState AttachPatch(DeliveryState state, Patch patch)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(patch);
        if (patch.Revision != state.Revision)
        {
            throw new InvalidOperationException("The patch belongs to another revision.");
        }

        var given = state.Files.ToDictionary(file => file.Path, StringComparer.Ordinal);
        var edited = new HashSet<string>(StringComparer.Ordinal);
        var edits = patch.Edits.IsDefault ? [] : patch.Edits;
        var refusal = DeliveryLimits.Refusal(state.Revision.Repository, state.Revision.Number, state.Revision.Head, state.Revision.Base,
            [.. edits.Select(edit => new SourceFile(edit.Path, edit.Content))]);
        if (edits.Length > 0 && refusal is not null)
        {
            throw new InvalidOperationException($"The patch is outside the request limits: {refusal}");
        }

        foreach (var edit in edits)
        {
            if (!edited.Add(edit.Path) || !given.TryGetValue(edit.Path, out var file) ||
                DeliveryIdentity.Sha256(file.Content) != edit.OriginalSha256)
            {
                throw new InvalidOperationException($"The patch edits {edit.Path}, which is not a given file with that content.");
            }
        }

        return state with { Patch = patch };
    }

    /// <summary>Records that the prepare-patch job waits for an operator review, so the run state shows the stop.</summary>
    [Binding("delivery.await-review")]
    public static DeliveryState AwaitReview(DeliveryState state, DispatchReviewRequired review)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(review);
        return state with { PendingReview = review.Code };
    }

    /// <summary>The runtime bindings and result readers of this activation.</summary>
    public sealed class RuntimeBindings : IActivatedContinuationBindings, IDurableResultReader
    {
        /// <summary>The bindings and schemas that the coordinator host registers.</summary>
        public static HostRegistration Registration { get; } = new(HostExecutionMode.Durable,
            [
                new("delivery.request", [StateSchema], RequestSchema),
                new("delivery.operation", [StateSchema], PlatformSchemas.OperationKey),
                new("delivery.deadline", [StateSchema], PlatformSchemas.Instant),
                new("delivery.attach-patch", [StateSchema, PatchSchema], StateSchema),
                new("delivery.await-review", [StateSchema, PlatformSchemas.ReviewRequired], StateSchema),
                new("delivery.emit-patch-ready", [StateSchema, TerminalEmission.ReceiptSchema], PatchReadySchema),
            ],
            [StateSchema, RequestSchema, PatchSchema, PatchReadySchema, PlatformSchemas.OperationKey, PlatformSchemas.Instant,
                PlatformSchemas.ReviewRequired, TerminalEmission.ReceiptSchema],
            [TerminalEmission.Capability], []);

        private readonly DeliveryCatalogContinuationBindings generated = new(DeliveryJson.Options);

        /// <inheritdoc/>
        public string ArtifactDigest => DeliveryCatalog.ArtifactDigest;

        /// <inheritdoc/>
        public ImmutableArray<ActivationComponent> Bindings { get; } = [.. Registration.Bindings
            .OrderBy(binding => binding.Id, StringComparer.Ordinal)
            .Select(binding => new ActivationComponent(binding.Id, ComponentDigest(binding.Id)))];

        /// <inheritdoc/>
        public ImmutableArray<ActivationComponent> Readers { get; } = [.. Registration.SchemaIds
            .Order(StringComparer.Ordinal)
            .Select(schema => new ActivationComponent(schema, ComponentDigest(schema)))];

        /// <summary>Accepts a worker result only when it is a patch of this activation.</summary>
        public bool Accepts(string schema, string readerDigest, JsonElement value)
        {
            if (schema != PatchSchema || readerDigest != ComponentDigest(schema))
            {
                return false;
            }

            try
            {
                var patch = DeliveryJson.Read<Patch>(value);
                return !patch.Edits.IsDefault && patch.Edits.All(edit => edit is not null &&
                    DeliveryLimits.IsRelativePath(edit.Path) && DeliveryLimits.IsSha256(edit.OriginalSha256) && edit.Content is not null);
            }
            catch (JsonException)
            {
                return false;
            }
        }

        /// <inheritdoc/>
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            this.generated.Invoke(binding, arguments);
    }
}
