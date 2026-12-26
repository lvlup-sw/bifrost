using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Agents.Workers;
using Bifrost.AspNetCore;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed record ParityAuthorization(string AuthorizationId);
public sealed record ParityDecline(string Reason);
public sealed record ParityReview(string ReviewId);

[JsonConverter(typeof(ParityPaymentConverter))]
#if NET11_0_OR_GREATER
public union ParityPayment(ParityAuthorization, ParityDecline, ParityReview);
#else
public readonly record struct ParityPayment(object Value);
#endif

public sealed class ParityPaymentConverter() : WorkflowUnionConverter<ParityPayment>(
    static payment => payment.Value,
    Define("authorized", "payment.authorized.v1", ParityJson.Default.ParityAuthorization,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.AuthorizationId)),
    Define("declined", "payment.declined.v1", ParityJson.Default.ParityDecline,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.Reason)),
    Define("requires-review", "payment.requires-review.v1", ParityJson.Default.ParityReview,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.ReviewId)));

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, RespectRequiredConstructorParameters = true,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(ParityAuthorization))]
[JsonSerializable(typeof(ParityDecline))]
[JsonSerializable(typeof(ParityReview))]
[JsonSerializable(typeof(ParityPayment))]
[JsonSerializable(typeof(ParityOrder))]
[JsonSerializable(typeof(int))]
internal sealed partial class ParityJson : JsonSerializerContext;

public sealed record ParityOrder(int Id, DateTimeOffset Deadline, ParityPayment Decision, string Status);

[Service("parity")]
[IncludesWorkflow<ParityPay>]
[IncludesWorkflow<ParityInvoice>]
public static partial class ParityBilling
{
    public static Pool Billing { get; } = new("billing");
    public static Job<int, ParityPayment> Charge { get; } = new("charge", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "payment.decision.v1",
        Pool = Billing,
        HandlerKey = "charge",
    };
}

[Workflow("pay", 1, "order.v1")]
public sealed class ParityPay : Workflow<ParityOrder>
{
    public enum Destination
    {
        Accept,
        Decline,
        Review,
    }

    public override WorkflowPlan<ParityOrder> Flow =>
    [
        Dispatch(ParityBilling.Charge, static s => s.Id, static s => s.Deadline,
            static (s, payment) => s with { Decision = payment },
            onFailure: static (s, _) => s with { Status = "failed" },
            onCancelled: static (s, _) => s with { Status = "cancelled" },
            onSuperseded: static (s, _) => s with { Status = "superseded" },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        Branch("decision", Choose,
        [
            When(Destination.Accept, "authorized", [Step("approve", static s => s with { Status = "approved" }), Finish("paid")]),
            When(Destination.Decline, "declined", [Step("refuse", static s => s with { Status = "declined" }), Finish("refused")]),
            When(Destination.Review, "requires-review", [Step("refer", static s => s with { Status = "manual" }), Finish("manual")]),
        ]),
    ];

    private static Destination Choose(ParityOrder order) =>
#if NET11_0_OR_GREATER
        order.Decision switch
#else
        order.Decision.Value switch
#endif
    {
        ParityAuthorization => Destination.Accept,
        ParityDecline => Destination.Decline,
        ParityReview => Destination.Review,
        _ => (Destination)(-1),
    };
}

[Workflow("invoice", 1, "order.v1")]
public sealed class ParityInvoice : Workflow<ParityOrder>
{
    public override WorkflowPlan<ParityOrder> Flow =>
    [
        Dispatch(ParityBilling.Charge, static s => s.Id, static s => s.Deadline,
            static (s, payment) => s with { Decision = payment },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        AwaitSignal<int>("capture", "payment.captured", "durable.value",
            static (s, amount) => s with { Status = amount == 50 ? "paid" : "disputed" },
            timeout: TimeSpan.FromMilliseconds(100), onTimedOut: static s => s with { Status = "overdue" }),
        Finish("settled"),
    ];
}

public sealed record ProbeReviewAssessed(Guid EmissionId, WorkflowRunIdentity Run, OutcomeNotification? Outcome, int Result) : IWorkflowTerminalMessage;

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class ParityBindings : IContinuationBindings, IDurableResultReader
    {
        private readonly ParityBillingContinuationBindings generated = new(JsonSerializerOptions.Web);

        public List<string> Calls { get; } = [];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args)
        {
            this.Calls.Add(binding.Id);
            return this.generated.Invoke(binding, args);
        }

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            readerDigest == Digest(Schema) && schema switch
            {
                "payment.decision.v1" => result.Deserialize(ParityJson.Default.ParityPayment).Value is not null,
                Schema => result.TryGetInt32(out _),
                _ => false,
            };
    }

    private static ParityOrder NewOrder() =>
        new(42, DateTimeOffset.UtcNow.AddMinutes(5), new(new ParityReview("pending")), "open");

    private static ProbeReviewAssessed Assess(int state, CompletionReceipt receipt)
    {
        var run = TerminalEmissionProbe.Run(receipt);
        var outcome = receipt.InvocationId is { } invocation && receipt.WorkId is { } work && receipt.OutcomeRevision is { } revision
            ? new OutcomeNotification(new(run.Tenant, run.Scope, run.Generation, invocation), work, revision) : null;
        return new(receipt.EmissionId, run, outcome, state);
    }

    private static int ForkZ(int seed) => seed + 10;

    private static int ForkA(int seed) => seed + 20;

    private static bool IsPositive(int value) => value > 0;

    private static int ChildInput(int parent) => parent + 10;

    private static int ChildCompletion(int parent, int child) => parent + child;

    private static CompiledService CompileChildWorkflow(bool approval = false, TimeSpan? delay = null)
    {
        var definition = Service.Create("durable-child-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var child = definition.Workflow("child", 1, number);
        if (approval)
        {
            child.Approval("approve-child", "review.accept", "done", "done").End("done");
        }
        else
        {
            child.Dispatch("child-work", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));
        }

        var parent = definition.Workflow("flow", 1, number);
        if (delay is { } duration)
        {
            parent.Sleep("defer-child", duration, "call-child");
        }

        parent.Subworkflow("call-child", child, "durable.child.input", ChildInput,
                "durable.child.completion", ChildCompletion, "after-child")
            .Dispatch("after-child", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }

    private static CompiledService CompileThreeStepWorkflow()
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static CompiledService CompileConsecutiveSignalWorkflow()
    {
        var service = Service.Create("durable-sleep-signal");
        var pool = service.Pool("logical");
        var schema = new Schema<int>(Schema);
        var prepareJob = service.Job("prepare-job", 1, schema, schema).In(pool).Handler("worker.prepare");
        var settleJob = service.Job("settle-job", 1, schema, schema).In(pool).Handler("worker.settle");
        service.Workflow("flow", 1, schema)
            .Dispatch(
                "prepare",
                prepareJob,
                d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta, "await-first"))
            .Signal("await-first", "payment.captured", schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "await-second")
            .Signal("await-second", "payment.captured", schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "settle")
            .Dispatch(
                "settle",
                settleJob,
                d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static CompiledService CompileDurableSleepAndSignalWorkflow(bool includeSignal, string? timedOutTarget = null)
    {
        var service = Service.Create("durable-sleep-signal");
        var pool = service.Pool("logical");
        var schema = new Schema<int>(Schema);
        var prepareJob = service.Job("prepare-job", 1, schema, schema).In(pool).Handler("worker.prepare");
        var settleJob = service.Job("settle-job", 1, schema, schema).In(pool).Handler("worker.settle");

        var wf = service.Workflow("flow", 1, schema);
        if (includeSignal)
        {
            wf.Dispatch(
                "prepare",
                prepareJob,
                d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta, "await-capture"))
              .Signal(
                "await-capture",
                "payment.captured",
                schema,
                "ss.on-signal",
                ApplySleepSignalDelta,
                signaled: "settle",
                timedOut: timedOutTarget,
                onTimedOutBinding: "ss.on-timeout",
                onTimedOut: NegateSleepSignalState,
                policy: static p => p.Timeout(TimeSpan.FromMinutes(10)))
              .Dispatch(
                "settle",
                settleJob,
                d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
            if (timedOutTarget is not null)
            {
                wf.End(timedOutTarget);
            }
        }
        else
        {
            wf.Sleep("dynamic-sleep", "ss.duration", SelectSleepDuration, "settle")
              .Dispatch(
                "settle",
                settleJob,
                d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
        }

        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static int ProjectSleepSignalRequest(int state) => state;

    private static DateTimeOffset SelectSleepSignalDeadline(int state) => DateTimeOffset.UnixEpoch;

    private static int ApplySleepSignalDelta(int state, int delta) => state + delta;

    private static int NegateSleepSignalState(int state) => -state;

    private static TimeSpan SelectSleepDuration(int state) => TimeSpan.FromMilliseconds(120);

    private static JsonElement InvokeSleepAndSignalBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "ss.req" => args[0],
            "ss.dl" => context.Facts,
            "ss.add" => Json(args[0].GetInt32() + args[1].GetInt32()),
            "ss.on-signal" => Json(args[0].GetInt32() + args[1].GetInt32()),
            "ss.on-timeout" => Json(-args[0].GetInt32()),
            "ss.duration" => JsonSerializer.SerializeToElement(TimeSpan.FromMilliseconds(120).ToString("c", CultureInfo.InvariantCulture)),
            _ => throw new InvalidOperationException($"Unknown sleep/signal fixture binding '{binding.Id}'."),
        };

    private static async Task MarkSearchRunFailedAsync(Fixture fixture, WorkflowRunDocument document)
    {
        await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_server.workflow_run
            SET status = 'Failed', current_node = NULL, updated_at = clock_timestamp()
            WHERE service_schema = $1 AND tenant = $2 AND run_id = $3
            """,
            fixture.Documents.Options.DatabaseSchemaName,
            document.Run.Tenant,
            document.Id);
    }

    private static Task<WorkflowApprovalDocument?> ReadApprovalAsync(Fixture fixture, Guid id) =>
        EmbeddedWorkflowKernelStore.TryFindKernelApprovalDocumentAsync(
            fixture.Database,
            fixture.Documents.Options.DatabaseSchemaName,
            id,
            CancellationToken.None);

    private sealed record LeasedVisit(DispatchAddress Address, Guid WorkId, Guid LeaseId);

    private static async Task<LeasedVisit> LeaseNewVisitAsync(Fixture fixture, int input, TimeSpan? duration = null)
    {
        var intent = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(input), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(intent.Address.Tenant, receipt.WorkId, duration))!;
        return new(intent.Address, receipt.WorkId, lease.LeaseId);
    }

    private static async Task<OutcomeNotification> CompleteDispatchAsync(
        Fixture fixture,
        DispatchIntent intent,
        bool succeeded,
        int resultValue)
    {
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(intent.Run.Tenant, receipt.WorkId))!;
        var outcome = succeeded
            ? new AllocationOutcome(AllocationOutcomeKind.Succeeded)
            : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "simulated failure");
        var payload = succeeded ? new DurableTypedResult(Schema, Json(resultValue)) : null;
        var committed = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, payload);
        return new OutcomeNotification(intent.Address, receipt.WorkId, committed.Receipt!.Revision);
    }

    private static JsonElement InferencePins() => JsonSerializer.SerializeToElement(new
    {
        workerInference = new Dictionary<string, object>
        {
            ["execute@1"] = new { model = "model-v1", indexVersion = "index-v3", retrievalProfile = "notes-lexical-v1" },
        },
    });

    private static AgentWorker<int, string, int> CreateInferenceWorker(
        CompiledJobIdentity job, FixtureInferenceSource source, bool complete = true, string model = "model-v1") =>
        new(AgentWorkerBinding.FromManifest(Compile().Worker, new(job.Job, job.Version)), new FixtureInferenceProvider(complete, model), new AgentLimits { EvidenceItems = 2, EvidenceBytes = 4096, ToolCalls = 0 },
            (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string)),
            (JsonTypeInfo<int>)JsonSerializerOptions.Default.GetTypeInfo(typeof(int)), [source]);

    private sealed class FixtureInferenceAuthority : IDurableInferenceAuthority
    {
        public ValueTask<string?> FindAdmittedActorAsync(
            WorkflowTransactionContext context, DispatchIntent intent, Guid workId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>(intent.Run.Tenant == "tenant-test" ? "admitted" : null);
    }

    private sealed class FixtureInferenceProvider(bool complete, string model) : IAgentProvider<int, string, int>
    {
        public string ModelId => model;

        public ValueTask<AgentInferenceResult<int>> InferAsync(AgentContext<int, string> context, CancellationToken cancellationToken) =>
            ValueTask.FromResult<AgentInferenceResult<int>>(complete ? new AgentFinal<int>(context.Input) : new AgentIncomplete<int>("paused"));
    }

    private sealed class FixtureInferenceSource : IAgentEvidenceSource<int, string>
    {
        public string Index { get; set; } = "index-v3";

        public string Revision { get; set; } = "immutable-v1";

        public async IAsyncEnumerable<AgentEvidence<string>> ReadAsync(
            AgentEvidenceRequest<int> request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield return new("readable note", "notes/document", this.Revision, this.Index, "notes-lexical-v1");
        }
    }

    private sealed class ParityAuthority : IRemoteWorkflowWorkStopAccess, IRemoteWorkflowActionAuditAccess, IWorkflowWorkRerunAccess,
        IRemoteWorkflowWorkReviewAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, RemoteJobReviewOutcome outcome,
            string reason, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, decisionId, ct);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, rerun.DecisionId, ct);

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && principal.ActorId == "producer");

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, decisionId, ct);
    }

    private sealed class FixtureLegacyStatusAliases(JobKeyV1 job, string pool) : ILegacyWorkStatusAliasResolver
    {
        public bool Allowed { get; set; } = true;

        public ValueTask<LegacyWorkStatusTarget?> ResolveAsync(JobHttpPrincipal principal, string alias, CancellationToken cancellationToken) =>
            ValueTask.FromResult<LegacyWorkStatusTarget?>(this.Allowed ? alias switch
            {
                "invoice-v2" => new(job, pool),
                "incorrect-pool" => new(job, "unrelated-pool"),
                "incorrect-job" => new(job with { Version = job.Version + 1 }, pool),
                _ => null,
            } : null);
    }

    private static void RequireTool()
    {
        if (!File.Exists(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_TOOL")))
        {
            Skip.Test("Provide the packaged bifrost-recovery binary.");
        }
    }

    private static async Task<(int Exit, string Text)> ToolAsync(bool authorized, params string[] arguments)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_TOOL")!)
        {
            RedirectStandardOutput = true, UseShellExecute = false, StandardOutputEncoding = Encoding.UTF8,
        };
        foreach (var item in arguments)
        {
            start.ArgumentList.Add(item);
        }

        start.Environment["BIFROST_OPERATOR_TOKEN"] = authorized ? "diagnostic-test" : "reader";
        using var process = Process.Start(start)!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        try
        {
            var output = await process.StandardOutput.ReadToEndAsync(timeout.Token);
            await process.WaitForExitAsync(timeout.Token);
            return (process.ExitCode, output);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }

            await process.WaitForExitAsync();
        }
    }

    private static string AuditPath(JobKeyV1 job, Guid work, Guid decision) =>
        $"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{work:N}/actions/{decision:N}";

    private sealed class FixtureAuditAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowActionAuditAccess
    {
        public bool VisitReadAllowed { get; set; } = true;

        public Guid? DeniedDecision { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" || (!submit && this.VisitReadAllowed && principal.ActorId == "different-actor"));

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.DeniedDecision != decisionId && principal.ActorId == "different-actor" && principal.TenantId == intent.Run.Tenant);
    }

    private sealed class FixtureRerunAccess : IExternalWorkRerunAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "operator" && principal.TenantId == intent.Run.Tenant);
    }

    private sealed class FixtureRerunEffectPlan : IWorkerEffectPlan
    {
        public bool AllowEffectFree { get; set; } = true;

        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => this.AllowEffectFree ? [] : null;
    }

    private sealed class FixtureWorkAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowSearchAccess
    {
        public string? AllowedScope { get; set; }

        public Guid? HiddenInvocation { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && IsAllowedActor(principal.ActorId) &&
                (submit || intent.InvocationId != this.HiddenInvocation));

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, JobKeyV1 job, string scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == "tenant-test" && IsAllowedActor(principal.ActorId) &&
                scope == this.AllowedScope && generation == 1 && job == new JobKeyV1("durable-proof", "execute", 1));

        private static bool IsAllowedActor(string actor) => actor is "producer" or "different-actor";
    }
}
