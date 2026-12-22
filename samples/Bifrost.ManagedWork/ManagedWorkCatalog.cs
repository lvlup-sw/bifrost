using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ManagedWork;

[Service("managed-work", Portable = true)]
[IncludesWorkflow(typeof(IndexWorkflow))]
internal static partial class ManagedWorkCatalog
{
    internal const string Tenant = "sample-tenant";
    internal const string DocumentTenant = "document.tenant";

    internal static Pool Documents { get; } = new("documents")
    {
        PerTenantConcurrency = 1,
        FairnessKey = new PoolKeySelector<DurableWork>("document.work", TenantKey),
    };

    internal static Job<DurableWork, string> IndexDocument { get; } = new("index-document", 1)
    {
        InputSchema = "document.work",
        ResultSchema = "document.result",
        Pool = Documents,
        HandlerKey = "document.index",
        Recovery = JobRecovery.Idempotent,
    };

    [Binding(DocumentTenant)]
    internal static string TenantKey(DurableWork work) => work.Tenant;
}

internal sealed record IndexState(DurableWork Work, DateTimeOffset Deadline, string? Completed = null, string? Review = null);

[Workflow("index", 1, "document.state")]
internal sealed class IndexWorkflow : WorkflowDefinition<IndexState>
{
    public override void Define(WorkflowRoute<IndexState> flow) => flow.StartWith(Index).FinishWith(Done);

    [Node("index-document")]
    public Dispatch<IndexState, DurableWork, string> Index { get; } = new()
    {
        Job = ManagedWorkCatalog.IndexDocument,
        Request = Request,
        OperationKey = Operation,
        AdmissionDeadline = Deadline,
        OnSuccess = Record,
        OnReviewRequired = Review,
    };

    [Node("done")]
    public End<IndexState> Done { get; } = new();

    [Binding("document.request")]
    internal static DurableWork Request(IndexState state) => state.Work;

    [Binding("document.operation")]
    internal static OperationKey Operation(IndexState state) => new(state.Work.OperationId);

    [Binding("document.deadline")]
    internal static DateTimeOffset Deadline(IndexState state) => state.Deadline;

    [Binding("document.review")]
    internal static IndexState Review(IndexState state, DispatchReviewRequired review) => state with { Review = review.Code };

    [Binding("document.record")]
    internal static IndexState Record(IndexState state, string result) => state with { Completed = result, Review = null };
}
