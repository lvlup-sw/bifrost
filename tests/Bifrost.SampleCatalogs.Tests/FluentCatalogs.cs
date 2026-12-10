using System.Globalization;
using AgenticCoder;
using AgenticCoder.State;
using ContentPipeline.State;
using MultiModelRouter;
using MultiModelRouter.State;
using Bifrost.AgentFramework;
using Bifrost.Builders;
using Bifrost.EntityFrameworkCore;
using Bifrost.ManagedWork;
using Bifrost.Services;

namespace Bifrost.SampleCatalogs.Tests;

// These declarations preserve the catalogs that the pre-migration executables constructed at startup.
internal static class FluentCatalogs
{
    internal static ServiceBuilder AgenticCoder()
    {
        var service = Service.Create("agentic-coder");
        var pool = service.Pool("coding").PerTenantConcurrency(1);
        var state = new Schema<CoderState>("coder.state");
        foreach (var name in new[] { "analyze", "plan", "generate", "test", "review", "complete" })
        {
            service.Job(name, 1, state, state).In(pool).Handler($"coder.{name}");
        }

        return service;
    }

    internal static ServiceBuilder CoderWorkflow()
    {
        var service = Service.Create("agentic-coder");
        var pool = service.Pool("coding").PerTenantConcurrency(1);
        var state = new Schema<CoderState>("coder.state");
        var route = service.Workflow("agentic-coder", 1, new Schema<CoderRun>("coder.run.v1")).Entry("analyze");
        foreach (var (job, successor) in new[]
        {
            ("analyze", "plan"), ("plan", "refinement"), ("generate", "test"), ("test", "review"),
            ("review", "refinement"), ("complete", "done"),
        })
        {
            var work = service.Job(job, 1, state, state).In(pool).Handler($"coder.{job}");
            route.Dispatch(job, work, dispatch => dispatch.Request("coder.request", Request)
                .Deadline("coder.deadline", Deadline).OnSuccess("coder.apply-result", Apply, successor)
                .OnFailure("coder.step-failed", EndAfterFailure).OnCancelled("coder.step-cancelled", EndAfterCancellation)
                .OnReviewRequired("coder.await-review", AwaitReview));
        }

        route.Loop("refinement", 3, "coder.needs-refinement", NeedsRefinement, "generate", "human-review")
            .Approval("human-review", "coder.review", "record-approval", "record-rejection")
            .Step("record-rejection", "coder.mark-rejected", MarkRejected, "complete")
            .Step("record-approval", "coder.mark-approved", MarkApproved, "complete")
            .End("done");
        return service;
    }

    private static CoderState Request(CoderRun run) => run.State;

    private static DateTimeOffset Deadline(CoderRun run) => run.Deadline;

    private static CoderRun Apply(CoderRun run, CoderState state) => run with { State = state };

    private static CoderRun AwaitReview(CoderRun run, DispatchReviewRequired review) => run with { PendingReview = review.Code };

    private static CoderRun EndAfterFailure(CoderRun run, DispatchFailure failure) => run with { PendingReview = null };

    private static CoderRun EndAfterCancellation(CoderRun run, DispatchCancellation cancellation) => run with { PendingReview = null };

    private static bool NeedsRefinement(CoderRun run) => run.State.LatestTestResults?.Passed != true;

    private static CoderRun MarkRejected(CoderRun run) => run with { State = run.State with { HumanApproved = false } };

    private static CoderRun MarkApproved(CoderRun run) => run with { State = run.State with { HumanApproved = true } };

    internal static ServiceBuilder ContentPipeline()
    {
        var service = Service.Create("content-pipeline");
        var pool = service.Pool("editorial").PerTenantConcurrency(1);
        var state = new Schema<ContentState>("content-pipeline.state");
        foreach (var name in new[] { "generate-draft", "ai-review", "await-approval", "publish", "unpublish" })
        {
            service.Job(name, 1, state, state).In(pool).Handler(name);
        }

        return service;
    }

    internal static ServiceBuilder MultiModelRouter()
    {
        var service = Service.Create("multi-model-router");
        var pool = service.Pool("routing").PerTenantConcurrency(1);
        var state = new Schema<RouterState>("router.state");
        service.Job("answer", 1, new Schema<string>("router.query"), new Schema<RouterAnswer>("router.answer")).In(pool).Handler("router.answer");
        service.Job("feedback", 1, state, state).In(pool).Handler("router.feedback");
        return service;
    }

    internal static ServiceBuilder AgentFramework()
    {
        var service = Service.Create("agent-turns");
        var input = new Schema<AgentTurn>("agent-turn.request");
        var pool = service.Pool("sessions").PerTenantConcurrency(4).FairnessKey("session-id", input, ConversationKey);
        service.Job("turn", 1, input, new Schema<TurnResult>("agent-turn.result")).In(pool).Handler("agent.turn");
        return service;
    }

    internal static ServiceBuilder EntityFrameworkCore()
    {
        var service = Service.Create("ef-index");
        var input = new Schema<IndexDocument>("ef-index.request");
        var pool = service.Pool("documents").PerTenantConcurrency(2)
            .FairnessKey("document-id", input, DocumentKey);
        service.Job("index", 1, input, new Schema<IndexResult>("ef-index.result")).In(pool).Handler("ef-index.handler");
        return service;
    }

    internal static ServiceBuilder ManagedWork()
    {
        var service = Service.Create("managed-work");
        var input = new Schema<DurableWork>("document.work");
        var pool = service.Pool("documents").PerTenantConcurrency(1).FairnessKey("document.tenant", input, TenantKey);
        service.Job("index-document", 1, input, new Schema<string>("document.result")).In(pool).Handler("document.index");
        return service;
    }

    internal static ServiceBuilder RelaxedDispatch()
    {
        var service = Service.Create("relaxed-dispatch");
        var input = new Schema<string>("sample.request");
        var pool = service.Pool("requests").OrderBy(PoolOrdering.TenantRotationRelaxedPriority).PerTenantConcurrency(1);
        service.Job("process", 1, input, input).In(pool).Handler("sample.process");
        foreach (var name in new[] { "fifo-baseline", "exact-priority", "keyed", "keyed-priority" })
        {
            var diagnostic = service.Pool(name).OrderBy(PoolOrdering.TenantRotation);
            if (name is "keyed" or "keyed-priority")
            {
                diagnostic.PerTenantConcurrency(2).FairnessKey($"sample.{name}-route", input, ReadKey);
            }

            service.Job(name, 1, input, input).In(diagnostic).Handler($"sample.{name}");
        }

        return service;
    }

    private static string ConversationKey(AgentTurn turn) => turn.Session.SessionId;

    private static string DocumentKey(IndexDocument work) => work.DocumentId.ToString(CultureInfo.InvariantCulture);

    private static string TenantKey(DurableWork work) => work.Tenant;

    private static string ReadKey(string input) => input;
}
