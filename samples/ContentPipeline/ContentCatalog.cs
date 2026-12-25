using ContentPipeline.State;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace ContentPipeline;

[Service("content-pipeline", Portable = true)]
internal static partial class ContentCatalog
{
    private const string StateSchema = "content-pipeline.state";

    internal static Pool Editorial { get; } = new("editorial")
    {
        PerTenantConcurrency = 1,
    };

    internal static Job<ContentState, ContentState> GenerateDraft { get; } = new("generate-draft", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Editorial,
        HandlerKey = "generate-draft",
    };

    internal static Job<ContentState, ContentState> AiReview { get; } = new("ai-review", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Editorial,
        HandlerKey = "ai-review",
    };

    internal static Job<ContentState, ContentState> AwaitApproval { get; } = new("await-approval", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Editorial,
        HandlerKey = "await-approval",
    };

    internal static Job<ContentState, ContentState> Publish { get; } = new("publish", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Editorial,
        HandlerKey = "publish",
    };

    internal static Job<ContentState, ContentState> Unpublish { get; } = new("unpublish", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Editorial,
        HandlerKey = "unpublish",
    };
}
