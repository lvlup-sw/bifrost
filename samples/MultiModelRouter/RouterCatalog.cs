using MultiModelRouter.State;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace MultiModelRouter;

[Service("multi-model-router", Portable = true)]
internal static partial class RouterCatalog
{
    internal static Pool Routing { get; } = new("routing")
    {
        PerTenantConcurrency = 1,
    };

    internal static Job<string, RouterAnswer> Answer { get; } = new("answer", 1)
    {
        InputSchema = "router.query",
        ResultSchema = "router.answer",
        Pool = Routing,
        HandlerKey = "router.answer",
    };

    internal static Job<RouterState, RouterState> Feedback { get; } = new("feedback", 1)
    {
        InputSchema = "router.state",
        ResultSchema = "router.state",
        Pool = Routing,
        HandlerKey = "router.feedback",
    };
}
