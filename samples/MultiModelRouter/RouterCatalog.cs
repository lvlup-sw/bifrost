using MultiModelRouter.State;
using Strategos.Services;
using Strategos.Services.Routes;

namespace MultiModelRouter;

[Service("multi-model-router")]
internal static partial class RouterCatalog
{
    internal static Pool Routing { get; } = new("routing")
    {
        PerTenantConcurrency = 1,
    };

    internal static Job<string, RouterAnswer> Answer { get; } = new("answer", 1, "router.query", "router.answer")
    {
        Pool = Routing,
        HandlerKey = "router.answer",
    };

    internal static Job<RouterState, RouterState> Feedback { get; } = new("feedback", 1, "router.state", "router.state")
    {
        Pool = Routing,
        HandlerKey = "router.feedback",
    };
}
