using AgenticCoder.State;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace AgenticCoder;

[Service("agentic-coder")]
[IncludesWorkflow(typeof(CoderWorkflow))]
internal static partial class CoderCatalog
{
    private const string StateSchema = "coder.state";

    internal static Pool Coding { get; } = new("coding")
    {
        PerTenantConcurrency = 1,
    };

    internal static Job<CoderState, CoderState> Analyze { get; } = new("analyze", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.analyze",
    };

    internal static Job<CoderState, CoderState> Plan { get; } = new("plan", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.plan",
    };

    internal static Job<CoderState, CoderState> Generate { get; } = new("generate", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.generate",
    };

    internal static Job<CoderState, CoderState> Test { get; } = new("test", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.test",
    };

    internal static Job<CoderState, CoderState> Review { get; } = new("review", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.review",
    };

    internal static Job<CoderState, CoderState> Complete { get; } = new("complete", 1)
    {
        InputSchema = StateSchema,
        ResultSchema = StateSchema,
        Pool = Coding,
        HandlerKey = "coder.complete",
    };
}
