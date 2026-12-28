using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// The measured graph has one step, so it has no review reducer.
#pragma warning disable BF113

namespace BifrostSubsystemsBench;

/// <summary>What the mock model answers for one run, and what the run stores.</summary>
internal sealed record AgentReply(int Run, string Note);

internal sealed record AgentRunState(int Run, DateTimeOffset Deadline, AgentReply? Reply);

/// <summary>One durable step that runs the product agent step.</summary>
[Bifrost.Services.Service("bench-agent")]
[IncludesWorkflow<AgentStreamFlow>]
internal static partial class AgentService
{
    internal const string PoolKey = "agents";
    internal const string ReplySchema = "bench.agent.reply.v1";

    public static Pool Agents { get; } = new(PoolKey);

    public static Job<int, AgentReply> Answer { get; } = new("answer", 1)
    {
        InputSchema = "bench.agent.number.v1",
        ResultSchema = ReplySchema,
        Pool = Agents,
        HandlerKey = "bench.agent.answer",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("agent-stream", 1, "bench.agent.state.v1")]
internal sealed class AgentStreamFlow : Workflow<AgentRunState>
{
    public override WorkflowPlan<AgentRunState> Flow =>
    [
        Dispatch(
            "agent",
            AgentService.Answer,
            static s => s.Run,
            static s => s.Deadline,
            static (s, reply) => s with { Reply = reply },
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(AgentRunState))]
[JsonSerializable(typeof(AgentReply))]
[JsonSerializable(typeof(int))]
internal sealed partial class AgentJson : JsonSerializerContext;
