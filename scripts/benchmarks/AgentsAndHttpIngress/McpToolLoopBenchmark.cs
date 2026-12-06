// =============================================================================
// <copyright file="McpToolLoopBenchmark.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.IO.Pipelines;
using System.Text.Json;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Strategos.Abstractions;
using Strategos.Agents;
using Strategos.Agents.Mcp;
using Strategos.Steps;

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Benchmarks 8-turn <c>StrategosFunctionsChatClient</c> + <c>McpToolSource</c> + <c>AgentToolSource</c> tool loops.
/// </summary>
internal static class McpToolLoopBenchmark
{
    private const int LoopRunsPerSample = 60;
    private const int InProcLoopRunsPerSample = 500;
    private const int Samples = 5;

    public static async Task<IReadOnlyList<BenchmarkMetric>> RunAsync(CancellationToken cancellationToken)
    {
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        await using var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream());

        var schema = JsonSerializer.SerializeToElement(new { type = "object" });
        var outputPayload = JsonSerializer.SerializeToElement(new { status = "verified", latencyMs = 3 });
        var serverOptions = new McpServerOptions
        {
            ServerInfo = new Implementation { Name = "bench-peer", Version = "1.0" },
            Handlers = new McpServerHandlers
            {
                ListToolsHandler = (_, _) => ValueTask.FromResult(new ListToolsResult
                {
                    Tools =
                    [
                        new Tool { Name = "mcp_lookup_region", Description = "Lookup region", InputSchema = schema, OutputSchema = schema },
                        new Tool { Name = "mcp_check_quota", Description = "Check quota", InputSchema = schema, OutputSchema = schema },
                        new Tool { Name = "mcp_verify_health", Description = "Verify health", InputSchema = schema, OutputSchema = schema },
                        new Tool { Name = "mcp_unapproved_noise", Description = "Ignored", InputSchema = schema, OutputSchema = schema },
                    ],
                }),
                CallToolHandler = (_, _) => ValueTask.FromResult(new CallToolResult
                {
                    ResultType = "complete",
                    StructuredContent = outputPayload,
                }),
            },
        };

        await using var server = McpServer.Create(serverTransport, serverOptions);
        using var serverCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var serverTask = server.RunAsync(serverCts.Token);

        var scope = new McpPeerScope("tenant-bench", "agent-actor", ["ops.read", "ops.verify"]);
        var approved = new Dictionary<string, McpApprovedTool>(StringComparer.Ordinal)
        {
            ["mcp_lookup_region"] = new(
                "ops.read",
                schema,
                schema,
                static input => input.ValueKind == JsonValueKind.Object,
                static output => output.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String),
            ["mcp_check_quota"] = new(
                "ops.read",
                schema,
                schema,
                static input => input.ValueKind == JsonValueKind.Object,
                static output => output.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String),
            ["mcp_verify_health"] = new(
                "ops.verify",
                schema,
                schema,
                static input => input.ValueKind == JsonValueKind.Object,
                static output => output.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String),
        };

        await using var mcpSource = McpToolSource.ForScopedPeer(
            "bench-peer",
            "1.0",
            TimeSpan.FromSeconds(10),
            (_, _) => new StreamClientTransport(clientToServer.Writer.AsStream(), serverToClient.Reader.AsStream()),
            scope,
            () => scope,
            approved);

        var localToolsObj = new LocalSkillProvider();
        var inProcSource = AgentToolSource.FromObject(localToolsObj);
        var directTool = AIFunctionFactory.Create(static () => "direct-ok", name: "direct_ping");
        var hostTool = AIFunctionFactory.Create(static () => "host-ok", name: "host_context");

        var loopClient = new EightTurnToolLoopChatClient(useMcpTools: true);
        var mcpStep = new AgentStepBuilder<LoopState, LoopResult>()
            .WithSystemPrompt(static _ => "Execute 8-turn diagnostic tool loop.")
            .WithUserPrompt(static s => s.Goal)
            .WithTool(directTool)
            .WithToolSource(inProcSource)
            .WithToolSource(mcpSource)
            .WithChatOptions(new ChatOptions { Tools = new List<AITool> { hostTool } })
            .WithMaxToolIterations(8)
            .WithApplyResult(static (s, r, _) => Task.FromResult(StepResult<LoopState>.FromState(s with { Outcome = r.Decision })))
            .Build(loopClient);

        var inProcLoopClient = new EightTurnToolLoopChatClient(useMcpTools: false);
        var inProcStep = new AgentStepBuilder<LoopState, LoopResult>()
            .WithSystemPrompt(static _ => "Execute 8-turn in-process tool loop.")
            .WithUserPrompt(static s => s.Goal)
            .WithTool(directTool)
            .WithToolSource(inProcSource)
            .WithChatOptions(new ChatOptions { Tools = new List<AITool> { hostTool } })
            .WithMaxToolIterations(8)
            .WithApplyResult(static (s, r, _) => Task.FromResult(StepResult<LoopState>.FromState(s with { Outcome = r.Decision })))
            .Build(inProcLoopClient);

        var wfId = Guid.NewGuid();
        var state = new LoopState { WorkflowId = wfId, Goal = "Validate multi-region capacity" };
        var context = new StepContext
        {
            CorrelationId = wfId.ToString("N"),
            ExecutionId = Guid.NewGuid(),
            WorkflowId = wfId,
            StepName = "ToolLoopStep",
            Timestamp = DateTimeOffset.UtcNow,
            CurrentPhase = "Execution",
        };

        for (int warmup = 0; warmup < 5; warmup++)
        {
            _ = await mcpStep.ExecuteAsync(state, context, cancellationToken).ConfigureAwait(false);
            _ = await inProcStep.ExecuteAsync(state, context, cancellationToken).ConfigureAwait(false);
            _ = await inProcSource.GetToolsAsync(cancellationToken).ConfigureAwait(false);
        }

        var mcpMicros = new double[Samples];
        var mcpBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < LoopRunsPerSample; i++)
            {
                _ = await mcpStep.ExecuteAsync(state, context, cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
            mcpMicros[sample] = elapsedMicros / LoopRunsPerSample;
            mcpBytes[sample] = (double)allocDelta / LoopRunsPerSample;
        }

        var inProcMicros = new double[Samples];
        var inProcBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < InProcLoopRunsPerSample; i++)
            {
                _ = await inProcStep.ExecuteAsync(state, context, cancellationToken).ConfigureAwait(false);
                _ = await inProcSource.GetToolsAsync(cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            inProcMicros[sample] = elapsedMicros / InProcLoopRunsPerSample;
            inProcBytes[sample] = (double)allocDelta / InProcLoopRunsPerSample;
        }

        serverCts.Cancel();
        try
        {
            await serverTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }

        return
        [
            StreamingBenchmark.BuildMetric("ToolLoop.8TurnScopedMcpAndLocal", LoopRunsPerSample, mcpMicros, mcpBytes),
            StreamingBenchmark.BuildMetric("ToolLoop.8TurnInProcessAndSourceResolve", InProcLoopRunsPerSample, inProcMicros, inProcBytes),
        ];
    }

    private sealed record LoopState : IWorkflowState
    {
        public Guid WorkflowId { get; init; }

        public string Goal { get; init; } = string.Empty;

        public string Outcome { get; init; } = string.Empty;
    }

    private sealed record LoopResult(string Decision, int TurnsCompleted);

    private sealed class LocalSkillProvider
    {
        [Strategos.Agents.Abstractions.AgentTool(Name = "local_format_tag")]
        public string FormatTag(string env) => string.Concat("tag:", env);

        [Strategos.Agents.Abstractions.AgentTool(Name = "local_budget_ok")]
        public bool IsBudgetAvailable() => true;
    }

    private sealed class EightTurnToolLoopChatClient(bool useMcpTools) : IChatClient
    {
        private static readonly string[] McpSequence =
        [
            "mcp_lookup_region",
            "mcp_check_quota",
            "local_budget_ok",
            "mcp_verify_health",
            "direct_ping",
            "mcp_lookup_region",
            "mcp_verify_health",
        ];

        private static readonly string[] LocalSequence =
        [
            "direct_ping",
            "local_budget_ok",
            "host_context",
            "direct_ping",
            "local_budget_ok",
            "host_context",
            "direct_ping",
        ];

        private static readonly IDictionary<string, object?> EmptyArgs = new Dictionary<string, object?>();

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            int toolResultsSeen = 0;
            foreach (var message in messages)
            {
                if (message.Role == ChatRole.Tool)
                {
                    toolResultsSeen++;
                }
            }

            var sequence = useMcpTools ? McpSequence : LocalSequence;
            if (toolResultsSeen < sequence.Length)
            {
                var toolName = sequence[toolResultsSeen];
                var call = new FunctionCallContent($"call-{toolResultsSeen}", toolName, EmptyArgs);
                var assistant = new ChatMessage(ChatRole.Assistant, [call]);
                return Task.FromResult(new ChatResponse(assistant) { FinishReason = ChatFinishReason.ToolCalls });
            }

            var finalMsg = new ChatMessage(ChatRole.Assistant, "{\"Decision\":\"approved\",\"TurnsCompleted\":8}");
            return Task.FromResult(new ChatResponse(finalMsg) { FinishReason = ChatFinishReason.Stop });
        }

        public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose()
        {
        }
    }
}
