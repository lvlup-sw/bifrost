// =============================================================================
// <copyright file="AgentStepBaseStreamingOptimizationParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.Extensions.AI;
using Strategos.Abstractions;
using Strategos.Agents;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Configuration;
using Strategos.Steps;

namespace Strategos.Agents.Tests.Integration;

/// <summary>
/// Parity and concurrency stress tests for pooled zero-copy streaming accumulation,
/// rich-content fallback materialization, and cached tool-loop resolution.
/// </summary>
public sealed class AgentStepBaseStreamingOptimizationParityTests
{
    [Test]
    public async Task DriveStreamingAsync_100ConcurrentStreamsWithInterleavedMetadata_IsolatesPayloadsWithoutContamination()
    {
        const int streamCount = 100;
        var observer = new ConcurrentStreamObserver();
        var chatClient = new PerWorkflowStreamingChatClient();

        var step = new AgentStepBuilder<ParityState, ParityDto>()
            .WithSystemPrompt(static s => "sys")
            .WithUserPrompt(static s => s.StreamIndex.ToString(System.Globalization.CultureInfo.InvariantCulture))
            .WithStreaming(observer)
            .WithApplyResult(static (s, dto, _) => Task.FromResult(StepResult<ParityState>.FromState(s with { Output = dto.Answer })))
            .Build(chatClient);

        var tasks = new Task<StepResult<ParityState>>[streamCount];
        var workflowIds = new Guid[streamCount];
        for (int i = 0; i < streamCount; i++)
        {
            var wfId = Guid.NewGuid();
            workflowIds[i] = wfId;
            var state = new ParityState { WorkflowId = wfId, StreamIndex = i };
            var context = new StepContext
            {
                CorrelationId = wfId.ToString("N"),
                ExecutionId = Guid.NewGuid(),
                WorkflowId = wfId,
                StepName = $"Step-{i}",
                Timestamp = DateTimeOffset.UtcNow,
                CurrentPhase = "ConcurrencyTest",
            };
            tasks[i] = step.ExecuteAsync(state, context, CancellationToken.None);
        }

        var results = await Task.WhenAll(tasks);

        for (int i = 0; i < streamCount; i++)
        {
            var expectedAnswer = $"stream-answer-{i}-" + new string((char)('a' + (i % 26)), 180);
            await Assert.That(results[i].UpdatedState.Output).IsEqualTo(expectedAnswer);
            await Assert.That(observer.Completions.TryGetValue(workflowIds[i], out var fullJson)).IsTrue();
            var parsed = JsonSerializer.Deserialize<ParityDto>(fullJson!, AIJsonUtilities.DefaultOptions);
            await Assert.That(parsed!.Answer).IsEqualTo(expectedAnswer);
            await Assert.That(parsed.Index).IsEqualTo(i);
            await Assert.That(string.Concat(observer.TokensByWorkflow[workflowIds[i]])).IsEqualTo(fullJson);
        }
    }

    [Test]
    public async Task DriveStreamingAsync_MidStreamUsageAndMultiTextContent_FallsBackWithoutDroppingPrefixOrTokens()
    {
        var dto = new ParityDto("fallback-verified", 42);
        var json = JsonSerializer.Serialize(dto, AIJsonUtilities.DefaultOptions);
        int mid = json.Length / 2;
        var part1 = json.Substring(0, mid / 2);
        var part2 = json.Substring(mid / 2, mid - (mid / 2));
        var part3 = json.Substring(mid);

        var multiTextUpdate = new ChatResponseUpdate
        {
            Role = ChatRole.Assistant,
            Contents = [new TextContent(part2.Substring(0, 2)), new TextContent(part2.Substring(2))],
        };
        var usageUpdate = new ChatResponseUpdate
        {
            Role = ChatRole.Assistant,
            Contents = [new UsageContent(new UsageDetails { InputTokenCount = 12, OutputTokenCount = 24, TotalTokenCount = 36 })],
        };

        ChatResponseUpdate[] updates =
        [
            new() { Role = ChatRole.Assistant, ResponseId = "r-1" },
            new(ChatRole.Assistant, part1),
            multiTextUpdate,
            usageUpdate,
            new(ChatRole.Assistant, part3) { FinishReason = ChatFinishReason.Stop },
        ];

        var observer = new ConcurrentStreamObserver();
        var client = new FixedUpdatesChatClient(updates);
        var step = new AgentStepBuilder<ParityState, ParityDto>()
            .WithSystemPrompt(static _ => "sys")
            .WithUserPrompt(static _ => "user")
            .WithStreaming(observer)
            .WithApplyResult(static (s, r, _) => Task.FromResult(StepResult<ParityState>.FromState(s with { Output = $"{r.Answer}:{r.Index}" })))
            .Build(client);

        var wfId = Guid.NewGuid();
        var state = new ParityState { WorkflowId = wfId, StreamIndex = 42 };
        var context = new StepContext
        {
            CorrelationId = wfId.ToString("N"),
            ExecutionId = Guid.NewGuid(),
            WorkflowId = wfId,
            StepName = "FallbackStep",
            Timestamp = DateTimeOffset.UtcNow,
            CurrentPhase = "FallbackTest",
        };

        var result = await step.ExecuteAsync(state, context, CancellationToken.None);

        await Assert.That(result.UpdatedState.Output).IsEqualTo("fallback-verified:42");
        await Assert.That(observer.Completions[wfId]).IsEqualTo(json);
        await Assert.That(observer.TokensByWorkflow[wfId].Count).IsEqualTo(3);
    }

    [Test]
    public async Task StrategosFunctionsChatClient_LargeAndSmallHostToolLists_PreserveExactPrecedenceAndCacheSource()
    {
        var instanceA = new StatefulToolTarget("instance-A");
        var instanceB = new StatefulToolTarget("instance-B");
        var sourceA = AgentToolSource.FromObject(instanceA);
        var sourceB = AgentToolSource.FromObject(instanceB);

        var taskA1 = sourceA.GetToolsAsync(CancellationToken.None);
        var taskA2 = sourceA.GetToolsAsync(CancellationToken.None);
        await Assert.That(ReferenceEquals(taskA1, taskA2)).IsTrue();

        var toolsA = await taskA1;
        var toolsB = await sourceB.GetToolsAsync(CancellationToken.None);
        var outA = await toolsA[0].InvokeAsync(new AIFunctionArguments());
        var outB = await toolsB[0].InvokeAsync(new AIFunctionArguments());
        await Assert.That(outA?.ToString()).IsEqualTo("instance-A");
        await Assert.That(outB?.ToString()).IsEqualTo("instance-B");

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() => sourceA.GetToolsAsync(cts.Token));

        ChatOptions? capturedOptions = null;
        var inner = new CapturingSyncChatClient(opts => capturedOptions = opts);
        var stratTool = AIFunctionFactory.Create(static () => "strat", name: "shared_tool");
        var middleware = new StrategosFunctionsChatClient(inner, [stratTool], [sourceA]);

        var manyHostTools = new List<AITool>(12);
        for (int i = 0; i < 10; i++)
        {
            manyHostTools.Add(AIFunctionFactory.Create(() => "h", name: $"host_{i}"));
        }

        var hostShared = AIFunctionFactory.Create(static () => "host-wins", name: "shared_tool");
        manyHostTools.Add(hostShared);

        var callerOptions = new ChatOptions { Tools = manyHostTools };
        for (int turn = 0; turn < 8; turn++)
        {
            _ = await middleware.GetResponseAsync([new ChatMessage(ChatRole.User, "go")], callerOptions, CancellationToken.None);
        }

        await Assert.That(callerOptions.Tools!.Count).IsEqualTo(11);
        await Assert.That(capturedOptions!.Tools!.Count).IsEqualTo(12);
        await Assert.That(capturedOptions.Tools[10]).IsSameReferenceAs((AITool)hostShared);
        await Assert.That(capturedOptions.Tools[11].Name).IsEqualTo("echo_label");
    }

    internal sealed record ParityState : IWorkflowState
    {
        public Guid WorkflowId { get; init; }

        public int StreamIndex { get; init; }

        public string Output { get; init; } = string.Empty;
    }

    internal sealed record ParityDto(string Answer, int Index);

    private sealed class StatefulToolTarget(string label)
    {
        [AgentTool(Name = "echo_label")]
        public string Echo() => label;
    }

    private sealed class ConcurrentStreamObserver : IStreamingHandler
    {
        public ConcurrentDictionary<Guid, List<string>> TokensByWorkflow { get; } = new();

        public ConcurrentDictionary<Guid, string> Completions { get; } = new();

        public Task OnTokenReceivedAsync(string token, Guid workflowId, string stepName, CancellationToken cancellationToken)
        {
            var list = TokensByWorkflow.GetOrAdd(workflowId, static _ => []);
            lock (list)
            {
                list.Add(token);
            }

            return Task.CompletedTask;
        }

        public Task OnResponseCompletedAsync(string fullResponse, Guid workflowId, string stepName, CancellationToken cancellationToken)
        {
            Completions[workflowId] = fullResponse;
            return Task.CompletedTask;
        }
    }

    private sealed class PerWorkflowStreamingChatClient : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            int index = 0;
            foreach (var msg in messages)
            {
                if (msg.Role == ChatRole.User)
                {
                    index = int.Parse(msg.Text, System.Globalization.CultureInfo.InvariantCulture);
                }
            }

            var answer = $"stream-answer-{index}-" + new string((char)('a' + (index % 26)), 180);
            var json = JsonSerializer.Serialize(new ParityDto(answer, index), AIJsonUtilities.DefaultOptions);
            yield return new ChatResponseUpdate { Role = ChatRole.Assistant };

            for (int pos = 0; pos < json.Length; pos += 7)
            {
                if (pos == 14)
                {
                    await Task.Yield();
                    yield return new ChatResponseUpdate { Role = ChatRole.Assistant };
                }

                int take = Math.Min(7, json.Length - pos);
                yield return new ChatResponseUpdate(ChatRole.Assistant, json.Substring(pos, take));
            }

            yield return new ChatResponseUpdate { Role = ChatRole.Assistant, FinishReason = ChatFinishReason.Stop };
        }

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose()
        {
        }
    }

    private sealed class FixedUpdatesChatClient(ChatResponseUpdate[] updates) : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            for (int i = 0; i < updates.Length; i++)
            {
                yield return updates[i];
            }
        }

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose()
        {
        }
    }

    private sealed class CapturingSyncChatClient(Action<ChatOptions?> onOptions) : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            onOptions(options);
            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, "ok")));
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
