// =============================================================================
// <copyright file="StreamingBenchmark.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.AI;
using Strategos.Abstractions;
using Strategos.Agents;
using Strategos.Agents.Abstractions;
using Strategos.Steps;

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Benchmarks 100-stream concurrent and sequential <c>AgentStepBase.DriveStreamingAsync</c> execution.
/// </summary>
internal static class StreamingBenchmark
{
    private const int ConcurrentStreams = 100;
    private const int BatchesPerSample = 20;
    private const int SequentialIterations = 2_000;
    private const int Samples = 5;

    public static async Task<IReadOnlyList<BenchmarkMetric>> RunAsync(CancellationToken cancellationToken)
    {
        var chunks = CreateRealisticChunks();
        var client = new PrebuiltStreamingChatClient(chunks);
        var handler = new CountingStreamingHandler();
        var step = new AgentStepBuilder<BenchState, BenchOutput>()
            .WithSystemPrompt(static s => s.SystemInstruction)
            .WithUserPrompt(static s => s.Prompt)
            .WithStreaming(handler)
            .WithApplyResult(static (s, r, _) => Task.FromResult(StepResult<BenchState>.FromState(s with { Summary = r.Summary })))
            .Build(client);

        var states = new BenchState[ConcurrentStreams];
        var contexts = new StepContext[ConcurrentStreams];
        for (int i = 0; i < ConcurrentStreams; i++)
        {
            var wfId = Guid.NewGuid();
            states[i] = new BenchState
            {
                WorkflowId = wfId,
                SystemInstruction = "Return concise JSON ticket triage output.",
                Prompt = "Triage enterprise incident #4281",
            };
            contexts[i] = new StepContext
            {
                CorrelationId = wfId.ToString("N"),
                ExecutionId = Guid.NewGuid(),
                WorkflowId = wfId,
                StepName = "TriageAgent",
                Timestamp = DateTimeOffset.UtcNow,
                CurrentPhase = "Streaming",
            };
        }

        for (int warmup = 0; warmup < 5; warmup++)
        {
            await RunConcurrentBatchAsync(step, states, contexts, cancellationToken).ConfigureAwait(false);
        }

        var concurrentMicros = new double[Samples];
        var concurrentBytes = new double[Samples];
        var totalConcurrentOps = ConcurrentStreams * BatchesPerSample;

        for (int sample = 0; sample < Samples; sample++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            long start = Stopwatch.GetTimestamp();
            for (int batch = 0; batch < BatchesPerSample; batch++)
            {
                await RunConcurrentBatchAsync(step, states, contexts, cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
            concurrentMicros[sample] = elapsedMicros / totalConcurrentOps;
            concurrentBytes[sample] = (double)allocDelta / totalConcurrentOps;
        }

        for (int warmup = 0; warmup < 200; warmup++)
        {
            _ = await step.ExecuteAsync(states[0], contexts[0], cancellationToken).ConfigureAwait(false);
        }

        var seqMicros = new double[Samples];
        var seqBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < SequentialIterations; i++)
            {
                _ = await step.ExecuteAsync(states[0], contexts[0], cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            seqMicros[sample] = elapsedMicros / SequentialIterations;
            seqBytes[sample] = (double)allocDelta / SequentialIterations;
        }

        return
        [
            BuildMetric("AgentStreaming.Concurrent100Streams", totalConcurrentOps, concurrentMicros, concurrentBytes),
            BuildMetric("AgentStreaming.SequentialSingleStream", SequentialIterations, seqMicros, seqBytes),
        ];
    }

    private static Task RunConcurrentBatchAsync(
        IAgentStep<BenchState, BenchOutput> step,
        BenchState[] states,
        StepContext[] contexts,
        CancellationToken cancellationToken)
    {
        var tasks = new Task<StepResult<BenchState>>[ConcurrentStreams];
        for (int i = 0; i < ConcurrentStreams; i++)
        {
            tasks[i] = step.ExecuteAsync(states[i], contexts[i], cancellationToken);
        }

        return Task.WhenAll(tasks);
    }

    private static ChatResponseUpdate[] CreateRealisticChunks()
    {
        const string json = "{\"Summary\":\"resolved-incident-4281-with-automated-failover-verification\",\"Confidence\":0.985,\"Category\":\"infrastructure-network-failover\",\"ActionCount\":4}";
        var list = new List<ChatResponseUpdate>(72)
        {
            new() { Role = ChatRole.Assistant, ResponseId = "resp-bench-1", ModelId = "bench-model-v1" },
        };

        int chunkSize = 3;
        for (int offset = 0; offset < json.Length; offset += chunkSize)
        {
            int len = Math.Min(chunkSize, json.Length - offset);
            list.Add(new ChatResponseUpdate(ChatRole.Assistant, json.Substring(offset, len))
            {
                ResponseId = "resp-bench-1",
                ModelId = "bench-model-v1",
            });

            if ((offset / chunkSize) % 8 == 7)
            {
                list.Add(new ChatResponseUpdate { Role = ChatRole.Assistant, ResponseId = "resp-bench-1" });
            }
        }

        list.Add(new ChatResponseUpdate
        {
            Role = ChatRole.Assistant,
            ResponseId = "resp-bench-1",
            ModelId = "bench-model-v1",
            FinishReason = ChatFinishReason.Stop,
        });
        return list.ToArray();
    }

    internal static BenchmarkMetric BuildMetric(string name, int opsPerSample, double[] microsPerOp, double[] bytesPerOp)
    {
        var sortedMicros = (double[])microsPerOp.Clone();
        var sortedBytes = (double[])bytesPerOp.Clone();
        Array.Sort(sortedMicros);
        Array.Sort(sortedBytes);
        double medianMicros = sortedMicros[sortedMicros.Length / 2];
        double meanMicros = microsPerOp.Average();
        double medianBytes = sortedBytes[sortedBytes.Length / 2];
        return new BenchmarkMetric(
            name,
            opsPerSample,
            microsPerOp.Length,
            Math.Round(medianMicros, 3),
            Math.Round(meanMicros, 3),
            Math.Round(1_000_000.0 / medianMicros, 1),
            Math.Round(medianBytes, 1));
    }

    private sealed record BenchState : IWorkflowState
    {
        public Guid WorkflowId { get; init; }

        public string SystemInstruction { get; init; } = string.Empty;

        public string Prompt { get; init; } = string.Empty;

        public string Summary { get; init; } = string.Empty;
    }

    private sealed record BenchOutput(string Summary, double Confidence, string Category, int ActionCount);

    private sealed class CountingStreamingHandler : IStreamingHandler
    {
        private long _tokens;
        private long _completions;

        public long Tokens => Interlocked.Read(ref _tokens);

        public long Completions => Interlocked.Read(ref _completions);

        public Task OnTokenReceivedAsync(string token, Guid workflowId, string stepName, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _tokens);
            return Task.CompletedTask;
        }

        public Task OnResponseCompletedAsync(string fullResponse, Guid workflowId, string stepName, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _completions);
            return Task.CompletedTask;
        }
    }

    private sealed class PrebuiltStreamingChatClient(ChatResponseUpdate[] updates) : IChatClient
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
}
