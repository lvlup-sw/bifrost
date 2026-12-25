// =============================================================================
// <copyright file="SuiteD1AgentsMemo.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;

using Bifrost.Abstractions;
using Bifrost.Agents;
using Bifrost.Agents.Abstractions;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Schema;
using Bifrost.Steps;
using Microsoft.Extensions.AI;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

internal sealed record D1AgentState(Guid WorkflowId, int StreamIndex, string Prompt, string? Decision = null) : IWorkflowState;

internal sealed record D1AgentDecision(string Verdict, int Confidence);

internal static class SuiteD1AgentsMemo
{
    private const int ChunksPerStream = 32;
    private static readonly int[] ToolTurnCounts = [1, 5, 20];

    // The probe checks every chunk and result across 128 streams. It then opens a new data source
    // and verifies that a fresh memoizer replays the stored JSON without another write.
    internal static async Task<bool> RunBarrierProbeAsync(
        string host,
        string monitorConn,
        Dictionary<string, object> arms)
    {
        bool allOk = true;
        {
            var handler = new CountingStreamingHandler();
            var chatClient = new MockStreamingChatClient(ChunksPerStream);
            var step = new AgentStepBuilder<D1AgentState, D1AgentDecision>()
                .WithSystemPrompt(_ => "You are a deterministic benchmark classifier.")
                .WithUserPrompt(s => s.Prompt)
                .WithStreaming(handler)
                .WithApplyResult((state, decision, _) =>
                    Task.FromResult(StepResult<D1AgentState>.FromState(state with { Decision = decision.Verdict })))
                .Build(chatClient);

            const int probeStreams = 128;
            var tasks = new Task<StepResult<D1AgentState>>[probeStreams];
            for (int i = 0; i < probeStreams; i++)
            {
                int idx = i;
                var state = new D1AgentState(Guid.NewGuid(), idx, $"Classify item {idx}");
                var ctx = new StepContext { WorkflowId = state.WorkflowId, StepName = "d1-agent", CurrentPhase = "Execute" };
                tasks[idx] = step.ExecuteAsync(state, ctx, CancellationToken.None);
            }

            StepResult<D1AgentState>[] completed = await Task.WhenAll(tasks);
            bool ok = completed.Length == probeStreams &&
                completed.All(r => r.UpdatedState.Decision == "approve") &&
                handler.TokensReceived == probeStreams * ChunksPerStream &&
                handler.CompletionsReceived == probeStreams;

            allOk &= ok;
            arms["bifrost-d1-agent-streaming-agents-memo"] = new
            {
                step_barrier_verified = ok,
                detail = $"streams={probeStreams}, tokens={handler.TokensReceived}, completions={handler.CompletionsReceived}",
            };
        }

        {
            string db = Program.NextDatabaseName("bench_d1_probe");
            await Program.CreateDatabaseAsync(monitorConn, db);
            try
            {
                string workloadConn = Program.BuildWorkloadConnection(host, db);
                string harnessConn = Program.BuildHarnessConnection(host, db);
                await using var ds1 = new NpgsqlDataSourceBuilder(workloadConn).Build();
                await InitializeEffectsSchemaAsync(ds1);

                var memo1 = new PostgresAttemptStepMemoizer(ds1);
                string effectScope = Guid.NewGuid().ToString("N");
                var key = new AttemptStepKey("bench-tenant", effectScope, "tool-turn-0");
                JsonElement? before = await memo1.TryReadAsync(key, "bench.tool.v1");
                using var doc = JsonDocument.Parse("""{"tool":"lookup","turn":0,"ok":true}""");
                JsonElement stored = await memo1.StoreIfAbsentAsync(key, doc.RootElement, "bench.tool.v1");

                await using var ds2 = new NpgsqlDataSourceBuilder(workloadConn).Build();
                var memo2 = new PostgresAttemptStepMemoizer(ds2);
                JsonElement? replayed = await memo2.TryReadAsync(key, "bench.tool.v1");
                using var conflictingDoc = JsonDocument.Parse("""{"tool":"lookup","turn":999,"ok":false}""");
                JsonElement winner = await memo2.StoreIfAbsentAsync(key, conflictingDoc.RootElement, "bench.tool.v1");
                long rowCount = await Program.ScalarLongAsync(
                    harnessConn,
                    Program.CommentPrefix + "SELECT count(*) FROM bifrost_effects.attempt_step_memo WHERE tenant = 'bench-tenant'");

                bool replayExact = replayed is { } r && JsonElement.DeepEquals(stored, r);
                bool ok = before is null &&
                    replayExact &&
                    JsonElement.DeepEquals(stored, winner) &&
                    rowCount == 1;

                allOk &= ok;
                arms["bifrost-d1-step-memo-write-agents-memo"] = new
                {
                    step_barrier_verified = ok,
                    detail = $"durable_rows={rowCount}, replay_exact={replayExact}, idempotent_winner={JsonElement.DeepEquals(stored, winner)}",
                };
                arms["bifrost-d1-step-memo-replay-agents-memo"] = new
                {
                    step_barrier_verified = ok,
                    detail = $"fresh_instance_cache_hit={replayed is not null}, durable_rows={rowCount}",
                };
            }
            finally
            {
                await Program.DropDatabaseAsync(monitorConn, db);
            }
        }

        return allOk;
    }

    internal static async Task<IReadOnlyList<string>> RunRowsAsync(string host, string monitorConn, int depth)
    {
        var rows = new List<string>();

        rows.Add(await RunAgentStreamingAsync(monitorConn, Math.Max(128, depth * 4)));

        foreach (int turns in ToolTurnCounts)
        {
            var (writeRow, replayRow) = await RunStepMemoizationCellAsync(host, monitorConn, depth, turns);
            rows.Add(writeRow);
            rows.Add(replayRow);
        }

        return rows;
    }

    // The shared CSV stores allocated bytes per stream in payload_bytes and chunks per stream in handler_delay_ms.
    private static async Task<string> RunAgentStreamingAsync(string monitorConn, int streamCount)
    {
        var handler = new CountingStreamingHandler();
        var chatClient = new MockStreamingChatClient(ChunksPerStream);
        var step = new AgentStepBuilder<D1AgentState, D1AgentDecision>()
            .WithSystemPrompt(_ => "You are a deterministic benchmark classifier.")
            .WithUserPrompt(s => s.Prompt)
            .WithStreaming(handler)
            .WithApplyResult((state, decision, _) =>
                Task.FromResult(StepResult<D1AgentState>.FromState(state with { Decision = decision.Verdict })))
            .Build(chatClient);

        await ExecuteStreamBatchAsync(step, 32);
        handler.Reset();

        long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
        var latenciesMs = new double[streamCount];
        long startTs = Stopwatch.GetTimestamp();

        var tasks = new Task[streamCount];
        for (int i = 0; i < streamCount; i++)
        {
            int idx = i;
            tasks[idx] = Task.Run(async () =>
            {
                long itemStart = Stopwatch.GetTimestamp();
                var state = new D1AgentState(Guid.NewGuid(), idx, $"Classify order {idx} under policy v1");
                var ctx = new StepContext { WorkflowId = state.WorkflowId, StepName = "d1-agent", CurrentPhase = "Execute" };
                StepResult<D1AgentState> result = await step.ExecuteAsync(state, ctx, CancellationToken.None);
                if (result.UpdatedState.Decision != "approve")
                {
                    throw new InvalidOperationException($"Agent streaming failed on stream {idx}.");
                }

                latenciesMs[idx] = Stopwatch.GetElapsedTime(itemStart).TotalMilliseconds;
            });
        }

        await Task.WhenAll(tasks);
        double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
        CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        long allocAfter = GC.GetTotalAllocatedBytes(precise: true);

        long expectedTokens = (long)streamCount * ChunksPerStream;
        if (handler.TokensReceived != expectedTokens || handler.CompletionsReceived != streamCount)
        {
            throw new InvalidOperationException(
                $"D1a streaming census mismatch: tokens={handler.TokensReceived}/{expectedTokens}, completions={handler.CompletionsReceived}/{streamCount}.");
        }

        int bytesPerStream = (int)Math.Clamp((allocAfter - allocBefore) / streamCount, 1, int.MaxValue);
        double usPerChunk = (elapsedS * 1_000_000.0) / expectedTokens;
        var (p50, p95, p99) = Program.Percentiles(latenciesMs);

        await Console.Error.WriteLineAsync(string.Create(
            CultureInfo.InvariantCulture,
            $"[suite-d1] agent-streaming streams={streamCount} chunks={expectedTokens} us_per_chunk={usPerChunk:F2} alloc_bytes_per_stream={bytesPerStream} p99_ms={p99:F3}"));

        return Program.FormatRow(
            mode: "bifrost-d1-agent-streaming-agents-memo",
            engine: "Bifrost-agents",
            units: streamCount,
            elapsedS: elapsedS,
            beforePg: null,
            afterPg: null,
            beforeCpu: cpuBefore,
            afterCpu: cpuAfter,
            payloadBytes: bytesPerStream,
            handlerDelayMs: ChunksPerStream,
            p50Ms: p50,
            p95Ms: p95,
            p99Ms: p99);
    }

    private static async Task ExecuteStreamBatchAsync(IAgentStep<D1AgentState, D1AgentDecision> step, int count)
    {
        var tasks = new Task[count];
        for (int i = 0; i < count; i++)
        {
            int idx = i;
            var state = new D1AgentState(Guid.NewGuid(), idx, $"Warmup {idx}");
            var ctx = new StepContext { WorkflowId = state.WorkflowId, StepName = "d1-agent", CurrentPhase = "Execute" };
            tasks[idx] = step.ExecuteAsync(state, ctx, CancellationToken.None);
        }

        await Task.WhenAll(tasks);
    }

    // Warmup uses separate scopes. Each measured turn first misses and commits its result.
    // A new memoizer must then read every turn from those scopes without writing.
    private static async Task<(string WriteRow, string ReplayRow)> RunStepMemoizationCellAsync(
        string host,
        string monitorConn,
        int runs,
        int toolTurns)
    {
        string db = Program.NextDatabaseName($"bench_d1_memo_{toolTurns}");
        await Program.CreateDatabaseAsync(monitorConn, db);
        try
        {
            string workloadConn = Program.BuildWorkloadConnection(host, db);
            string harnessConn = Program.BuildHarnessConnection(host, db);
            await using var dataSource = new NpgsqlDataSourceBuilder(workloadConn).Build();
            await InitializeEffectsSchemaAsync(dataSource);
            var memoizer = new PostgresAttemptStepMemoizer(dataSource);

            string[] scopes = Enumerable.Range(0, runs).Select(_ => Guid.NewGuid().ToString("N")).ToArray();
            string payloadBody = new string('x', 192);
            using var templateDoc = JsonDocument.Parse(
                $"{{\"tool\":\"search\",\"status\":\"ok\",\"data\":\"{payloadBody}\"}}");
            JsonElement payload = templateDoc.RootElement.Clone();

            for (int w = 0; w < 8; w++)
            {
                string ws = Guid.NewGuid().ToString("N");
                var key = new AttemptStepKey("bench-tenant", ws, "warmup-0");
                _ = await memoizer.TryReadAsync(key, "bench.tool.v1");
                _ = await memoizer.StoreIfAbsentAsync(key, payload, "bench.tool.v1");
            }

            await Program.ResetPgStatStatementsAsync(monitorConn);
            PgCounters writePgBefore = await Program.SnapshotPgAsync(monitorConn, db);
            CpuSnapshot writeCpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
            var writeLatencies = new double[runs];
            long writeStart = Stopwatch.GetTimestamp();

            await Parallel.ForEachAsync(
                Enumerable.Range(0, runs),
                new ParallelOptions { MaxDegreeOfParallelism = 16 },
                async (runIdx, ct) =>
                {
                    long runTs = Stopwatch.GetTimestamp();
                    string scope = scopes[runIdx];
                    for (int t = 0; t < toolTurns; t++)
                    {
                        var key = new AttemptStepKey("bench-tenant", scope, $"turn-{t:D2}");
                        JsonElement? existing = await memoizer.TryReadAsync(key, "bench.tool.v1", ct);
                        if (existing is not null)
                        {
                            throw new InvalidOperationException($"Unexpected memo hit during cold attempt for {scope}/turn-{t}.");
                        }

                        _ = await memoizer.StoreIfAbsentAsync(key, payload, "bench.tool.v1", ct);
                    }

                    writeLatencies[runIdx] = Stopwatch.GetElapsedTime(runTs).TotalMilliseconds;
                });

            double writeElapsed = Stopwatch.GetElapsedTime(writeStart).TotalSeconds;
            PgCounters writePgAfter = await Program.SnapshotPgAsync(monitorConn, db);
            CpuSnapshot writeCpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

            long persistedRows = await Program.ScalarLongAsync(
                harnessConn,
                Program.CommentPrefix + "SELECT count(*) FROM bifrost_effects.attempt_step_memo WHERE tenant = 'bench-tenant' AND step_key LIKE 'turn-%'");
            long expectedRows = (long)runs * toolTurns;
            if (persistedRows != expectedRows)
            {
                throw new InvalidOperationException($"D1b cold-write census mismatch: persisted={persistedRows}, expected={expectedRows}.");
            }

            var (wp50, wp95, wp99) = Program.Percentiles(writeLatencies);
            string writeRow = Program.FormatRow(
                mode: "bifrost-d1-step-memo-write-agents-memo",
                engine: "Bifrost-memo",
                units: runs,
                elapsedS: writeElapsed,
                beforePg: writePgBefore,
                afterPg: writePgAfter,
                beforeCpu: writeCpuBefore,
                afterCpu: writeCpuAfter,
                payloadBytes: 256,
                handlerDelayMs: toolTurns,
                p50Ms: wp50,
                p95Ms: wp95,
                p99Ms: wp99);

            var replayMemoizer = new PostgresAttemptStepMemoizer(dataSource);
            await Program.ResetPgStatStatementsAsync(monitorConn);
            PgCounters replayPgBefore = await Program.SnapshotPgAsync(monitorConn, db);
            CpuSnapshot replayCpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
            var replayLatencies = new double[runs];
            long replayHits = 0;
            long replayStart = Stopwatch.GetTimestamp();

            await Parallel.ForEachAsync(
                Enumerable.Range(0, runs),
                new ParallelOptions { MaxDegreeOfParallelism = 16 },
                async (runIdx, ct) =>
                {
                    long runTs = Stopwatch.GetTimestamp();
                    string scope = scopes[runIdx];
                    for (int t = 0; t < toolTurns; t++)
                    {
                        var key = new AttemptStepKey("bench-tenant", scope, $"turn-{t:D2}");
                        JsonElement? hit = await replayMemoizer.TryReadAsync(key, "bench.tool.v1", ct);
                        if (hit is null)
                        {
                            throw new InvalidOperationException($"Memo cache miss during crash-replay for {scope}/turn-{t}.");
                        }

                        Interlocked.Increment(ref replayHits);
                    }

                    replayLatencies[runIdx] = Stopwatch.GetElapsedTime(runTs).TotalMilliseconds;
                });

            double replayElapsed = Stopwatch.GetElapsedTime(replayStart).TotalSeconds;
            PgCounters replayPgAfter = await Program.SnapshotPgAsync(monitorConn, db);
            CpuSnapshot replayCpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

            if (Volatile.Read(ref replayHits) != expectedRows)
            {
                throw new InvalidOperationException($"D1b replay census mismatch: hits={replayHits}, expected={expectedRows}.");
            }

            var (rp50, rp95, rp99) = Program.Percentiles(replayLatencies);
            string replayRow = Program.FormatRow(
                mode: "bifrost-d1-step-memo-replay-agents-memo",
                engine: "Bifrost-memo",
                units: runs,
                elapsedS: replayElapsed,
                beforePg: replayPgBefore,
                afterPg: replayPgAfter,
                beforeCpu: replayCpuBefore,
                afterCpu: replayCpuAfter,
                payloadBytes: 256,
                handlerDelayMs: toolTurns,
                p50Ms: rp50,
                p95Ms: rp95,
                p99Ms: rp99);

            return (writeRow, replayRow);
        }
        finally
        {
            await Program.DropDatabaseAsync(monitorConn, db);
        }
    }

    private static async Task InitializeEffectsSchemaAsync(NpgsqlDataSource dataSource)
    {
        await using var conn = await dataSource.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx);
        await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), tx);
        await tx.CommitAsync();
    }

    private sealed class CountingStreamingHandler : IStreamingHandler
    {
        private long tokens;
        private long completions;

        public long TokensReceived => Volatile.Read(ref tokens);

        public long CompletionsReceived => Volatile.Read(ref completions);

        public void Reset()
        {
            Interlocked.Exchange(ref tokens, 0);
            Interlocked.Exchange(ref completions, 0);
        }

        public Task OnTokenReceivedAsync(string token, Guid workflowId, string stepName, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref tokens);
            return Task.CompletedTask;
        }

        public Task OnResponseCompletedAsync(string fullResponse, Guid workflowId, string stepName, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref completions);
            return Task.CompletedTask;
        }
    }

    private sealed class MockStreamingChatClient : IChatClient
    {
        private static readonly string[] ChunksTemplate = BuildJsonChunks(ChunksPerStream);

        public MockStreamingChatClient(int chunkCount)
        {
            if (chunkCount != ChunksPerStream)
            {
                throw new ArgumentOutOfRangeException(nameof(chunkCount));
            }
        }

        public ChatClientMetadata Metadata { get; } = new("mock-streaming");

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, """{"Verdict":"approve","Confidence":98}""")));

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            for (int i = 0; i < ChunksTemplate.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return new ChatResponseUpdate(ChatRole.Assistant, ChunksTemplate[i])
                {
                    FinishReason = i == ChunksTemplate.Length - 1 ? ChatFinishReason.Stop : null,
                };
            }
        }

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose()
        {
        }

        // Whitespace padding keeps the decision valid JSON while giving every chunk at least one character.
        private static string[] BuildJsonChunks(int totalChunks)
        {
            const string json = """{"Verdict":"approve","Confidence":98}""";
            var chunks = new string[totalChunks];
            int idx = 0;
            for (int i = 0; i < totalChunks - 1; i++)
            {
                chunks[i] = idx < json.Length ? json[idx++].ToString() : " ";
            }

            chunks[totalChunks - 1] = idx < json.Length ? json[idx..] : " ";
            return chunks;
        }
    }
}
