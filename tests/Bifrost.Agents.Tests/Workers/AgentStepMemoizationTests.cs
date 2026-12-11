using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Agents.Workers;
using Bifrost.Execution;
using Microsoft.Extensions.AI;

namespace Bifrost.Agents.Tests.Workers;

/// <summary>
/// Verifies per-tool-call and per-chat-turn retry memoization in <see cref="AgentToolSession"/>
/// and <see cref="ChatAgentProvider{TRequest, TEvidence, TResult}"/> when <see cref="AgentAttempt.StepMemoizer"/> is configured.
/// </summary>
public sealed partial class AgentStepMemoizationTests
{
    public sealed record LookupArgs(string Query);

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(LookupArgs))]
    [JsonSerializable(typeof(string))]
    internal sealed partial class AgentMemoTestJsonContext : JsonSerializerContext;

    [Test]
    public async Task ToolCallsAndChatInferenceReplayAcrossRetriesWhilePreservingLiveGrantEnforcement()
    {
        var binding = InferenceWorkerTests.CreateBinding("memo-summary", 1);
        var memoizer = new InMemoryAttemptStepMemoizer();
        int toolExecutions = 0;
        int chatExecutions = 0;
        bool allowTool = true;

        var lookupTool = AgentTool.Create(
            "lookup",
            "records.read",
            AgentMemoTestJsonContext.Default.LookupArgs,
            AgentMemoTestJsonContext.Default.String,
            (_, args, _) =>
            {
                int runNumber = Interlocked.Increment(ref toolExecutions);
                return ValueTask.FromResult($"found:{args.Query}:run-{runNumber}");
            });

        var authorizer = new ToggleAuthorizer(() => allowTool);
        var provider = new ToolThenChatProvider(
            new FakeChatClient(() =>
            {
                int call = Interlocked.Increment(ref chatExecutions);
                return new ChatResponse(new ChatMessage(ChatRole.Assistant, $"synthesized-{call}"))
                {
                    FinishReason = ChatFinishReason.Stop,
                };
            }),
            failAfterChatOnFirstAttempt: true);

        var worker = new AgentWorker<string, string, string>(
            binding,
            provider,
            new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 4 },
            AgentMemoTestJsonContext.Default.String,
            AgentMemoTestJsonContext.Default.String,
            tools: [lookupTool],
            authorizer: authorizer);

        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "operator-1", Grants = ["records.read"] };
        var attempt1 = new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-1", effect: "effect-shared")
        {
            StepMemoizer = memoizer,
        };

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await worker.RunAsync("alpha", attempt1));
        await Assert.That(toolExecutions).IsEqualTo(1);
        await Assert.That(chatExecutions).IsEqualTo(1);

        var attempt2 = new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-2", effect: "effect-shared")
        {
            StepMemoizer = memoizer,
        };
        var candidate = await worker.RunAsync("alpha", attempt2);
        await Assert.That(candidate).IsNotNull();
        await Assert.That(candidate!.ReadOutput(AgentMemoTestJsonContext.Default.String))
            .IsEqualTo("found:alpha:run-1|synthesized-1");
        await Assert.That(toolExecutions).IsEqualTo(1);
        await Assert.That(chatExecutions).IsEqualTo(1);

        allowTool = false;
        var attempt3Revoked = new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-3", effect: "effect-shared")
        {
            StepMemoizer = memoizer,
        };
        var deniedCandidate = await worker.RunAsync("alpha", attempt3Revoked);
        await Assert.That(deniedCandidate).IsNull();
        await Assert.That(toolExecutions).IsEqualTo(1);
    }

    [Test]
    public async Task StepCompletedBeforeCancellationIsStillMemoized()
    {
        var binding = InferenceWorkerTests.CreateBinding("memo-cancel", 1);
        var memoizer = new InMemoryAttemptStepMemoizer();
        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "operator-1", Grants = ["records.read"] };
        var attempt = new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-1", effect: "effect-cancel")
        {
            StepMemoizer = memoizer,
        };
        using var cancellation = new CancellationTokenSource();
        int executions = 0;

        var first = await attempt.RunStepAsync(
            "charge",
            AgentMemoTestJsonContext.Default.String,
            async _ =>
            {
                Interlocked.Increment(ref executions);
                await cancellation.CancelAsync();
                return "charged";
            },
            cancellationToken: cancellation.Token);

        var replayed = await attempt.RunStepAsync(
            "charge",
            AgentMemoTestJsonContext.Default.String,
            _ =>
            {
                Interlocked.Increment(ref executions);
                return ValueTask.FromResult("charged-again");
            });

        await Assert.That(first).IsEqualTo("charged");
        await Assert.That(replayed).IsEqualTo("charged");
        await Assert.That(executions).IsEqualTo(1);
    }

    [Test]
    public async Task ChatProjectionReadsTheLiveResponseAndReplaysTheProjectedResult()
    {
        var binding = InferenceWorkerTests.CreateBinding("memo-raw", 1);
        var memoizer = new InMemoryAttemptStepMemoizer();
        int chatExecutions = 0;
        var chat = new ChatAgentProvider<string, string, string>(
            new FakeChatClient(() =>
            {
                int call = Interlocked.Increment(ref chatExecutions);
                return new ChatResponse(new ChatMessage(ChatRole.Assistant, "text"))
                {
                    FinishReason = ChatFinishReason.Stop,
                    RawRepresentation = $"provider-native-{call}",
                };
            }),
            "fake-model-v1",
            static ctx => [new ChatMessage(ChatRole.User, ctx.Input)],
            static resp => resp.RawRepresentation as string ?? "raw-missing",
            AgentMemoTestJsonContext.Default.String);
        var worker = new AgentWorker<string, string, string>(
            binding,
            new DelegatingProvider(chat),
            new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 },
            AgentMemoTestJsonContext.Default.String,
            AgentMemoTestJsonContext.Default.String);
        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "operator-1", Grants = [] };

        var first = await worker.RunAsync(
            "alpha",
            new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-1", effect: "effect-raw") { StepMemoizer = memoizer });
        var replayed = await worker.RunAsync(
            "alpha",
            new AgentAttempt(binding.Identity, authority, "inv-1", 1, "launch-2", effect: "effect-raw") { StepMemoizer = memoizer });

        await Assert.That(first!.ReadOutput(AgentMemoTestJsonContext.Default.String)).IsEqualTo("provider-native-1");
        await Assert.That(replayed!.ReadOutput(AgentMemoTestJsonContext.Default.String)).IsEqualTo("provider-native-1");
        await Assert.That(chatExecutions).IsEqualTo(1);
    }

    [Test]
    public async Task InMemoryMemoizerReleasesSettledEffectsAndEvictsTheOldestBeyondItsBound()
    {
        var memoizer = new InMemoryAttemptStepMemoizer(maxEffects: 2);
        var value = JsonSerializer.SerializeToElement("v", AgentMemoTestJsonContext.Default.String);
        await memoizer.StoreIfAbsentAsync(new AttemptStepKey("t", "effect-1", "step"), value);
        await memoizer.StoreIfAbsentAsync(new AttemptStepKey("t", "effect-2", "step"), value);
        await memoizer.StoreIfAbsentAsync(new AttemptStepKey("t", "effect-3", "step"), value);

        await Assert.That(await memoizer.TryReadAsync(new AttemptStepKey("t", "effect-1", "step"))).IsNull();
        await Assert.That(await memoizer.TryReadAsync(new AttemptStepKey("t", "effect-3", "step"))).IsNotNull();

        memoizer.ReleaseEffect("t", "effect-3");
        await Assert.That(await memoizer.TryReadAsync(new AttemptStepKey("t", "effect-3", "step"))).IsNull();
        await Assert.That(memoizer.Count).IsEqualTo(1);
    }

    private sealed class DelegatingProvider(IAgentProvider<string, string, string> inner) : IAgentProvider<string, string, string>
    {
        public string ModelId => inner.ModelId;

        public ValueTask<AgentInferenceResult<string>> InferAsync(AgentContext<string, string> context, CancellationToken cancellationToken) =>
            inner.InferAsync(context, cancellationToken);
    }

    private sealed class ToggleAuthorizer(Func<bool> allowed) : IAgentToolAuthorizer
    {
        public ValueTask<bool> IsAllowedAsync(AgentAttempt attempt, string requiredGrant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(allowed());
    }

    private sealed class ToolThenChatProvider : IAgentProvider<string, string, string>
    {
        private readonly ChatAgentProvider<string, string, string> chatProvider;
        private int attempts;
        private readonly bool failFirst;

        public ToolThenChatProvider(IChatClient chatClient, bool failAfterChatOnFirstAttempt)
        {
            this.failFirst = failAfterChatOnFirstAttempt;
            this.chatProvider = new ChatAgentProvider<string, string, string>(
                chatClient,
                "fake-model-v1",
                static ctx => [new ChatMessage(ChatRole.User, ctx.Input)],
                static resp => resp.Text ?? string.Empty);
        }

        public string ModelId => this.chatProvider.ModelId;

        public async ValueTask<AgentInferenceResult<string>> InferAsync(
            AgentContext<string, string> context,
            CancellationToken cancellationToken)
        {
            var argsJson = JsonSerializer.SerializeToElement(
                new LookupArgs(context.Input),
                AgentMemoTestJsonContext.Default.LookupArgs);
            var toolResult = await context.Tools.InvokeAsync("lookup", argsJson, cancellationToken);
            if (toolResult.Status != AgentToolStatus.Allowed || toolResult.Output is not { } toolJson)
            {
                return new AgentIncomplete<string>("tool-denied");
            }

            string toolText = toolJson.GetString()!;
            var chatOutcome = await this.chatProvider.InferAsync(context, cancellationToken);
            if (chatOutcome is not AgentFinal<string> chatFinal)
            {
                return chatOutcome;
            }

            if (this.failFirst && Interlocked.Increment(ref this.attempts) == 1)
            {
                throw new InvalidOperationException("Simulated worker crash after tool and chat calls.");
            }

            return new AgentFinal<string>($"{toolText}|{chatFinal.Output}");
        }
    }

    private sealed class FakeChatClient(Func<ChatResponse> responder) : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(responder());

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
