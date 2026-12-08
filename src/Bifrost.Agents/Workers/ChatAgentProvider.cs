using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Microsoft.Extensions.AI;

namespace Bifrost.Agents.Workers;

/// <summary>Adapts a host-configured chat client to typed, single-response inference.</summary>
/// <remarks>Supply a transport client without tool invocation middleware. A typed provider can use the scoped tool session for tool turns.</remarks>
public sealed class ChatAgentProvider<TRequest, TEvidence, TResult> : IAgentProvider<TRequest, TEvidence, TResult>
{
    private const string ChatResponseSchemaId = "meai.chat-response.v1";
    private static readonly JsonTypeInfo<ChatMessage[]> ChatMessagesTypeInfo =
        (JsonTypeInfo<ChatMessage[]>)AIJsonUtilities.DefaultOptions.GetTypeInfo(typeof(ChatMessage[]));
    private static readonly JsonTypeInfo<ChatResponse> ChatResponseTypeInfo =
        (JsonTypeInfo<ChatResponse>)AIJsonUtilities.DefaultOptions.GetTypeInfo(typeof(ChatResponse));

    private readonly IChatClient client;
    private readonly Func<AgentContext<TRequest, TEvidence>, IEnumerable<ChatMessage>> messages;
    private readonly Func<ChatResponse, TResult> readOutput;

    /// <summary>Provides host-owned message and result projections around an injected chat client.</summary>
    public ChatAgentProvider(
        IChatClient client,
        string modelId,
        Func<AgentContext<TRequest, TEvidence>, IEnumerable<ChatMessage>> messages,
        Func<ChatResponse, TResult> readOutput)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(modelId);
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(readOutput);
        if (client.GetService<FunctionInvokingChatClient>() is not null)
        {
            throw new ArgumentException("Worker chat requires a client without automatic tool invocation.", nameof(client));
        }

        this.client = client;
        this.ModelId = modelId;
        this.messages = messages;
        this.readOutput = readOutput;
    }

    /// <inheritdoc />
    public string ModelId { get; }

    /// <inheritdoc />
    public async ValueTask<AgentInferenceResult<TResult>> InferAsync(
        AgentContext<TRequest, TEvidence> context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        var options = new ChatOptions { ToolMode = ChatToolMode.None };
        var promptMessages = this.messages(context).ToArray();
        var memoizer = context.Tools?.Attempt.StepMemoizer;
        AttemptStepKey? stepKey = null;
        if (memoizer is not null && context.Tools is { } tools)
        {
            byte[] promptBytes = JsonSerializer.SerializeToUtf8Bytes(promptMessages, ChatMessagesTypeInfo);
            Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(promptBytes, hash);
            string promptDigest = Convert.ToHexStringLower(hash);
            stepKey = new AttemptStepKey(
                tools.Attempt.Authority.Tenant,
                tools.Attempt.Effect,
                $"agent-chat:{this.ModelId}:{promptDigest}");
            var cached = await memoizer.TryReadAsync(stepKey, ChatResponseSchemaId, cancellationToken);
            if (cached is { } replayedJson && replayedJson.Deserialize(ChatResponseTypeInfo) is { } replayed)
            {
                return new AgentFinal<TResult>(this.readOutput(replayed));
            }
        }

        var response = await this.client.GetResponseAsync(promptMessages, options, cancellationToken);
        if (response?.FinishReason != ChatFinishReason.Stop)
        {
            return new AgentIncomplete<TResult>("chat-did-not-finish");
        }

        if (memoizer is not null && stepKey is not null)
        {
            var serialized = JsonSerializer.SerializeToElement(response, ChatResponseTypeInfo);
            var stored = await memoizer.StoreIfAbsentAsync(stepKey, serialized, ChatResponseSchemaId, cancellationToken);
            if (stored.Deserialize(ChatResponseTypeInfo) is { } committed)
            {
                return new AgentFinal<TResult>(this.readOutput(committed));
            }
        }

        return new AgentFinal<TResult>(this.readOutput(response));
    }
}
