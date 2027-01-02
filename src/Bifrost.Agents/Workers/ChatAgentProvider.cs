using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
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
    private static readonly JsonWriterOptions PromptDigestWriterOptions = new()
    {
        Indented = AIJsonUtilities.DefaultOptions.WriteIndented,
        IndentCharacter = AIJsonUtilities.DefaultOptions.IndentCharacter,
        IndentSize = AIJsonUtilities.DefaultOptions.IndentSize,
        NewLine = AIJsonUtilities.DefaultOptions.NewLine,
        Encoder = AIJsonUtilities.DefaultOptions.Encoder,
    };

    private readonly IChatClient client;
    private readonly Func<AgentContext<TRequest, TEvidence>, IEnumerable<ChatMessage>> messages;
    private readonly Func<ChatResponse, TResult> readOutput;
    private readonly JsonTypeInfo<TResult>? resultTypeInfo;

    /// <summary>Provides host-owned message and result projections around an injected chat client.</summary>
    /// <param name="client">The transport chat client, without automatic tool invocation.</param>
    /// <param name="modelId">The model identity recorded with each inference.</param>
    /// <param name="messages">Builds the prompt from the agent context.</param>
    /// <param name="readOutput">Projects a finished chat response to the typed result.</param>
    /// <param name="resultTypeInfo">
    /// JSON metadata for <typeparamref name="TResult"/>. When supplied and the attempt has a step memoizer,
    /// the projected result is memoized and replayed. Without it, the chat response is memoized instead, and a
    /// replayed response carries no <see cref="ChatResponse.RawRepresentation"/>.
    /// </param>
    public ChatAgentProvider(
        IChatClient client,
        string modelId,
        Func<AgentContext<TRequest, TEvidence>, IEnumerable<ChatMessage>> messages,
        Func<ChatResponse, TResult> readOutput,
        JsonTypeInfo<TResult>? resultTypeInfo = null)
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
        this.resultTypeInfo = resultTypeInfo;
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
        if (context.Tools?.Attempt is not { StepMemoizer: { } memoizer } attempt)
        {
            var live = await this.client.GetResponseAsync(promptMessages, options, cancellationToken);
            return live?.FinishReason == ChatFinishReason.Stop
                ? new AgentFinal<TResult>(this.readOutput(live))
                : new AgentIncomplete<TResult>("chat-did-not-finish");
        }

        string promptDigest = ComputePromptDigest(promptMessages);
        return this.resultTypeInfo is { } typeInfo
            ? await this.InferProjectedAsync(memoizer, attempt, promptDigest, promptMessages, options, typeInfo, cancellationToken)
            : await this.InferResponseAsync(memoizer, attempt, promptDigest, promptMessages, options, cancellationToken);
    }

    internal static string ComputePromptDigest(ChatMessage[] promptMessages)
    {
        using var writer = Bifrost.Buffers.PooledJsonWriterScope.Rent(PromptDigestWriterOptions);
        JsonSerializer.Serialize(writer.Writer, promptMessages, ChatMessagesTypeInfo);
        writer.Writer.Flush();
        return Utf8Sha256.HexLower(writer.WrittenSpan);
    }

    // Memoizes the projected result, so the projection always reads the live response with its raw representation.
    private async ValueTask<AgentInferenceResult<TResult>> InferProjectedAsync(
        IAttemptStepMemoizer memoizer,
        AgentAttempt attempt,
        string promptDigest,
        ChatMessage[] promptMessages,
        ChatOptions options,
        JsonTypeInfo<TResult> typeInfo,
        CancellationToken cancellationToken)
    {
        string schemaId = $"bifrost.agent-chat-result:{typeof(TResult).FullName}";
        var key = new AttemptStepKey(attempt.Authority.Tenant, attempt.Effect, $"agent-chat-result:{this.ModelId}:{promptDigest}");
        if (await memoizer.TryReadAsync(key, schemaId, cancellationToken) is { } cached)
        {
            return new AgentFinal<TResult>(ReadResult(cached, typeInfo));
        }

        var response = await this.client.GetResponseAsync(promptMessages, options, cancellationToken);
        if (response?.FinishReason != ChatFinishReason.Stop)
        {
            return new AgentIncomplete<TResult>("chat-did-not-finish");
        }

        var projected = this.readOutput(response);
        var stored = await memoizer.StoreIfAbsentAsync(
            key, JsonSerializer.SerializeToElement(projected, typeInfo), schemaId, CancellationToken.None);
        return new AgentFinal<TResult>(ReadResult(stored, typeInfo));
    }

    // Without result metadata, memoizes the chat response; the first execution still projects the live response.
    private async ValueTask<AgentInferenceResult<TResult>> InferResponseAsync(
        IAttemptStepMemoizer memoizer,
        AgentAttempt attempt,
        string promptDigest,
        ChatMessage[] promptMessages,
        ChatOptions options,
        CancellationToken cancellationToken)
    {
        var key = new AttemptStepKey(attempt.Authority.Tenant, attempt.Effect, $"agent-chat:{this.ModelId}:{promptDigest}");
        if (await memoizer.TryReadAsync(key, ChatResponseSchemaId, cancellationToken) is { } cached
            && cached.Deserialize(ChatResponseTypeInfo) is { } replayed)
        {
            return new AgentFinal<TResult>(this.readOutput(replayed));
        }

        var response = await this.client.GetResponseAsync(promptMessages, options, cancellationToken);
        if (response?.FinishReason != ChatFinishReason.Stop)
        {
            return new AgentIncomplete<TResult>("chat-did-not-finish");
        }

        var serialized = JsonSerializer.SerializeToElement(response, ChatResponseTypeInfo);
        var stored = await memoizer.StoreIfAbsentAsync(key, serialized, ChatResponseSchemaId, CancellationToken.None);

        return JsonElement.DeepEquals(stored, serialized) || stored.Deserialize(ChatResponseTypeInfo) is not { } winner
            ? new AgentFinal<TResult>(this.readOutput(response))
            : new AgentFinal<TResult>(this.readOutput(winner));
    }

    private static TResult ReadResult(JsonElement element, JsonTypeInfo<TResult> typeInfo) =>
        element.ValueKind == JsonValueKind.Null
            ? default!
            : element.Deserialize(typeInfo)
                ?? throw new InvalidOperationException($"The memoized chat result could not be deserialized as '{typeof(TResult).Name}'.");
}
