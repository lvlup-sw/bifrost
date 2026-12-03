using Microsoft.Extensions.AI;

namespace Strategos.Agents.Workers;

/// <summary>Adapts a host-configured chat client to typed, single-response inference.</summary>
/// <remarks>Supply a transport client without tool invocation middleware. A typed provider can use the scoped tool session for tool turns.</remarks>
public sealed class ChatAgentProvider<TRequest, TEvidence, TResult> : IAgentProvider<TRequest, TEvidence, TResult>
{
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
        var options = new ChatOptions { ToolMode = ChatToolMode.None };
        var response = await this.client.GetResponseAsync(this.messages(context), options, cancellationToken).ConfigureAwait(false);
        return response?.FinishReason == ChatFinishReason.Stop
            ? new AgentFinal<TResult>(this.readOutput(response))
            : new AgentIncomplete<TResult>("chat-did-not-finish");
    }
}
