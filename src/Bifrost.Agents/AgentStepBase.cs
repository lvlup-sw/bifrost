// =============================================================================
// <copyright file="AgentStepBase.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Agents.Abstractions;
using Bifrost.Agents.Configuration;
using Bifrost.Agents.Exceptions;
using Bifrost.Buffers;
using Bifrost.Steps;
using Microsoft.Extensions.AI;

namespace Bifrost.Agents;

/// <summary>
/// Sealed orchestrator for LLM-powered workflow steps with typed structured results (DR-1).
/// Constructed via <c>AgentStepBuilder&lt;TState, TResult&gt;</c>; never subclassed.
/// </summary>
/// <typeparam name="TState">Workflow state type.</typeparam>
/// <typeparam name="TResult">Typed structured result produced by the agent's chat client.</typeparam>
public sealed class AgentStepBase<TState, TResult> : IAgentStep<TState, TResult>
    where TState : class, IWorkflowState
{
    /// <summary>Default upper bound on tool-call iterations per request (DR-8).</summary>
    public const int DefaultMaxToolIterations = 8;

    private const int InitialCharPoolCapacity = 256;

    private readonly IChatClient _chatClient;
    private readonly AgentStepConfiguration<TState, TResult> _configuration;

    /// <summary>
    /// Test-only accessor for the underlying configuration. Internal-visible so
    /// <c>Bifrost.Agents.Tests</c> can inspect builder-applied configuration
    /// without reaching into private fields via reflection (white-box test smell).
    /// </summary>
    internal AgentStepConfiguration<TState, TResult> Configuration => _configuration;

    internal AgentStepBase(
        IChatClient chatClient,
        AgentStepConfiguration<TState, TResult> configuration)
    {
        _chatClient = chatClient ?? throw new ArgumentNullException(nameof(chatClient));
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
    }

    // DR-1/DR-2: when a streaming observer is configured, drive the streaming chat
    // path. Streaming is purely an observability layer — it funnels into the SAME
    // terminal checks (FinalizeAsync) as the buffered path and does NOT change the
    // step's typed return shape.
    //
    // Cancellation is not a domain failure (DR-10) — propagate unwrapped.
    //
    // MEAI's typed extension throws ArgumentNullException when the underlying
    // chat client returns a null ChatResponse. That's the DR-10 boundary we
    // own: re-classify as AGAG006 with no partial state mutation.
    //
    // Defensive: should not happen via MEAI typed extension (it throws ANE),
    // but if a direct caller produces null we surface the same DR-10 contract.

    /// <inheritdoc/>
    public async Task<StepResult<TState>> ExecuteAsync(
        TState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        var messages = BuildMessages(state);

        if (_configuration.StreamingHandler is not null)
        {
            var streamedResponse = await DriveStreamingAsync(
                    messages,
                    _configuration.StreamingHandler,
                    context,
                    cancellationToken);
            return await FinalizeAsync(streamedResponse, state, cancellationToken);
        }

        ChatResponse<TResult>? response;
        try
        {
            response = await _chatClient.GetResponseAsync<TResult>(
                    messages,
                    _configuration.ChatOptions,
                    cancellationToken: cancellationToken);
        }
        catch (ArgumentNullException)
        {
            throw new AgentChatResponseException(
                "Chat client returned a null response.");
        }

        if (response is null)
        {
            throw new AgentChatResponseException(
                "Chat client returned a null response.");
        }

        return await FinalizeAsync(response, state, cancellationToken);
    }

    // DR-8: detect the FunctionInvokingChatClient iteration cap. MEAI 10.5 does not
    // throw when it reaches MaximumIterationsPerRequest — it logs
    // "Reached maximum iteration count of {N}. Stopping function invocation loop."
    // and returns the latest inner response as-is. That response retains
    // FinishReason == ToolCalls (the model still wanted to call tools when the
    // middleware bailed). We surface that condition as AGAG005 with the captured
    // PartialTrace. This check MUST precede the AGAG006 empty-payload check,
    // because the capped response will also have an empty Text / no TryGetResult.
    //
    // Snapshot the messages into an immutable IReadOnlyList. We do NOT alias
    // response.Messages directly — callers must observe a stable trace even
    // if the response is later mutated by another consumer.
    //
    // DR-10: empty payload (no Result, no Text) — distinct from a malformed
    // structured-output failure (AGAG002). State is untouched (apply-result
    // never runs); the caller's TState instance remains reference-equal.
    //
    // DR-3 / DR-10 no-silent-fallback: throw with AGAG002 and the raw payload.
    // The exception ctor handles ≤4 KB truncation; apply-result hook is NOT invoked.

    /// <summary>
    /// Terminal contract block shared by the buffered and streaming paths (DR-1). Runs the
    /// DR-8 tool-loop-cap check, the DR-10 empty-payload check (AGAG006), the AGAG002
    /// structured-output check, and finally the apply-result hook — exactly once.
    /// </summary>
    private async Task<StepResult<TState>> FinalizeAsync(
        ChatResponse<TResult> response,
        TState state,
        CancellationToken cancellationToken)
    {
        if (response.FinishReason == ChatFinishReason.ToolCalls)
        {
            var maxIterations = _configuration.MaxToolIterations ?? DefaultMaxToolIterations;
            var partialTrace = SnapshotMessages(response.Messages);
            throw new AgentToolLoopException(maxIterations, partialTrace);
        }

        var hasResult = response.TryGetResult(out var typedResult) && typedResult is not null;
        if (!hasResult && string.IsNullOrEmpty(response.Text))
        {
            throw new AgentChatResponseException(
                "Chat client returned an empty response (no text and no structured result).");
        }

        if (!hasResult)
        {
            throw new AgentStructuredOutputException(response.Text);
        }

        return await _configuration.ApplyResult(state, typedResult!, cancellationToken);
    }

    private static ChatMessage[] SnapshotMessages(IList<ChatMessage> messages)
    {
        int count = messages.Count;
        if (count == 0)
        {
            return [];
        }

        var snapshot = new ChatMessage[count];
        messages.CopyTo(snapshot, 0);
        return snapshot;
    }

    // Enumerate the streaming response. OperationCanceledException is NOT a domain failure
    // (DR-11) and must propagate unwrapped; a handler fault is wrapped as AGAG009 (DR-4).
    //
    // MoveNext faults (e.g. cancellation, transport errors) surface here; we do
    // NOT wrap them as streaming-handler failures.
    //
    // Cancellation flowing through the handler is still cancellation — unwrapped.
    //
    // Accumulates pure single-message text updates into a pooled PooledArrayLease<char> buffer
    // to eliminate List<ChatResponseUpdate> resizing and ToChatResponse() re-allocation
    // on the common path, while seamlessly falling back to ToChatResponse() when updates
    // carry multi-message metadata, tool calls, usage payloads, or additional properties.

    /// <summary>
    /// Drives the streaming chat path (DR-1/DR-3/DR-4). Each update with non-empty text is
    /// forwarded to the handler in arrival order; after the stream completes the full
    /// accumulated text is delivered once via <c>OnResponseCompletedAsync</c>. The accumulated
    /// updates are then materialized into a <see cref="ChatResponse{TResult}"/> the SAME way the
    /// buffered typed extension does, so the shared <see cref="FinalizeAsync"/> contract applies
    /// identically (FinishReason / TryGetResult / empty-payload).
    /// </summary>
    /// <remarks>
    /// INV-1: tokens are a non-durable side-channel — this path references neither a progress
    /// event store nor any durable streaming-token record. The only durable artifact is the
    /// terminal StepResult produced by <see cref="FinalizeAsync"/>.
    /// </remarks>
    private async Task<ChatResponse<TResult>> DriveStreamingAsync(
        IList<ChatMessage> messages,
        IStreamingHandler handler,
        StepContext context,
        CancellationToken cancellationToken)
    {
        using var accumulator = new StreamingResponseAccumulator();
        var workflowId = context.WorkflowId;
        var stepName = context.StepName;

        await ConsumeStreamingUpdatesAsync(messages, handler, workflowId, stepName, accumulator, cancellationToken);
        var (aggregate, fullText) = accumulator.Materialize();
        await NotifyStreamingCompletedAsync(handler, fullText, workflowId, stepName, cancellationToken);
        return new ChatResponse<TResult>(aggregate, AIJsonUtilities.DefaultOptions);
    }

    private async Task ConsumeStreamingUpdatesAsync(
        IList<ChatMessage> messages,
        IStreamingHandler handler,
        Guid workflowId,
        string stepName,
        StreamingResponseAccumulator accumulator,
        CancellationToken cancellationToken)
    {
        await using var enumerator = _chatClient
            .GetStreamingResponseAsync(messages, _configuration.ChatOptions, cancellationToken)
            .GetAsyncEnumerator(cancellationToken);

        while (await enumerator.MoveNextAsync())
        {
            var update = enumerator.Current;
            var chunkText = ExtractUpdateText(update, out bool hasRichContent);
            accumulator.AppendUpdate(update, chunkText, hasRichContent);
            if (!string.IsNullOrEmpty(chunkText))
            {
                await NotifyTokenReceivedAsync(handler, chunkText, workflowId, stepName, cancellationToken);
            }
        }
    }

    private static async ValueTask NotifyTokenReceivedAsync(
        IStreamingHandler handler,
        string chunkText,
        Guid workflowId,
        string stepName,
        CancellationToken cancellationToken)
    {
        try
        {
            var tokenTask = handler.OnTokenReceivedAsync(chunkText, workflowId, stepName, cancellationToken);
            if (!tokenTask.IsCompletedSuccessfully)
            {
                await tokenTask;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new AgentStreamingException(
                "Streaming token handler failed mid-stream.", ex);
        }
    }

    private static async ValueTask NotifyStreamingCompletedAsync(
        IStreamingHandler handler,
        string fullText,
        Guid workflowId,
        string stepName,
        CancellationToken cancellationToken)
    {
        try
        {
            var completionTask = handler.OnResponseCompletedAsync(fullText, workflowId, stepName, cancellationToken);
            if (!completionTask.IsCompletedSuccessfully)
            {
                await completionTask;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new AgentStreamingException(
                "Streaming completion handler failed.", ex);
        }
    }

    private static string? ExtractUpdateText(ChatResponseUpdate update, out bool hasRichContent)
    {
        var contents = update.Contents;
        int count = contents.Count;
        if (count == 0)
        {
            hasRichContent = false;
            return null;
        }

        if (count == 1)
        {
            return ExtractSingleContentText(contents[0], out hasRichContent);
        }

        hasRichContent = false;
        TextContent? firstText = null;
        int totalLength = 0;
        int textParts = 0;
        for (int i = 0; i < count; i++)
        {
            InspectContentPart(contents[i], ref hasRichContent, ref firstText, ref totalLength, ref textParts);
        }

        if (textParts == 0)
        {
            return null;
        }

        if (textParts == 1)
        {
            return (firstText ?? throw new InvalidOperationException("Expected a single text content part.")).Text;
        }

        return ConcatenateTextParts(contents, count, totalLength);
    }

    private static string? ExtractSingleContentText(AIContent content, out bool hasRichContent)
    {
        if (content is TextContent singleText)
        {
            hasRichContent = HasTextMetadata(singleText);
            return singleText.Text;
        }

        hasRichContent = true;
        return null;
    }

    private static void InspectContentPart(
        AIContent content,
        ref bool hasRichContent,
        ref TextContent? firstText,
        ref int totalLength,
        ref int textParts)
    {
        if (content is not TextContent tc)
        {
            hasRichContent = true;
            return;
        }

        if (HasTextMetadata(tc))
        {
            hasRichContent = true;
        }

        if (string.IsNullOrEmpty(tc.Text))
        {
            return;
        }

        firstText ??= tc;
        totalLength += tc.Text.Length;
        textParts++;
    }

    private static bool HasTextMetadata(TextContent textContent) =>
        textContent.AdditionalProperties is not null
        || textContent.Annotations is not null
        || textContent.RawRepresentation is not null;

    private static string ConcatenateTextParts(IList<AIContent> contents, int count, int totalLength)
    {
        using var lease = PooledArrayLease<char>.Rent(totalLength);
        Span<char> dest = lease.Span;
        int pos = 0;
        for (int i = 0; i < count; i++)
        {
            if (contents[i] is not TextContent tc || string.IsNullOrEmpty(tc.Text))
            {
                continue;
            }

            tc.Text.AsSpan().CopyTo(dest.Slice(pos));
            pos += tc.Text.Length;
        }

        return new string(dest.Slice(0, pos));
    }

    /// <summary>
    /// Builds the message sequence sent to the chat client for a given state.
    /// </summary>
    /// <param name="state">The current workflow state.</param>
    /// <returns>The ordered system + user messages.</returns>
    internal IList<ChatMessage> BuildMessages(TState state)
    {
        ArgumentNullException.ThrowIfNull(state);

        return
        [
            new ChatMessage(ChatRole.System, _configuration.SystemPrompt(state)),
            new ChatMessage(ChatRole.User, _configuration.UserPrompt(state)),
        ];
    }

    private sealed class StreamingResponseAccumulator : IDisposable
    {
        private PooledArrayLease<char> charLease;
        private int charLength;
        private List<ChatResponseUpdate>? fallbackUpdates;
        private bool canFastMaterialize = true;
        private bool anyUpdate;
        private ChatRole? role;
        private string? authorName;
        private string? responseId;
        private string? messageId;
        private string? modelId;
        private DateTimeOffset? createdAt;
        private ChatFinishReason? finishReason;

        public void AppendUpdate(ChatResponseUpdate update, string? chunkText, bool hasRichContent)
        {
            if (!this.canFastMaterialize)
            {
                (this.fallbackUpdates ??= []).Add(update);
                return;
            }

            if (this.RequiresFallback(update, hasRichContent))
            {
                this.TransitionToFallback(update);
                return;
            }

            this.RecordFastUpdate(update, chunkText);
        }

        public (ChatResponse Response, string FullText) Materialize()
        {
            if (!this.canFastMaterialize)
            {
                var updates = this.fallbackUpdates ?? throw new InvalidOperationException("Fallback updates were not initialized.");
                var fallbackAggregate = updates.ToChatResponse();
                return (fallbackAggregate, fallbackAggregate.Text);
            }

            if (!this.anyUpdate)
            {
                return (new ChatResponse(), string.Empty);
            }

            string fullText = this.charLength == 0
                ? string.Empty
                : new string(this.charLease.Span.Slice(0, this.charLength));
            var message = this.charLength == 0
                ? new ChatMessage(this.role ?? ChatRole.Assistant, Array.Empty<AIContent>())
                : new ChatMessage(this.role ?? ChatRole.Assistant, fullText);
            message.AuthorName = this.authorName;
            message.MessageId = this.messageId;
            message.CreatedAt = this.createdAt;
            var aggregate = new ChatResponse(message)
            {
                ResponseId = this.responseId,
                ModelId = this.modelId,
                CreatedAt = this.createdAt,
                FinishReason = this.finishReason,
            };
            return (aggregate, fullText);
        }

        public void Dispose() => this.charLease.Dispose();

        private bool RequiresFallback(ChatResponseUpdate update, bool hasRichContent) =>
            hasRichContent
            || update.AdditionalProperties is not null
            || update.RawRepresentation is not null
            || (this.anyUpdate && update.Role is not null && update.Role != (this.role ?? ChatRole.Assistant))
            || (!string.IsNullOrEmpty(this.authorName) && !string.IsNullOrEmpty(update.AuthorName) && !string.Equals(update.AuthorName, this.authorName, StringComparison.Ordinal))
            || (this.anyUpdate && update.MessageId is not null && !string.Equals(update.MessageId, this.messageId, StringComparison.Ordinal));

        private void TransitionToFallback(ChatResponseUpdate update)
        {
            this.canFastMaterialize = false;
            this.fallbackUpdates = new List<ChatResponseUpdate>(4);
            if (this.anyUpdate)
            {
                string? prefixText = this.charLength == 0
                    ? null
                    : new string(this.charLease.Span.Slice(0, this.charLength));
                this.fallbackUpdates.Add(new ChatResponseUpdate(this.role, prefixText)
                {
                    AuthorName = this.authorName,
                    ResponseId = this.responseId,
                    MessageId = this.messageId,
                    ModelId = this.modelId,
                    CreatedAt = this.createdAt,
                    FinishReason = this.finishReason,
                });
            }

            this.fallbackUpdates.Add(update);
        }

        private void RecordFastUpdate(ChatResponseUpdate update, string? chunkText)
        {
            this.anyUpdate = true;
            this.role ??= update.Role;
            if (update.AuthorName is not null)
            {
                this.authorName = update.AuthorName;
            }

            this.messageId ??= update.MessageId;
            if (update.ResponseId is not null)
            {
                this.responseId = update.ResponseId;
            }

            if (update.ModelId is not null)
            {
                this.modelId = update.ModelId;
            }

            if (update.CreatedAt is not null)
            {
                this.createdAt = update.CreatedAt;
            }

            if (update.FinishReason is not null)
            {
                this.finishReason = update.FinishReason;
            }

            if (!string.IsNullOrEmpty(chunkText))
            {
                this.AppendChars(chunkText.AsSpan());
            }
        }

        private void AppendChars(ReadOnlySpan<char> value)
        {
            if (this.charLease.IsEmpty)
            {
                this.charLease = PooledArrayLease<char>.Rent(Math.Max(InitialCharPoolCapacity, value.Length));
            }
            else if (this.charLength + value.Length > this.charLease.Length)
            {
                int nextSize = Math.Max(this.charLease.Length * 2, this.charLength + value.Length);
                using var previous = this.charLease;
                this.charLease = default;
                this.charLease = PooledArrayLease<char>.Rent(nextSize);
                previous.Span.Slice(0, this.charLength).CopyTo(this.charLease.Span);
            }

            value.CopyTo(this.charLease.Span.Slice(this.charLength));
            this.charLength += value.Length;
        }
    }
}
