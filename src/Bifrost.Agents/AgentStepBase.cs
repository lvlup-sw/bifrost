// =============================================================================
// <copyright file="AgentStepBase.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using Microsoft.Extensions.AI;
using Strategos.Abstractions;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Configuration;
using Strategos.Agents.Exceptions;
using Strategos.Steps;

namespace Strategos.Agents;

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
    /// <c>Strategos.Agents.Tests</c> can inspect builder-applied configuration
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
                    cancellationToken).ConfigureAwait(false);
            return await FinalizeAsync(streamedResponse, state, cancellationToken).ConfigureAwait(false);
        }

        ChatResponse<TResult>? response;
        try
        {
            response = await _chatClient.GetResponseAsync<TResult>(
                    messages,
                    _configuration.ChatOptions,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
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

        return await FinalizeAsync(response, state, cancellationToken).ConfigureAwait(false);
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

        return await _configuration.ApplyResult(state, typedResult!, cancellationToken).ConfigureAwait(false);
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
    // Accumulates pure single-message text updates into a pooled ArrayPool<char> buffer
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
        char[]? charBuffer = null;
        int charLength = 0;
        List<ChatResponseUpdate>? fallbackUpdates = null;
        bool canFastMaterialize = true;
        bool anyUpdate = false;
        ChatRole? role = null;
        string? authorName = null;
        string? responseId = null;
        string? messageId = null;
        string? modelId = null;
        DateTimeOffset? createdAt = null;
        ChatFinishReason? finishReason = null;

        var workflowId = context.WorkflowId;
        var stepName = context.StepName;

        var enumerator = _chatClient
            .GetStreamingResponseAsync(messages, _configuration.ChatOptions, cancellationToken)
            .GetAsyncEnumerator(cancellationToken);
        try
        {
            try
            {
                while (await enumerator.MoveNextAsync().ConfigureAwait(false))
                {
                    var update = enumerator.Current;
                    var chunkText = ExtractUpdateText(update, out bool hasRichContent);

                    if (canFastMaterialize)
                    {
                        if (hasRichContent
                            || update.AdditionalProperties is not null
                            || update.RawRepresentation is not null
                            || (anyUpdate && update.Role is not null && update.Role != (role ?? ChatRole.Assistant))
                            || (!string.IsNullOrEmpty(authorName) && !string.IsNullOrEmpty(update.AuthorName) && !string.Equals(update.AuthorName, authorName, StringComparison.Ordinal))
                            || (anyUpdate && update.MessageId is not null && !string.Equals(update.MessageId, messageId, StringComparison.Ordinal)))
                        {
                            canFastMaterialize = false;
                            fallbackUpdates = new List<ChatResponseUpdate>(4);
                            if (anyUpdate)
                            {
                                var prefixText = charLength == 0 ? null : new string(charBuffer!, 0, charLength);
                                fallbackUpdates.Add(new ChatResponseUpdate(role, prefixText)
                                {
                                    AuthorName = authorName,
                                    ResponseId = responseId,
                                    MessageId = messageId,
                                    ModelId = modelId,
                                    CreatedAt = createdAt,
                                    FinishReason = finishReason,
                                });
                            }

                            fallbackUpdates.Add(update);
                        }
                        else
                        {
                            anyUpdate = true;
                            role ??= update.Role;
                            if (update.AuthorName is not null)
                            {
                                authorName = update.AuthorName;
                            }

                            messageId ??= update.MessageId;
                            if (update.ResponseId is not null)
                            {
                                responseId = update.ResponseId;
                            }

                            if (update.ModelId is not null)
                            {
                                modelId = update.ModelId;
                            }

                            if (update.CreatedAt is not null)
                            {
                                createdAt = update.CreatedAt;
                            }

                            if (update.FinishReason is not null)
                            {
                                finishReason = update.FinishReason;
                            }

                            if (!string.IsNullOrEmpty(chunkText))
                            {
                                AppendChars(ref charBuffer, ref charLength, chunkText.AsSpan());
                            }
                        }
                    }
                    else
                    {
                        fallbackUpdates!.Add(update);
                    }

                    if (!string.IsNullOrEmpty(chunkText))
                    {
                        try
                        {
                            var tokenTask = handler.OnTokenReceivedAsync(chunkText, workflowId, stepName, cancellationToken);
                            if (!tokenTask.IsCompletedSuccessfully)
                            {
                                await tokenTask.ConfigureAwait(false);
                            }
                        }
                        catch (OperationCanceledException)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            throw new AgentStreamingException(
                                "Streaming token handler failed mid-stream.", ex);
                        }
                    }
                }
            }
            finally
            {
                await enumerator.DisposeAsync().ConfigureAwait(false);
            }

            ChatResponse aggregate;
            string fullText;
            if (canFastMaterialize)
            {
                if (!anyUpdate)
                {
                    aggregate = new ChatResponse();
                    fullText = string.Empty;
                }
                else
                {
                    fullText = charLength == 0 ? string.Empty : new string(charBuffer!, 0, charLength);
                    var message = charLength == 0
                        ? new ChatMessage(role ?? ChatRole.Assistant, Array.Empty<AIContent>())
                        : new ChatMessage(role ?? ChatRole.Assistant, fullText);
                    message.AuthorName = authorName;
                    message.MessageId = messageId;
                    message.CreatedAt = createdAt;
                    aggregate = new ChatResponse(message)
                    {
                        ResponseId = responseId,
                        ModelId = modelId,
                        CreatedAt = createdAt,
                        FinishReason = finishReason,
                    };
                }
            }
            else
            {
                aggregate = fallbackUpdates!.ToChatResponse();
                fullText = aggregate.Text;
            }

            try
            {
                var completionTask = handler.OnResponseCompletedAsync(fullText, workflowId, stepName, cancellationToken);
                if (!completionTask.IsCompletedSuccessfully)
                {
                    await completionTask.ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                throw new AgentStreamingException(
                    "Streaming completion handler failed.", ex);
            }

            return new ChatResponse<TResult>(aggregate, AIJsonUtilities.DefaultOptions);
        }
        finally
        {
            if (charBuffer is not null)
            {
                ArrayPool<char>.Shared.Return(charBuffer);
            }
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
            if (contents[0] is TextContent singleText)
            {
                hasRichContent = singleText.AdditionalProperties is not null
                    || singleText.Annotations is not null
                    || singleText.RawRepresentation is not null;
                return singleText.Text;
            }

            hasRichContent = true;
            return null;
        }

        hasRichContent = false;
        TextContent? firstText = null;
        int totalLength = 0;
        int textParts = 0;
        for (int i = 0; i < count; i++)
        {
            if (contents[i] is TextContent tc)
            {
                if (tc.AdditionalProperties is not null || tc.Annotations is not null || tc.RawRepresentation is not null)
                {
                    hasRichContent = true;
                }

                if (!string.IsNullOrEmpty(tc.Text))
                {
                    firstText ??= tc;
                    totalLength += tc.Text.Length;
                    textParts++;
                }
            }
            else
            {
                hasRichContent = true;
            }
        }

        if (textParts == 0)
        {
            return null;
        }

        if (textParts == 1)
        {
            return firstText!.Text;
        }

        var rented = ArrayPool<char>.Shared.Rent(totalLength);
        try
        {
            int pos = 0;
            for (int i = 0; i < count; i++)
            {
                if (contents[i] is TextContent tc && !string.IsNullOrEmpty(tc.Text))
                {
                    tc.Text.AsSpan().CopyTo(rented.AsSpan(pos));
                    pos += tc.Text.Length;
                }
            }

            return new string(rented, 0, pos);
        }
        finally
        {
            ArrayPool<char>.Shared.Return(rented);
        }
    }

    private static void AppendChars(ref char[]? buffer, ref int length, ReadOnlySpan<char> value)
    {
        if (buffer is null)
        {
            buffer = ArrayPool<char>.Shared.Rent(Math.Max(InitialCharPoolCapacity, value.Length));
        }
        else if (length + value.Length > buffer.Length)
        {
            int nextSize = Math.Max(buffer.Length * 2, length + value.Length);
            var grown = ArrayPool<char>.Shared.Rent(nextSize);
            buffer.AsSpan(0, length).CopyTo(grown);
            ArrayPool<char>.Shared.Return(buffer);
            buffer = grown;
        }

        value.CopyTo(buffer.AsSpan(length));
        length += value.Length;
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
}
