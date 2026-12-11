// =============================================================================
// <copyright file="MemoizingAgentMiddleware.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Agents.Workers;
using Bifrost.Execution;

using Microsoft.Extensions.AI;

namespace Bifrost.Agents.AgentFramework;

internal sealed class AttemptStepMemoScope
{
    private static readonly AsyncLocal<AttemptStepMemoScope?> Ambient = new();

    private int chatCallCount;
    private int replayedChatCallCount;
    private int toolCallCount;
    private int replayedToolCallCount;

    internal AttemptStepMemoScope(JobAttemptContext context, string sessionId, AgentToolSession? toolSession)
    {
        this.Context = context;
        this.SessionId = sessionId;
        this.ToolSession = toolSession;
    }

    internal static AttemptStepMemoScope? Current => Ambient.Value;

    internal JobAttemptContext Context { get; }

    internal string SessionId { get; }

    internal AgentToolSession? ToolSession { get; }

    internal int ChatCallCount => Volatile.Read(ref this.chatCallCount);

    internal int ReplayedChatCallCount => Volatile.Read(ref this.replayedChatCallCount);

    internal int ToolCallCount => Volatile.Read(ref this.toolCallCount);

    internal int ReplayedToolCallCount => Volatile.Read(ref this.replayedToolCallCount);

    internal static Lease Push(AttemptStepMemoScope scope)
    {
        var previous = Ambient.Value;
        Ambient.Value = scope;
        return new Lease(previous);
    }

    /// <summary>Sets <paramref name="scope"/>, which can be null, as the ambient scope until the lease is disposed.</summary>
    internal static Lease Swap(AttemptStepMemoScope? scope)
    {
        var previous = Ambient.Value;
        Ambient.Value = scope;
        return new Lease(previous);
    }

    internal int NextChatOrdinal() => Interlocked.Increment(ref this.chatCallCount);

    internal void MarkChatReplayed() => Interlocked.Increment(ref this.replayedChatCallCount);

    internal int NextToolOrdinal() => Interlocked.Increment(ref this.toolCallCount);

    internal void MarkToolReplayed() => Interlocked.Increment(ref this.replayedToolCallCount);

    internal readonly struct Lease(AttemptStepMemoScope? previous) : IDisposable
    {
        public void Dispose() => Ambient.Value = previous;
    }
}

/// <summary>
/// <see cref="DelegatingChatClient"/> that routes each non-streaming and streaming model round-trip inside a <see cref="DurableAgentRunner"/> turn
/// through <see cref="JobAttemptContext.RunAsync{T}"/> so retried attempts replay completed model turns without re-invoking the provider.
/// </summary>
public sealed class MemoizingAgentChatClient : DelegatingChatClient
{
    private const string ChatStepSchemaId = "bifrost.agent-framework.chat-response.v1";

    private static readonly JsonTypeInfo<ChatMessage[]> ChatMessagesTypeInfo =
        (JsonTypeInfo<ChatMessage[]>)AIJsonUtilities.DefaultOptions.GetTypeInfo(typeof(ChatMessage[]));

    private static readonly JsonTypeInfo<ChatResponse> ChatResponseTypeInfo =
        (JsonTypeInfo<ChatResponse>)AIJsonUtilities.DefaultOptions.GetTypeInfo(typeof(ChatResponse));

    /// <summary>
    /// Initializes a new instance of the <see cref="MemoizingAgentChatClient"/> class wrapping <paramref name="innerClient"/>.
    /// </summary>
    /// <param name="innerClient">The underlying transport chat client prior to automatic tool invocation wrapping.</param>
    public MemoizingAgentChatClient(IChatClient innerClient)
        : base(innerClient)
    {
    }

    /// <inheritdoc />
    public override async Task<ChatResponse> GetResponseAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        var scope = AttemptStepMemoScope.Current;
        if (scope is null)
        {
            return await base.GetResponseAsync(messages, options, cancellationToken);
        }

        int ordinal = scope.NextChatOrdinal();
        using var activity = AgentFrameworkTelemetry.StartChat(scope, ordinal);
        var snapshot = messages as ChatMessage[] ?? messages.ToArray();
        string promptDigest = ComputePromptDigest(snapshot);
        string stepKey = $"maf-chat:{ordinal}:{promptDigest}";
        bool executedLive = false;
        try
        {
            var response = await scope.Context.RunAsync(
                stepKey,
                ChatResponseTypeInfo,
                async ct =>
                {
                    executedLive = true;
                    return await base.GetResponseAsync(snapshot, options, ct);
                },
                ChatStepSchemaId,
                cancellationToken);
            if (!executedLive)
            {
                scope.MarkChatReplayed();
            }

            activity?.SetTag("bifrost.memo.replayed", !executedLive);
            return response;
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    /// <inheritdoc />
    public override IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        var scope = AttemptStepMemoScope.Current;
        if (scope is null)
        {
            return base.GetStreamingResponseAsync(messages, options, cancellationToken);
        }

        var snapshot = messages as ChatMessage[] ?? messages.ToArray();
        return this.StreamMemoizedAsync(scope, snapshot, options, cancellationToken);
    }

    private async IAsyncEnumerable<ChatResponseUpdate> StreamMemoizedAsync(
        AttemptStepMemoScope scope,
        ChatMessage[] snapshot,
        ChatOptions? options,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        int ordinal = scope.NextChatOrdinal();
        using var activity = AgentFrameworkTelemetry.StartChat(scope, ordinal);
        string promptDigest = ComputePromptDigest(snapshot);
        string stepKey = $"maf-chat:{ordinal}:{promptDigest}";

        if (scope.Context.StepMemoizer is { } memoizer)
        {
            var attemptKey = new AttemptStepKey(scope.Context.Tenant, scope.Context.EffectId.ToString("N"), stepKey);
            ChatResponse? replayed = null;
            try
            {
                if (await memoizer.TryReadAsync(attemptKey, ChatStepSchemaId, cancellationToken) is not null)
                {
                    replayed = await scope.Context.RunAsync(
                        stepKey,
                        ChatResponseTypeInfo,
                        static _ => throw new InvalidOperationException("Expected memoized chat response."),
                        ChatStepSchemaId,
                        cancellationToken);
                    scope.MarkChatReplayed();
                    activity?.SetTag("bifrost.memo.replayed", true);
                }
            }
            catch (Exception ex)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                throw;
            }

            if (replayed is not null)
            {
                var replayedUpdates = replayed.ToChatResponseUpdates();
                if (replayed.ContinuationToken is { } replayedToken && replayedUpdates.Length > 0)
                {
                    replayedUpdates[^1].ContinuationToken = replayedToken;
                }

                foreach (var replayedUpdate in replayedUpdates)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return replayedUpdate;
                }

                yield break;
            }
        }

        var collected = new List<ChatResponseUpdate>();
        await using (var enumerator = base.GetStreamingResponseAsync(snapshot, options, cancellationToken).GetAsyncEnumerator(cancellationToken))
        {
            while (true)
            {
                bool hasNext;
                try
                {
                    hasNext = await enumerator.MoveNextAsync();
                }
                catch (Exception ex)
                {
                    activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                    throw;
                }

                if (!hasNext)
                {
                    break;
                }

                var update = enumerator.Current;
                collected.Add(update);
                yield return update;
            }
        }

        try
        {
            var aggregated = collected.ToChatResponse();
            if (aggregated.ContinuationToken is null && collected.Count > 0 && collected[^1].ContinuationToken is { } liveToken)
            {
                aggregated.ContinuationToken = liveToken;
            }

            var committed = await scope.Context.RunAsync(
                stepKey,
                ChatResponseTypeInfo,
                _ => ValueTask.FromResult(aggregated),
                ChatStepSchemaId,
                cancellationToken);
            if (!ReferenceEquals(committed, aggregated)
                && !JsonElement.DeepEquals(
                    JsonSerializer.SerializeToElement(committed, ChatResponseTypeInfo),
                    JsonSerializer.SerializeToElement(aggregated, ChatResponseTypeInfo)))
            {
                throw new InvalidOperationException(
                    "A concurrent turn committed a different response for this step. Retry the turn to replay the committed response.");
            }

            activity?.SetTag("bifrost.memo.replayed", false);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    private static string ComputePromptDigest(ChatMessage[] messages)
    {
        byte[] utf8 = JsonSerializer.SerializeToUtf8Bytes(messages, ChatMessagesTypeInfo);
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(utf8, digest);
        return Convert.ToHexStringLower(digest);
    }
}

/// <summary>
/// <see cref="DelegatingAIFunction"/> that routes each tool invocation inside a <see cref="DurableAgentRunner"/> turn
/// through <see cref="JobAttemptContext.RunAsync{T}"/> so retried attempts replay completed tool outputs deterministically.
/// </summary>
public sealed class MemoizingAIFunction : DelegatingAIFunction
{
    private const string ToolStepSchemaId = "bifrost.agent-framework.tool-output.v1";

    private static readonly JsonTypeInfo<JsonElement> JsonElementTypeInfo =
        (JsonTypeInfo<JsonElement>)AIJsonUtilities.DefaultOptions.GetTypeInfo(typeof(JsonElement));

    /// <summary>
    /// Initializes a new instance of the <see cref="MemoizingAIFunction"/> class wrapping <paramref name="innerFunction"/>.
    /// </summary>
    /// <param name="innerFunction">The underlying <see cref="AIFunction"/> tool.</param>
    public MemoizingAIFunction(AIFunction innerFunction)
        : base(innerFunction)
    {
    }

    /// <inheritdoc />
    protected override async ValueTask<object?> InvokeCoreAsync(
        AIFunctionArguments arguments,
        CancellationToken cancellationToken)
    {
        var scope = AttemptStepMemoScope.Current;
        if (scope is null)
        {
            return await base.InvokeCoreAsync(arguments, cancellationToken);
        }

        int ordinal = scope.NextToolOrdinal();
        using var activity = AgentFrameworkTelemetry.StartTool(scope, this.Name, ordinal);
        string argDigest = ComputeArgumentsDigest(arguments, this.JsonSerializerOptions);
        string stepKey = $"maf-tool:{ordinal}:{this.Name}:{argDigest}";
        bool executedLive = false;
        try
        {
            var element = await scope.Context.RunAsync(
                stepKey,
                JsonElementTypeInfo,
                async ct =>
                {
                    executedLive = true;
                    object? raw = await base.InvokeCoreAsync(arguments, ct);
                    return SerializeToolResult(raw, this.JsonSerializerOptions);
                },
                ToolStepSchemaId,
                cancellationToken);
            if (!executedLive)
            {
                scope.MarkToolReplayed();
            }

            activity?.SetTag("bifrost.memo.replayed", !executedLive);
            return UnwrapToolResult(element);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    internal static JsonElement SerializeToolResult(object? value, JsonSerializerOptions options)
    {
        if (value is null)
        {
            using var nullDoc = JsonDocument.Parse("null");
            return nullDoc.RootElement.Clone();
        }

        if (value is JsonElement element)
        {
            return element.Clone();
        }

        var runtimeOptions = options.TypeInfoResolver is not null ? options : AIJsonUtilities.DefaultOptions;
        return JsonSerializer.SerializeToElement(value, value.GetType(), runtimeOptions);
    }

    internal static object? UnwrapToolResult(JsonElement element) =>
        element.ValueKind switch
        {
            JsonValueKind.Null or JsonValueKind.Undefined => null,
            JsonValueKind.String => element.GetString(),
            _ => element.Clone(),
        };

    internal static string ComputeArgumentsDigest(AIFunctionArguments? arguments, JsonSerializerOptions options)
    {
        if (arguments is null || arguments.Count == 0)
        {
            Span<byte> emptyHash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData("{}"u8, emptyHash);
            return Convert.ToHexStringLower(emptyHash);
        }

        var ordered = new SortedDictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var pair in arguments)
        {
            ordered[pair.Key] = SerializeToolResult(pair.Value, options);
        }

        var buffer = new System.Buffers.ArrayBufferWriter<byte>(256);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var pair in ordered)
            {
                writer.WritePropertyName(pair.Key);
                pair.Value.WriteTo(writer);
            }

            writer.WriteEndObject();
        }

        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(buffer.WrittenSpan, digest);
        return Convert.ToHexStringLower(digest);
    }
}
