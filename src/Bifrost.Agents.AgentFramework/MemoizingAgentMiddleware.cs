// =============================================================================
// <copyright file="MemoizingAgentMiddleware.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Agents.Workers;
using Bifrost.Buffers;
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

    private static readonly JsonWriterOptions PromptDigestWriterOptions = new()
    {
        Indented = AIJsonUtilities.DefaultOptions.WriteIndented,
        IndentCharacter = AIJsonUtilities.DefaultOptions.IndentCharacter,
        IndentSize = AIJsonUtilities.DefaultOptions.IndentSize,
        NewLine = AIJsonUtilities.DefaultOptions.NewLine,
        Encoder = AIJsonUtilities.DefaultOptions.Encoder,
    };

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

        var replayedUpdates = await TryReadReplayedUpdatesAsync(scope, stepKey, activity, cancellationToken);
        if (replayedUpdates is not null)
        {
            foreach (var replayedUpdate in replayedUpdates)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return replayedUpdate;
            }

            yield break;
        }

        var collected = new List<ChatResponseUpdate>();
        await using (var enumerator = base.GetStreamingResponseAsync(snapshot, options, cancellationToken).GetAsyncEnumerator(cancellationToken))
        {
            while (await MoveNextWithActivityAsync(enumerator, activity))
            {
                var update = enumerator.Current;
                collected.Add(update);
                yield return update;
            }
        }

        await CommitStreamedResponseAsync(scope, stepKey, collected, activity, cancellationToken);
    }

    private static async ValueTask<ChatResponseUpdate[]?> TryReadReplayedUpdatesAsync(
        AttemptStepMemoScope scope,
        string stepKey,
        Activity? activity,
        CancellationToken cancellationToken)
    {
        if (scope.Context.StepMemoizer is not { } memoizer)
        {
            return null;
        }

        var attemptKey = new AttemptStepKey(scope.Context.Tenant, scope.Context.EffectId.ToString("N"), stepKey);
        try
        {
            if (await memoizer.TryReadAsync(attemptKey, ChatStepSchemaId, cancellationToken) is not { } cached)
            {
                return null;
            }

            var replayed = cached.Deserialize(ChatResponseTypeInfo)
                ?? throw new InvalidOperationException("The memoized step value could not be deserialized as 'ChatResponse'.");
            scope.MarkChatReplayed();
            activity?.SetTag("bifrost.memo.replayed", true);
            return PrepareReplayedUpdates(replayed);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    private static ChatResponseUpdate[] PrepareReplayedUpdates(ChatResponse replayed)
    {
        var replayedUpdates = replayed.ToChatResponseUpdates();
        if (replayed.ContinuationToken is { } replayedToken && replayedUpdates.Length > 0)
        {
            replayedUpdates[^1].ContinuationToken = replayedToken;
        }

        return replayedUpdates;
    }

    private static async ValueTask<bool> MoveNextWithActivityAsync(
        IAsyncEnumerator<ChatResponseUpdate> enumerator,
        Activity? activity)
    {
        try
        {
            return await enumerator.MoveNextAsync();
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    private static async ValueTask CommitStreamedResponseAsync(
        AttemptStepMemoScope scope,
        string stepKey,
        List<ChatResponseUpdate> collected,
        Activity? activity,
        CancellationToken cancellationToken)
    {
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

    internal static string ComputePromptDigest(ChatMessage[] messages)
    {
        using var writerScope = PooledJsonWriterScope.Rent(PromptDigestWriterOptions);
        JsonSerializer.Serialize(writerScope.Writer, messages, ChatMessagesTypeInfo);
        writerScope.Writer.Flush();
        return Utf8Sha256.HexLower(writerScope.WrittenSpan);
    }
}

/// <summary>
/// <see cref="DelegatingAIFunction"/> that routes each tool invocation inside a <see cref="DurableAgentRunner"/> turn
/// through <see cref="JobAttemptContext.RunAsync{T}"/> so retried attempts replay completed tool outputs deterministically.
/// </summary>
public sealed class MemoizingAIFunction : DelegatingAIFunction
{
    private const string ToolStepSchemaId = "bifrost.agent-framework.tool-output.v1";

    private static readonly JsonElement NullJsonElement = DetachedJson.ParseElement("null"u8);
    private static readonly string EmptyObjectSha256 = Utf8Sha256.HexLower("{}"u8);
    private static readonly Comparison<KeyValuePair<string, object?>> CompareArgumentsByKeyOrdinal =
        static (left, right) => string.CompareOrdinal(left.Key, right.Key);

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
            return NullJsonElement;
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
            return EmptyObjectSha256;
        }

        using var pairs = PooledArrayLease<KeyValuePair<string, object?>>.Rent(arguments.Count);
        int count = 0;
        foreach (var pair in arguments)
        {
            pairs[count++] = pair;
        }

        var slice = pairs.Span[..count];
        slice.Sort(CompareArgumentsByKeyOrdinal);

        var runtimeOptions = options.TypeInfoResolver is not null ? options : AIJsonUtilities.DefaultOptions;
        using var writerScope = PooledJsonWriterScope.RentDefaultEscaping();
        var writer = writerScope.Writer;
        writer.WriteStartObject();
        for (int i = 0; i < slice.Length; i++)
        {
            writer.WritePropertyName(slice[i].Key);
            WriteArgumentValue(writer, slice[i].Value, runtimeOptions);
        }

        writer.WriteEndObject();
        writer.Flush();
        return Utf8Sha256.HexLower(writerScope.WrittenSpan);
    }

    private static void WriteArgumentValue(Utf8JsonWriter writer, object? value, JsonSerializerOptions runtimeOptions)
    {
        if (value is null)
        {
            writer.WriteNullValue();
            return;
        }

        if (value is JsonElement element)
        {
            element.WriteTo(writer);
            return;
        }

        JsonSerializer.Serialize(writer, value, value.GetType(), runtimeOptions);
    }
}
