// =============================================================================
// <copyright file="StrategosFunctionsChatClient.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.AI;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Exceptions;
using Strategos.Agents.Extensions;

namespace Strategos.Agents.Configuration;

/// <summary>
/// Thin delegating chat client that surfaces the accumulated <see cref="AIFunction"/>
/// tools (registered via <c>AgentStepBuilder.WithTool</c>) as a named, inspectable
/// chain step (DR-4, DR-6) AND injects them into the per-request
/// <see cref="ChatOptions.Tools"/> so a subsequent
/// <see cref="FunctionInvokingChatClient"/> (added via
/// <c>FunctionInvokingChatClientBuilderExtensions.UseFunctionInvocation</c>) can
/// look up requested tool names. Without the injection, the downstream invoker
/// observes <c>options.Tools == null</c>, reports <c>FunctionStatus.NotFound</c>,
/// and emits a synthetic tool-error message instead of running the tool.
/// </summary>
/// <remarks>
/// <para>
/// Marked <c>internal</c> — this type is an implementation detail of
/// <c>AgentStepBuilder.Build</c> and not part of the public surface. Tests in
/// <c>Strategos.Agents.Tests</c> see it through <c>InternalsVisibleTo</c>.
/// </para>
/// <para>
/// Tool-source resolution (DR-9): each registered <see cref="IToolSource"/> is
/// resolved lazily on the first per-request call to <c>GetResponseAsync</c> /
/// <c>GetStreamingResponseAsync</c>. Each source is resolved at most once and the
/// aggregated <see cref="AIFunction"/>s are cached for the lifetime of this
/// middleware instance, then merged into <see cref="ChatOptions.Tools"/> after the
/// host-supplied and Strategos-registered tools. If resolution fails, the cache
/// stays empty and the next request retries. Conforming adapters (those that throw
/// an <see cref="AgentException"/> subtype) propagate unchanged; foreign exceptions
/// are wrapped in <see cref="AgentToolSourceException"/> (AGAG007) after URI
/// user-info redaction (DR-10 / #85). Cancellation flows through unwrapped.
/// </para>
/// <para>
/// Name-collision precedence (host &gt; Strategos &gt; tool-sources): the host's
/// per-request <see cref="ChatOptions.Tools"/> express the most specific intent
/// and win. Strategos in-process tools win over source-discovered tools because the
/// agent owns its own contract while sources are fallback skill providers. Among
/// tool-sources, registration order decides.
/// </para>
/// </remarks>
internal sealed class StrategosFunctionsChatClient : DelegatingChatClient
{
    private const int SmallHostToolsThreshold = 8;

    private readonly IReadOnlyList<IToolSource> _toolSources;
#pragma warning disable CA2213 // SemaphoreSlim without AvailableWaitHandle holds no unmanaged handle
    private readonly SemaphoreSlim _resolveLock = new(1, 1);
#pragma warning restore CA2213
    private AITool[]? _cachedMergedTools;

    /// <summary>Initializes a new instance of the <see cref="StrategosFunctionsChatClient"/> class.</summary>
    /// <param name="innerClient">The wrapped inner chat client.</param>
    /// <param name="tools">The Strategos-registered <see cref="AIFunction"/> tools.</param>
    /// <param name="toolSources">Registered tool sources (DR-9); each resolved lazily on first request. Never null; may be empty.</param>
    public StrategosFunctionsChatClient(
        IChatClient innerClient,
        IReadOnlyList<AIFunction> tools,
        IReadOnlyList<IToolSource> toolSources)
        : base(innerClient)
    {
        ArgumentNullException.ThrowIfNull(tools);
        ArgumentNullException.ThrowIfNull(toolSources);
        Tools = tools;
        _toolSources = toolSources;

        if (toolSources.Count == 0)
        {
            _cachedMergedTools = BuildDeduplicatedMergedArray(tools, Array.Empty<AIFunction>());
        }
    }

    /// <summary>Gets the Strategos-registered AIFunction tools carried by this chain step.</summary>
    public IReadOnlyList<AIFunction> Tools { get; }

    /// <inheritdoc/>
    public override object? GetService(Type serviceType, object? serviceKey = null)
    {
        ArgumentNullException.ThrowIfNull(serviceType);

        if (serviceKey is null && serviceType.IsInstanceOfType(this))
        {
            return this;
        }

        return base.GetService(serviceType, serviceKey);
    }

    /// <inheritdoc/>
    public override Task<ChatResponse> GetResponseAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var cached = Volatile.Read(ref _cachedMergedTools);
        if (cached is not null)
        {
            var merged = MergeWithCachedTools(options, cached);
            return base.GetResponseAsync(messages, merged, cancellationToken);
        }

        return GetResponseSlowAsync(messages, options, cancellationToken);
    }

    /// <inheritdoc/>
    public override IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var cached = Volatile.Read(ref _cachedMergedTools);
        if (cached is not null)
        {
            var merged = MergeWithCachedTools(options, cached);
            return base.GetStreamingResponseAsync(messages, merged, cancellationToken);
        }

        return GetStreamingResponseSlowAsync(messages, options, cancellationToken);
    }

    private async Task<ChatResponse> GetResponseSlowAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options,
        CancellationToken cancellationToken)
    {
        var cached = await ResolveMergedToolsAsync(cancellationToken).ConfigureAwait(false);
        var merged = MergeWithCachedTools(options, cached);
        return await base.GetResponseAsync(messages, merged, cancellationToken).ConfigureAwait(false);
    }

    private async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseSlowAsync(
        IEnumerable<ChatMessage> messages,
        ChatOptions? options,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var cached = await ResolveMergedToolsAsync(cancellationToken).ConfigureAwait(false);
        var merged = MergeWithCachedTools(options, cached);
        await foreach (var update in base.GetStreamingResponseAsync(messages, merged, cancellationToken).ConfigureAwait(false))
        {
            yield return update;
        }
    }

    // Clone so we never mutate caller state — MEAI exposes Clone() on ChatOptions.
    // Fast-paths empty host options with a single pre-deduplicated array copy, and
    // avoids HashSet allocations when host options carry a small number of tools.

    /// <summary>
    /// Produces a per-request <see cref="ChatOptions"/> that merges host-supplied tools
    /// with the cached pre-deduplicated <c>[Strategos, sources]</c> array without mutating
    /// the caller-supplied <paramref name="options"/>.
    /// </summary>
    private static ChatOptions MergeWithCachedTools(ChatOptions? options, AITool[] mergedStrategosAndSourceTools)
    {
        var clone = options?.Clone() ?? new ChatOptions();
        if (mergedStrategosAndSourceTools.Length == 0)
        {
            return clone;
        }

        var target = clone.Tools;
        if (target is null || target.Count == 0)
        {
            clone.Tools = new List<AITool>(mergedStrategosAndSourceTools);
            return clone;
        }

        int hostCount = target.Count;
        if (target is List<AITool> list)
        {
            list.EnsureCapacity(hostCount + mergedStrategosAndSourceTools.Length);
        }

        if (hostCount <= SmallHostToolsThreshold)
        {
            for (int i = 0; i < mergedStrategosAndSourceTools.Length; i++)
            {
                var candidate = mergedStrategosAndSourceTools[i];
                if (!ContainsInPrefix(target, hostCount, candidate))
                {
                    target.Add(candidate);
                }
            }

            return clone;
        }

        var existingRefs = new HashSet<AITool>(hostCount, ReferenceEqualityComparer.Instance);
        var existingNames = new HashSet<string>(hostCount, StringComparer.Ordinal);
        for (int i = 0; i < hostCount; i++)
        {
            var hostTool = target[i];
            existingRefs.Add(hostTool);
            if (!string.IsNullOrEmpty(hostTool.Name))
            {
                existingNames.Add(hostTool.Name);
            }
        }

        for (int i = 0; i < mergedStrategosAndSourceTools.Length; i++)
        {
            var candidate = mergedStrategosAndSourceTools[i];
            if (existingRefs.Contains(candidate))
            {
                continue;
            }

            if (!string.IsNullOrEmpty(candidate.Name) && existingNames.Contains(candidate.Name))
            {
                continue;
            }

            target.Add(candidate);
        }

        return clone;
    }

    private static bool ContainsInPrefix(IList<AITool> hostTools, int hostCount, AITool candidate)
    {
        var candidateName = candidate.Name;
        bool hasName = !string.IsNullOrEmpty(candidateName);
        for (int i = 0; i < hostCount; i++)
        {
            var existing = hostTools[i];
            if (ReferenceEquals(existing, candidate))
            {
                return true;
            }

            if (hasName && string.Equals(existing.Name, candidateName, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static AITool[] BuildDeduplicatedMergedArray(
        IReadOnlyList<AIFunction> strategosTools,
        IReadOnlyList<AIFunction> sourceTools)
    {
        int totalUpperBound = strategosTools.Count + sourceTools.Count;
        if (totalUpperBound == 0)
        {
            return [];
        }

        var merged = new List<AITool>(totalUpperBound);
        var existingRefs = new HashSet<AITool>(totalUpperBound, ReferenceEqualityComparer.Instance);
        var existingNames = new HashSet<string>(totalUpperBound, StringComparer.Ordinal);

        AppendDeduplicated(merged, strategosTools, existingRefs, existingNames);
        AppendDeduplicated(merged, sourceTools, existingRefs, existingNames);

        return merged.Count == 0 ? [] : merged.ToArray();
    }

    private static void AppendDeduplicated(
        List<AITool> target,
        IReadOnlyList<AIFunction> source,
        HashSet<AITool> existingRefs,
        HashSet<string> existingNames)
    {
        for (int i = 0; i < source.Count; i++)
        {
            var tool = source[i];
            if (!existingRefs.Add(tool))
            {
                continue;
            }

            if (!string.IsNullOrEmpty(tool.Name) && !existingNames.Add(tool.Name))
            {
                continue;
            }

            target.Add(tool);
        }
    }

    // Cancellation is not a domain failure — propagate unwrapped.
    //
    // Conforming adapter: already self-redacted; propagate unchanged.
    //
    // Foreign adapter: redact, and never retain the raw ex as inner — it re-leaks the credential via ToString(). (PR #94)

    /// <summary>
    /// Resolves every registered tool source lazily on first call, each at most once,
    /// aggregating their <see cref="AIFunction"/>s in registration order and pre-computing
    /// the deduplicated <c>[Strategos, sources]</c> array. On failure the cache stays empty
    /// so the next call retries.
    /// </summary>
    private async Task<AITool[]> ResolveMergedToolsAsync(CancellationToken cancellationToken)
    {
        var existing = Volatile.Read(ref _cachedMergedTools);
        if (existing is not null)
        {
            return existing;
        }

        await _resolveLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            existing = _cachedMergedTools;
            if (existing is not null)
            {
                return existing;
            }

            var aggregated = new List<AIFunction>();
            for (int i = 0; i < _toolSources.Count; i++)
            {
                var source = _toolSources[i];
                IReadOnlyList<AIFunction>? resolved;
                try
                {
                    resolved = await source.GetToolsAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (AgentException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    var redacted = UriRedaction.RedactUserInfo(ex.Message);
                    var safeInner = redacted == ex.Message ? ex : new Exception($"{ex.GetType().Name}: {redacted}");
                    throw new AgentToolSourceException(redacted, source.GetType().FullName, safeInner);
                }

                if (resolved is not null)
                {
                    for (int j = 0; j < resolved.Count; j++)
                    {
                        aggregated.Add(resolved[j]);
                    }
                }
            }

            var merged = BuildDeduplicatedMergedArray(Tools, aggregated);
            Volatile.Write(ref _cachedMergedTools, merged);
            return merged;
        }
        finally
        {
            _resolveLock.Release();
        }
    }
}

/// <summary>
/// <see cref="ChatClientBuilder"/> extension for registering the Strategos
/// AIFunction tool list as a named, inspectable chain step (DR-6).
/// </summary>
internal static class StrategosFunctionsChatClientBuilderExtensions
{
    /// <summary>
    /// Adds a <see cref="StrategosFunctionsChatClient"/> to the chat pipeline. The
    /// wrapper carries the registered <paramref name="tools"/> forward so a
    /// subsequent <c>UseFunctionInvocation</c> sees them on per-request
    /// <see cref="ChatOptions.Tools"/>. Each source in <paramref name="toolSources"/>
    /// is resolved lazily on first request and merged after the host- and
    /// Strategos-supplied tools (DR-9).
    /// </summary>
    /// <param name="builder">The <see cref="ChatClientBuilder"/>.</param>
    /// <param name="tools">The accumulated AIFunction tools from the builder.</param>
    /// <param name="toolSources">Registered tool sources; resolved lazily. Never null; may be empty.</param>
    /// <returns>The same <paramref name="builder"/> for fluent chaining.</returns>
    public static ChatClientBuilder UseStrategosFunctions(
        this ChatClientBuilder builder,
        IReadOnlyList<AIFunction> tools,
        IReadOnlyList<IToolSource> toolSources)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(tools);
        ArgumentNullException.ThrowIfNull(toolSources);

        return builder.Use(inner => new StrategosFunctionsChatClient(inner, tools, toolSources));
    }
}
