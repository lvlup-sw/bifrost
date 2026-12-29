// =============================================================================
// <copyright file="AgentTools.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Schema;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Execution;

namespace Bifrost.Agents.Workers;

/// <summary>A typed host tool with an explicit grant and fixed callback.</summary>
public sealed class AgentTool
{
    private readonly Func<AgentAttempt, JsonElement, CancellationToken, ValueTask<JsonElement>> invoke;

    private AgentTool(
        string name,
        string requiredGrant,
        JsonElement inputSchema,
        Func<AgentAttempt, JsonElement, CancellationToken, ValueTask<JsonElement>> invoke)
    {
        this.Name = name;
        this.RequiredGrant = requiredGrant;
        this.InputSchema = inputSchema;
        this.invoke = invoke;
    }

    /// <summary>The name used in a provider tool request.</summary>
    public string Name { get; }

    /// <summary>The grant required before parsing or running the tool.</summary>
    public string RequiredGrant { get; }

    /// <summary>The JSON Schema of the typed input, exported from its JSON metadata.</summary>
    public JsonElement InputSchema { get; }

    /// <summary>Registers a named, typed tool under an explicit grant.</summary>
    public static AgentTool Create<TInput, TOutput>(
        string name,
        string requiredGrant,
        JsonTypeInfo<TInput> input,
        JsonTypeInfo<TOutput> output,
        Func<AgentAttempt, TInput, CancellationToken, ValueTask<TOutput>> tool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(requiredGrant);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(tool);

        var inputSchema = JsonSerializer.SerializeToElement(JsonSchemaExporter.GetJsonSchemaAsNode(input));
        return new(name, requiredGrant, inputSchema, async (scope, json, cancel) =>
        {
            var typed = json.Deserialize(input);
            if (typed is null)
            {
                throw new JsonException("A typed tool argument is required.");
            }

            return JsonSerializer.SerializeToElement(await tool(scope, typed, cancel), output);
        });
    }

    internal ValueTask<JsonElement> InvokeAsync(AgentAttempt scope, JsonElement arguments, CancellationToken cancellationToken) =>
        this.invoke(scope, arguments, cancellationToken);
}

/// <summary>Records a tool authorization decision without including model arguments or output.</summary>
public sealed record AgentToolDecision(string Tenant, string Actor, string Invocation, string Attempt, string? Tool, AgentToolStatus Status);

/// <summary>Checks current authority for an explicitly granted tool against the trusted attempt.</summary>
public interface IAgentToolAuthorizer
{
    /// <summary>Confirms that the grant remains valid for the actor, tenant, and current attempt.</summary>
    ValueTask<bool> IsAllowedAsync(AgentAttempt attempt, string requiredGrant, CancellationToken cancellationToken);
}

/// <summary>Receives allow and deny decisions under trusted scope before a tool body can execute.</summary>
public interface IAgentToolAudit
{
    /// <summary>Records a typed tool authorization decision.</summary>
    ValueTask RecordAsync(AgentToolDecision decision, CancellationToken cancellationToken);
}

/// <summary>The disposition of one provider tool request.</summary>
public enum AgentToolStatus
{
    /// <summary>The request passed the grant check and the tool was allowed to run.</summary>
    Allowed,

    /// <summary>The tool is unknown or the actor lacks the required grant.</summary>
    Denied,

    /// <summary>The request exceeds the configured per-attempt budget.</summary>
    BudgetExceeded,

    /// <summary>The tool ran, but the serialized response exceeded the allowed bound.</summary>
    OutputLimitExceeded,

    /// <summary>The inference attempt has already ended.</summary>
    Closed,
}

/// <summary>The outcome and optional response of one scoped tool request.</summary>
public sealed record AgentToolCall(AgentToolStatus Status, JsonElement? Output = null);

/// <summary>A call broker scoped to one worker attempt. It captures host authority rather than accepting it from the provider.</summary>
public sealed class AgentToolSession
{
    private readonly AgentAttempt attempt;
    private readonly FrozenDictionary<string, AgentTool> tools;
    private readonly AgentLimits limits;
    private readonly IAgentToolAuthorizer? authorizer;
    private readonly IAgentToolAudit? audit;
    private readonly CancellationToken attemptCancellation;
    private readonly Lock admission = new();
    private readonly AsyncMutex gate;
    private bool closed;
    private int calls;

    internal AgentToolSession(
        AgentAttempt attempt,
        FrozenDictionary<string, AgentTool> tools,
        AgentTool[] sortedTools,
        AgentLimits limits,
        IAgentToolAuthorizer? authorizer,
        IAgentToolAudit? audit,
        AsyncMutex gate,
        CancellationToken cancellationToken)
    {
        this.gate = gate;
        this.attempt = attempt;
        this.tools = tools;
        this.limits = limits;
        this.authorizer = authorizer;
        this.audit = audit;
        this.attemptCancellation = cancellationToken;
        this.Available = BuildAvailableToolNames(sortedTools, attempt.Authority.Grants);
    }

    /// <summary>The subset of registered tools eligible for this actor's grants.</summary>
    public ImmutableArray<string> Available { get; }

    internal AgentAttempt Attempt => this.attempt;

    /// <summary>Invokes one eligible tool or returns a fixed denial before parsing or running the callback.</summary>
    /// <remarks>
    /// Register before CloseAsync can begin draining. A provider retaining this session observes Closed without touching the
    /// disposed gate after the worker exits.
    /// </remarks>
    public async ValueTask<AgentToolCall> InvokeAsync(string name, JsonElement arguments, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        using var linkedScope = DeadlineScope.Link(this.attemptCancellation, cancellationToken);
        var effectiveToken = linkedScope.Token;
        ValueTask<AsyncMutex.Lease> pending;
        lock (this.admission)
        {
            if (this.closed)
            {
                return new(AgentToolStatus.Closed);
            }

            pending = this.gate.AcquireAsync(effectiveToken);
        }

        using var gateLease = await pending;
        if (Volatile.Read(ref this.closed))
        {
            return new(AgentToolStatus.Closed);
        }

        this.tools.TryGetValue(name, out var tool);
        if (tool is null || !await this.IsGrantedAndAuthorizedAsync(tool, effectiveToken))
        {
            await this.RecordAsync(tool?.Name, AgentToolStatus.Denied, effectiveToken);
            return new(AgentToolStatus.Denied);
        }

        if (this.ExceedsInputBudget(arguments))
        {
            await this.RecordAsync(tool.Name, AgentToolStatus.BudgetExceeded, effectiveToken);
            return new(AgentToolStatus.BudgetExceeded);
        }

        if (!await this.RecordAllowAndRecheckAsync(tool, effectiveToken))
        {
            return new(AgentToolStatus.Denied);
        }

        if (Volatile.Read(ref this.closed))
        {
            return new(AgentToolStatus.Closed);
        }

        effectiveToken.ThrowIfCancellationRequested();
        int callOrdinal = ++this.calls;
        return await this.ExecuteOrReplayToolCallAsync(tool, arguments, callOrdinal, effectiveToken);
    }

    internal SessionCloseScope ScopeClose() => new(this);

    internal async ValueTask CloseAsync()
    {
        lock (this.admission)
        {
            Volatile.Write(ref this.closed, true);
        }

        using var gateLease = await this.gate.AcquireAsync();
    }

    private static ImmutableArray<string> BuildAvailableToolNames(AgentTool[] sortedTools, ImmutableHashSet<string> grants)
    {
        if (sortedTools.Length == 0)
        {
            return [];
        }

        var builder = ImmutableArray.CreateBuilder<string>(sortedTools.Length);
        for (int i = 0; i < sortedTools.Length; i++)
        {
            var tool = sortedTools[i];
            if (grants.Contains(tool.RequiredGrant))
            {
                builder.Add(tool.Name);
            }
        }

        return builder.Count == builder.Capacity ? builder.MoveToImmutable() : builder.ToImmutable();
    }

    private static string ComputeArgumentsSha256Hex(JsonElement arguments) =>
        Utf8Sha256.HexLower(JsonMarshal.GetRawUtf8Value(arguments));

    private async ValueTask<bool> IsGrantedAndAuthorizedAsync(AgentTool tool, CancellationToken effectiveToken) =>
        this.attempt.Authority.Grants.Contains(tool.RequiredGrant)
        && this.authorizer is not null
        && await this.authorizer.IsAllowedAsync(this.attempt, tool.RequiredGrant, effectiveToken);

    private bool ExceedsInputBudget(JsonElement arguments) =>
        this.calls >= this.limits.ToolCalls
        || arguments.ValueKind == JsonValueKind.Undefined
        || JsonMarshal.GetRawUtf8Value(arguments).Length > this.limits.ToolInputBytes;

    private async ValueTask<bool> RecordAllowAndRecheckAsync(AgentTool tool, CancellationToken effectiveToken)
    {
        if (this.audit is null || this.authorizer is null)
        {
            return true;
        }

        await this.RecordAsync(tool.Name, AgentToolStatus.Allowed, effectiveToken);
        if (await this.authorizer.IsAllowedAsync(this.attempt, tool.RequiredGrant, effectiveToken))
        {
            return true;
        }

        await this.RecordAsync(tool.Name, AgentToolStatus.Denied, effectiveToken);
        return false;
    }

    private async ValueTask<AgentToolCall> ExecuteOrReplayToolCallAsync(
        AgentTool tool,
        JsonElement arguments,
        int callOrdinal,
        CancellationToken effectiveToken)
    {
        JsonElement output;
        if (this.attempt.StepMemoizer is { } memoizer)
        {
            var outcome = await this.ExecuteMemoizedToolCallAsync(memoizer, tool, arguments, callOrdinal, effectiveToken);
            if (outcome.Status != AgentToolStatus.Allowed || outcome.Output is not { } memoizedOutput)
            {
                return outcome;
            }

            output = memoizedOutput;
        }
        else
        {
            output = await tool.InvokeAsync(this.attempt, arguments, effectiveToken);
        }

        if (JsonMarshal.GetRawUtf8Value(output).Length > this.limits.ToolOutputBytes)
        {
            await this.RecordAsync(tool.Name, AgentToolStatus.OutputLimitExceeded, effectiveToken);
            return new(AgentToolStatus.OutputLimitExceeded);
        }

        return new(AgentToolStatus.Allowed, output);
    }

    private async ValueTask<AgentToolCall> ExecuteMemoizedToolCallAsync(
        IAttemptStepMemoizer memoizer,
        AgentTool tool,
        JsonElement arguments,
        int callOrdinal,
        CancellationToken effectiveToken)
    {
        string argDigest = ComputeArgumentsSha256Hex(arguments);
        var stepKey = new AttemptStepKey(
            this.attempt.Authority.Tenant,
            this.attempt.Effect,
            $"agent-tool:{callOrdinal}:{tool.Name}:{argDigest}");
        var cached = await memoizer.TryReadAsync(stepKey, cancellationToken: effectiveToken);
        if (cached is { } replayed)
        {
            return new(AgentToolStatus.Allowed, replayed);
        }

        var computed = await tool.InvokeAsync(this.attempt, arguments, effectiveToken);
        if (JsonMarshal.GetRawUtf8Value(computed).Length > this.limits.ToolOutputBytes)
        {
            await this.RecordAsync(tool.Name, AgentToolStatus.OutputLimitExceeded, effectiveToken);
            return new(AgentToolStatus.OutputLimitExceeded);
        }

        var stored = await memoizer.StoreIfAbsentAsync(stepKey, computed, cancellationToken: effectiveToken);
        return new(AgentToolStatus.Allowed, stored);
    }

    private ValueTask RecordAsync(string? name, AgentToolStatus status, CancellationToken cancellationToken) =>
        this.audit is { } sink
            ? sink.RecordAsync(new(this.attempt.Authority.Tenant, this.attempt.Authority.Actor, this.attempt.Invocation,
                this.attempt.Attempt, name, status), cancellationToken)
            : ValueTask.CompletedTask;

    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct SessionCloseScope(AgentToolSession session) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => session.CloseAsync();
    }
}
