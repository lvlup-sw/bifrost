// =============================================================================
// <copyright file="AgentTools.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Schema;
using System.Text.Json.Serialization.Metadata;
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
#pragma warning disable CA2213 // SemaphoreSlim without AvailableWaitHandle holds no unmanaged handle
    private readonly SemaphoreSlim gate = new(1, 1);
#pragma warning restore CA2213
    private bool closed;
    private int calls;

    internal AgentToolSession(
        AgentAttempt attempt,
        FrozenDictionary<string, AgentTool> tools,
        AgentTool[] sortedTools,
        AgentLimits limits,
        IAgentToolAuthorizer? authorizer,
        IAgentToolAudit? audit,
        CancellationToken cancellationToken)
    {
        this.attempt = attempt;
        this.tools = tools;
        this.limits = limits;
        this.authorizer = authorizer;
        this.audit = audit;
        this.attemptCancellation = cancellationToken;

        if (sortedTools.Length == 0)
        {
            this.Available = [];
        }
        else
        {
            var grants = attempt.Authority.Grants;
            var builder = ImmutableArray.CreateBuilder<string>(sortedTools.Length);
            for (int i = 0; i < sortedTools.Length; i++)
            {
                var tool = sortedTools[i];
                if (grants.Contains(tool.RequiredGrant))
                {
                    builder.Add(tool.Name);
                }
            }

            this.Available = builder.Count == builder.Capacity ? builder.MoveToImmutable() : builder.ToImmutable();
        }
    }

    /// <summary>The subset of registered tools eligible for this actor's grants.</summary>
    public ImmutableArray<string> Available { get; }

    internal AgentAttempt Attempt => this.attempt;

    /// <summary>Invokes one eligible tool or returns a fixed denial before parsing or running the callback.</summary>
    public async ValueTask<AgentToolCall> InvokeAsync(string name, JsonElement arguments, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        CancellationTokenSource? linkedCts = null;
        CancellationToken effectiveToken;
        if (!cancellationToken.CanBeCanceled || cancellationToken == this.attemptCancellation)
        {
            effectiveToken = this.attemptCancellation;
        }
        else if (!this.attemptCancellation.CanBeCanceled)
        {
            effectiveToken = cancellationToken;
        }
        else
        {
            linkedCts = CancellationTokenSource.CreateLinkedTokenSource(this.attemptCancellation, cancellationToken);
            effectiveToken = linkedCts.Token;
        }

        try
        {
            await this.gate.WaitAsync(effectiveToken);
            try
            {
                if (Volatile.Read(ref this.closed))
                {
                    return new(AgentToolStatus.Closed);
                }

                this.tools.TryGetValue(name, out var tool);
                if (tool is null || !this.attempt.Authority.Grants.Contains(tool.RequiredGrant) ||
                    this.authorizer is null ||
                    !await this.authorizer.IsAllowedAsync(this.attempt, tool.RequiredGrant, effectiveToken))
                {
                    await this.RecordAsync(tool?.Name, AgentToolStatus.Denied, effectiveToken);
                    return new(AgentToolStatus.Denied);
                }

                if (this.calls >= this.limits.ToolCalls || arguments.ValueKind == JsonValueKind.Undefined ||
                    JsonMarshal.GetRawUtf8Value(arguments).Length > this.limits.ToolInputBytes)
                {
                    await this.RecordAsync(tool.Name, AgentToolStatus.BudgetExceeded, effectiveToken);
                    return new(AgentToolStatus.BudgetExceeded);
                }

                if (this.audit is not null)
                {
                    await this.RecordAsync(tool.Name, AgentToolStatus.Allowed, effectiveToken);
                    if (!await this.authorizer!.IsAllowedAsync(this.attempt, tool.RequiredGrant, effectiveToken))
                    {
                        await this.RecordAsync(tool.Name, AgentToolStatus.Denied, effectiveToken);
                        return new(AgentToolStatus.Denied);
                    }
                }

                if (Volatile.Read(ref this.closed))
                {
                    return new(AgentToolStatus.Closed);
                }

                effectiveToken.ThrowIfCancellationRequested();
                int callOrdinal = ++this.calls;
                JsonElement output;
                if (this.attempt.StepMemoizer is { } memoizer)
                {
                    string argDigest = ComputeArgumentsSha256Hex(arguments);
                    var stepKey = new AttemptStepKey(
                        this.attempt.Authority.Tenant,
                        this.attempt.Effect,
                        $"agent-tool:{callOrdinal}:{tool.Name}:{argDigest}");
                    var cached = await memoizer.TryReadAsync(stepKey, cancellationToken: effectiveToken);
                    if (cached is { } replayed)
                    {
                        output = replayed;
                    }
                    else
                    {
                        var computed = await tool.InvokeAsync(this.attempt, arguments, effectiveToken);
                        if (JsonMarshal.GetRawUtf8Value(computed).Length > this.limits.ToolOutputBytes)
                        {
                            await this.RecordAsync(tool.Name, AgentToolStatus.OutputLimitExceeded, effectiveToken);
                            return new(AgentToolStatus.OutputLimitExceeded);
                        }

                        output = await memoizer.StoreIfAbsentAsync(stepKey, computed, cancellationToken: effectiveToken);
                    }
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
            finally
            {
                this.gate.Release();
            }
        }
        finally
        {
            linkedCts?.Dispose();
        }
    }

    internal async ValueTask CloseAsync()
    {
        Volatile.Write(ref this.closed, true);
        await this.gate.WaitAsync();
        this.gate.Release();
    }

    private static string ComputeArgumentsSha256Hex(JsonElement arguments)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(JsonMarshal.GetRawUtf8Value(arguments), hash);
        return Convert.ToHexStringLower(hash);
    }

    private ValueTask RecordAsync(string? name, AgentToolStatus status, CancellationToken cancellationToken) =>
        this.audit is { } sink
            ? sink.RecordAsync(new(this.attempt.Authority.Tenant, this.attempt.Authority.Actor, this.attempt.Invocation,
                this.attempt.Attempt, name, status), cancellationToken)
            : ValueTask.CompletedTask;
}
