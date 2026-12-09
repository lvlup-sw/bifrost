// =============================================================================
// <copyright file="BifrostAgentFrameworkExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Agents.Workers;
using Bifrost.Execution;
using Bifrost.Services;

using Microsoft.Agents.AI;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// Builder, chat client, tool, and dependency-injection extensions for hosting Microsoft Agent Framework
/// <see cref="AIAgent"/> instances on Bifrost local and durable runtimes.
/// </summary>
public static class BifrostAgentFrameworkExtensions
{
    /// <summary>
    /// Wraps <paramref name="client"/> in <see cref="MemoizingAgentChatClient"/> so model round-trips executed
    /// inside a <see cref="DurableAgentRunner"/> turn replay through <see cref="JobAttemptContext.RunAsync{T}"/> on retry.
    /// </summary>
    /// <remarks>An inner client that is already memoizing is used as is.</remarks>
    /// <param name="builder">The chat client pipeline to add the middleware to.</param>
    /// <returns>The same <paramref name="builder"/>, for chaining.</returns>
    public static ChatClientBuilder UseBifrostStepMemoization(this ChatClientBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Use(static inner => inner is MemoizingAgentChatClient ? inner : new MemoizingAgentChatClient(inner));
    }

    /// <summary>
    /// Wraps an <see cref="AITool"/> in <see cref="MemoizingAIFunction"/> when it is an <see cref="AIFunction"/>
    /// so tool side effects replay through <see cref="JobAttemptContext.RunAsync{T}"/> on retry.
    /// </summary>
    /// <remarks>
    /// A tool bridged from an <see cref="AgentTool"/> is returned unwrapped: its <see cref="AgentToolSession"/> checks the grant
    /// live on every call and memoizes only the callback result, so a cached result never bypasses a revoked grant.
    /// </remarks>
    /// <param name="tool">The tool to wrap.</param>
    /// <returns>A memoizing <see cref="AITool"/> wrapper when <paramref name="tool"/> is an <see cref="AIFunction"/>.</returns>
    public static AITool WithBifrostStepMemoization(this AITool tool)
    {
        ArgumentNullException.ThrowIfNull(tool);
        if (tool is MemoizingAIFunction or BifrostAgentToolBridge.AuthorizedAgentToolFunction)
        {
            return tool;
        }

        return tool is AIFunction function ? new MemoizingAIFunction(function) : tool;
    }

    /// <summary>
    /// Wraps each <see cref="AIFunction"/> in <paramref name="tools"/> with <see cref="MemoizingAIFunction"/>.
    /// </summary>
    /// <param name="tools">The tool sequence to wrap.</param>
    /// <returns>An immutable list of step-memoized <see cref="AITool"/> instances.</returns>
    public static IReadOnlyList<AITool> WithBifrostStepMemoization(this IEnumerable<AITool> tools)
    {
        ArgumentNullException.ThrowIfNull(tools);
        return [.. tools.Select(WithBifrostStepMemoization)];
    }

    /// <summary>
    /// Constructs a Microsoft Agent Framework <see cref="AIAgent"/> backed by <paramref name="client"/> with automatic
    /// Bifrost sub-step memoization on both model round-trips and tool invocations.
    /// </summary>
    /// <param name="client">The underlying transport chat client.</param>
    /// <param name="instructions">Optional system instructions for the agent.</param>
    /// <param name="name">Optional logical agent name recorded in telemetry.</param>
    /// <param name="description">Optional agent description.</param>
    /// <param name="tools">Optional <see cref="AITool"/> instances (including MCP or Ontology MCP tools) wrapped with step memoization.</param>
    /// <param name="authorizedTools">Optional Bifrost <see cref="AgentTool"/> definitions bridged with live grant checks.</param>
    /// <param name="loggerFactory">Optional logger factory passed to <c>AsAIAgent</c>.</param>
    /// <param name="services">Optional service provider passed to <c>AsAIAgent</c>.</param>
    /// <returns>A configured <see cref="AIAgent"/> ready for execution via <see cref="DurableAgentRunner"/>.</returns>
    public static AIAgent CreateDurableAIAgent(
        this IChatClient client,
        string? instructions = null,
        string? name = null,
        string? description = null,
        IEnumerable<AITool>? tools = null,
        IEnumerable<AgentTool>? authorizedTools = null,
        ILoggerFactory? loggerFactory = null,
        IServiceProvider? services = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        var combinedTools = new List<AITool>();
        if (tools is not null)
        {
            combinedTools.AddRange(tools.WithBifrostStepMemoization());
        }

        if (authorizedTools is not null)
        {
            combinedTools.AddRange(BifrostAgentToolBridge.ToAITools(authorizedTools));
        }

        return client
            .AsBuilder()
            .UseBifrostStepMemoization()
            .Build()
            .AsAIAgent(
                instructions: instructions,
                name: name,
                description: description,
                tools: combinedTools.Count > 0 ? combinedTools : null,
                loggerFactory: loggerFactory,
                services: services);
    }

    /// <summary>
    /// Creates a <see cref="LocalFairnessBinding"/> that serializes concurrent turns per conversation session key
    /// and enforces per-session pending queue bounds on a keyed Bifrost pool.
    /// </summary>
    /// <typeparam name="TTurn">The typed job input carrying a conversation session identifier.</typeparam>
    /// <param name="poolKey">The target pool key.</param>
    /// <param name="fairnessKeyName">The fairness key binding name declared on the pool.</param>
    /// <param name="inputSchema">The typed job input schema.</param>
    /// <param name="sessionIdSelector">Pure selector extracting the session identifier from <typeparamref name="TTurn"/>.</param>
    /// <returns>A configured <see cref="LocalFairnessBinding"/> enforcing single-flight per-session turn ordering.</returns>
    public static LocalFairnessBinding CreateSessionFairnessBinding<TTurn>(
        string poolKey,
        string fairnessKeyName,
        Schema<TTurn> inputSchema,
        Func<TTurn, string> sessionIdSelector) =>
        LocalFairnessBinding.Create(poolKey, fairnessKeyName, inputSchema, sessionIdSelector);

    /// <summary>
    /// Binds a typed <see cref="AgentTurnEnvelope"/> job on <paramref name="bindings"/> directly to <paramref name="runner"/>.
    /// </summary>
    /// <param name="bindings">The worker bindings builder.</param>
    /// <param name="job">The compiled typed job accepting <see cref="AgentTurnEnvelope"/> and returning <see cref="AgentTurnOutcome"/>.</param>
    /// <param name="handlerId">The declared worker handler identifier.</param>
    /// <param name="runner">The <see cref="DurableAgentRunner"/> executing each turn.</param>
    /// <returns>The same <see cref="WorkerBindings"/> builder for chaining.</returns>
    public static WorkerBindings BindDurableAgent(
        this WorkerBindings bindings,
        TypedJob<AgentTurnEnvelope, AgentTurnOutcome> job,
        string handlerId,
        DurableAgentRunner runner)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentException.ThrowIfNullOrWhiteSpace(handlerId);
        ArgumentNullException.ThrowIfNull(runner);
        return bindings.Bind(job, handlerId, runner.RunTurnAsync);
    }

    /// <summary>
    /// Registers <see cref="IDurableAgentSessionStore"/> (defaulting to <see cref="InMemoryDurableAgentSessionStore"/>)
    /// and a singleton <see cref="DurableAgentRunner"/> in <paramref name="services"/>.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="agentFactory">Factory resolving or constructing the hosted <see cref="AIAgent"/>.</param>
    /// <param name="configure">Optional callback configuring <see cref="DurableAgentRunnerOptions"/>.</param>
    /// <returns>The configured <paramref name="services"/> collection.</returns>
    public static IServiceCollection AddBifrostDurableAgent(
        this IServiceCollection services,
        Func<IServiceProvider, AIAgent> agentFactory,
        Action<IServiceProvider, DurableAgentRunnerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(agentFactory);
        services.TryAddSingleton<IDurableAgentSessionStore, InMemoryDurableAgentSessionStore>();
        services.TryAddSingleton(provider =>
        {
            var options = new DurableAgentRunnerOptions
            {
                SessionStore = provider.GetService<IDurableAgentSessionStore>(),
                ToolAuthorizer = provider.GetService<IAgentToolAuthorizer>(),
                ToolAudit = provider.GetService<IAgentToolAudit>(),
            };
            configure?.Invoke(provider, options);
            return new DurableAgentRunner(agentFactory(provider), options);
        });
        return services;
    }
}
