// =============================================================================
// <copyright file="DurableAgentRunner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Text.Json;

using Bifrost.Agents.Workers;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

using Microsoft.Agents.AI;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// Options controlling how <see cref="DurableAgentRunner"/> manages session persistence, tool authorization,
/// and per-attempt resource budgets when executing a Microsoft Agent Framework <see cref="AIAgent"/> turn.
/// </summary>
public sealed class DurableAgentRunnerOptions
{
    /// <summary>Gets or sets the optional external single-writer session store used when <see cref="AgentTurnEnvelope.SerializedSession"/> is <see langword="null"/>.</summary>
    public IDurableAgentSessionStore? SessionStore { get; set; }

    /// <summary>Gets or sets the optional JSON serializer options forwarded to <see cref="AIAgent.SerializeSessionAsync"/> and <see cref="AIAgent.DeserializeSessionAsync"/>.</summary>
    public JsonSerializerOptions? SessionSerializerOptions { get; set; }

    /// <summary>Gets or sets the optional Bifrost <see cref="AgentTool"/> set exposed through <see cref="BifrostAgentToolBridge"/>.</summary>
    public IReadOnlyList<AgentTool> AuthorizedTools { get; set; } = [];

    /// <summary>Gets or sets the per-attempt tool call and payload byte limits enforced when <see cref="AuthorizedTools"/> are configured.</summary>
    public AgentLimits ToolLimits { get; set; } = new() { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 16 };

    /// <summary>Gets or sets the live grant authorizer consulted before each <see cref="AgentTool"/> execution.</summary>
    public IAgentToolAuthorizer? ToolAuthorizer { get; set; }

    /// <summary>Gets or sets the optional audit sink recording allow and deny tool authorization decisions.</summary>
    public IAgentToolAudit? ToolAudit { get; set; }

    /// <summary>Gets or sets an optional factory deriving trusted <see cref="AgentAuthority"/> from the active <see cref="JobAttemptContext"/> and <see cref="AgentTurnEnvelope"/>.</summary>
    public Func<JobAttemptContext, AgentTurnEnvelope, AgentAuthority>? AuthorityFactory { get; set; }

    /// <summary>Gets or sets the logical job identity recorded on <see cref="AgentAttempt"/> stamps for tool authorization.</summary>
    public CompiledJobIdentity JobIdentity { get; set; } = new("agent-framework", "agent-turn", 1);
}

/// <summary>
/// Executes Microsoft Agent Framework <see cref="AIAgent"/> turns inside Bifrost local or PostgreSQL durable job attempts
/// with automatic sub-step memoization, single-writer session continuity, cancellation-safe session commits, and OpenTelemetry spans.
/// </summary>
public sealed class DurableAgentRunner
{
    private const string CommittedTurnSchemaId = "bifrost.agent-framework.committed-turn.v1";

    internal static readonly TimeSpan MinimumRenewableLeaseDuration = TimeSpan.FromMilliseconds(30);

    private readonly AIAgent agent;
    private readonly DurableAgentRunnerOptions options;
    private readonly FrozenDictionary<string, AgentTool> toolsByName;
    private readonly AgentTool[] sortedTools;

    /// <summary>
    /// Initializes a new instance of the <see cref="DurableAgentRunner"/> class.
    /// </summary>
    /// <param name="agent">The Microsoft Agent Framework <see cref="AIAgent"/> to host.</param>
    /// <param name="options">Optional session store, tool authorization, and serialization settings.</param>
    public DurableAgentRunner(AIAgent agent, DurableAgentRunnerOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(agent);
        this.agent = agent;
        this.options = options ?? new DurableAgentRunnerOptions();
        if (this.options.AuthorizedTools.Count == 0)
        {
            this.toolsByName = FrozenDictionary<string, AgentTool>.Empty;
            this.sortedTools = [];
        }
        else
        {
            this.sortedTools = [.. this.options.AuthorizedTools.OrderBy(tool => tool.Name, StringComparer.Ordinal)];
            this.toolsByName = this.sortedTools.ToFrozenDictionary(tool => tool.Name, StringComparer.Ordinal);
        }
    }

    /// <summary>Gets the hosted Microsoft Agent Framework <see cref="AIAgent"/>.</summary>
    public AIAgent Agent => this.agent;

    /// <summary>
    /// Runs one <see cref="AIAgent"/> turn within <paramref name="context"/>, replaying any memoized model or tool sub-steps
    /// for <see cref="JobAttemptContext.EffectId"/> and committing updated session state only when the turn succeeds without cancellation.
    /// </summary>
    /// <param name="context">The active Bifrost job attempt context supplying tenant, effect scope, and step memoizer.</param>
    /// <param name="turn">The immutable turn input carrying session identity, prompt, and optional inline session snapshot.</param>
    /// <param name="cancellationToken">Attempt cancellation token linking worker shutdown and attempt timeout deadlines.</param>
    /// <returns>The immutable turn outcome containing assistant reply text, updated session JSON, and replay counters.</returns>
    public ValueTask<AgentTurnOutcome> RunTurnAsync(
        JobAttemptContext context,
        AgentTurnEnvelope turn,
        CancellationToken cancellationToken = default) =>
        this.RunTurnCoreAsync(context, turn, streaming: false, onUpdate: null, cancellationToken);

    /// <summary>
    /// Streams one <see cref="AIAgent"/> turn within <paramref name="context"/> via <see cref="AIAgent.RunStreamingAsync(string, AgentSession?, AgentRunOptions?, CancellationToken)"/>,
    /// delivering live updates to <paramref name="onUpdate"/> while memoizing model and tool sub-steps so retried attempts replay without calling the model.
    /// </summary>
    /// <param name="context">The active Bifrost job attempt context supplying tenant, effect scope, and step memoizer.</param>
    /// <param name="turn">The immutable turn input carrying session identity, prompt, and optional inline session snapshot.</param>
    /// <param name="onUpdate">Optional callback invoked for each streamed <see cref="AgentResponseUpdate"/>.</param>
    /// <param name="cancellationToken">Attempt cancellation token linking worker shutdown and attempt timeout deadlines.</param>
    /// <returns>The immutable turn outcome containing assistant reply text, updated session JSON, and replay counters.</returns>
    public ValueTask<AgentTurnOutcome> RunStreamingTurnAsync(
        JobAttemptContext context,
        AgentTurnEnvelope turn,
        Func<AgentResponseUpdate, CancellationToken, ValueTask>? onUpdate = null,
        CancellationToken cancellationToken = default) =>
        this.RunTurnCoreAsync(context, turn, streaming: true, onUpdate, cancellationToken);

    private async ValueTask<AgentTurnOutcome> RunTurnCoreAsync(
        JobAttemptContext context,
        AgentTurnEnvelope turn,
        bool streaming,
        Func<AgentResponseUpdate, CancellationToken, ValueTask>? onUpdate,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(turn);
        ArgumentException.ThrowIfNullOrWhiteSpace(turn.SessionId);
        ArgumentNullException.ThrowIfNull(turn.Prompt);
        cancellationToken.ThrowIfCancellationRequested();

        using var activity = AgentFrameworkTelemetry.StartTurn(context, turn.SessionId, this.agent.Name);
        var committedKey = new AttemptStepKey(context.Tenant, context.EffectId.ToString("N"), $"maf-turn-committed:{turn.SessionId}");
        bool storesSession = turn.SerializedSession is null && this.options.SessionStore is not null;
        if (storesSession
            && context.StepMemoizer is { } replayMemoizer
            && await replayMemoizer.TryReadAsync(committedKey, CommittedTurnSchemaId, cancellationToken) is { } committedTurn)
        {
            activity?.SetTag("bifrost.memo.replayed", true);
            return committedTurn.Deserialize(AgentFrameworkJsonContext.Default.AgentTurnOutcome)
                ?? throw new InvalidOperationException("The committed agent turn could not be read.");
        }

        AgentSessionLease? lease = null;
        SessionLeaseRenewal? renewal = null;
        Task renewing = Task.CompletedTask;
        using var turnCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var turnToken = turnCts.Token;
        AgentToolSession? toolSession = this.CreateToolSession(context, turn, turnToken);
        var memoScope = new AttemptStepMemoScope(context, turn.SessionId, toolSession);
        try
        {
            JsonElement? priorState = turn.SerializedSession;
            if (priorState is null && this.options.SessionStore is { } store)
            {
                var identity = new AgentSessionIdentity { Tenant = context.Tenant, SessionId = turn.SessionId }.Validate();
                lease = await store.CheckOutAsync(identity, turnToken);
                priorState = lease.SerializedSession;
                if (store is IRenewableAgentSessionStore renewable)
                {
                    renewal = new SessionLeaseRenewal(renewable.LeaseDuration);
                    renewing = renewal.RunAsync(renewable, lease, turnCts);
                }
            }

            AgentSession session;
            if (priorState is { } existing && existing.ValueKind != JsonValueKind.Undefined && existing.ValueKind != JsonValueKind.Null)
            {
                session = await this.agent.DeserializeSessionAsync(
                    existing,
                    this.options.SessionSerializerOptions,
                    turnToken);
            }
            else
            {
                session = await this.agent.CreateSessionAsync(turnToken);
            }

            AgentResponse response;
            if (streaming)
            {
                var updates = new List<AgentResponseUpdate>();
                var outerScope = AttemptStepMemoScope.Current;
                using (AttemptStepMemoScope.Push(memoScope))
                {
                    await foreach (var update in this.agent.RunStreamingAsync(turn.Prompt, session, cancellationToken: turnToken))
                    {
                        updates.Add(update);
                        if (onUpdate is not null)
                        {
                            using (AttemptStepMemoScope.Swap(outerScope))
                            {
                                await onUpdate(update, turnToken);
                            }
                        }
                    }
                }

                response = updates.ToAgentResponse();
            }
            else
            {
                using (AttemptStepMemoScope.Push(memoScope))
                {
                    response = await this.agent.RunAsync(turn.Prompt, session, cancellationToken: turnToken);
                }
            }

            turnToken.ThrowIfCancellationRequested();
            var updatedSession = await this.agent.SerializeSessionAsync(
                session,
                this.options.SessionSerializerOptions,
                turnToken);
            turnToken.ThrowIfCancellationRequested();

            var outcome = new AgentTurnOutcome(
                turn.SessionId,
                response.Text ?? string.Empty,
                updatedSession.Clone(),
                memoScope.ChatCallCount,
                memoScope.ReplayedChatCallCount,
                memoScope.ToolCallCount,
                memoScope.ReplayedToolCallCount);
            if (lease is not null && this.options.SessionStore is { } commitStore)
            {
                if (renewal is not null)
                {
                    await renewal.StopAsync();
                    await renewing;
                    renewal.ThrowIfLost(lease);
                }

                await commitStore.CommitAsync(lease, updatedSession, turnToken);
                if (storesSession && context.StepMemoizer is { } commitMemoizer)
                {
                    await commitMemoizer.StoreIfAbsentAsync(
                        committedKey,
                        JsonSerializer.SerializeToElement(outcome, AgentFrameworkJsonContext.Default.AgentTurnOutcome),
                        CommittedTurnSchemaId,
                        CancellationToken.None);
                }
            }

            activity?.SetTag("bifrost.agent.chat_calls", memoScope.ChatCallCount);
            activity?.SetTag("bifrost.agent.replayed_chat_calls", memoScope.ReplayedChatCallCount);
            activity?.SetTag("bifrost.agent.tool_calls", memoScope.ToolCallCount);
            activity?.SetTag("bifrost.agent.replayed_tool_calls", memoScope.ReplayedToolCallCount);
            return outcome;
        }
        catch (OperationCanceledException canceled) when (renewal?.Lost is not null && !cancellationToken.IsCancellationRequested)
        {
            activity?.SetStatus(ActivityStatusCode.Error, canceled.Message);
            renewal.ThrowIfLost(lease!);
            throw;
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
        finally
        {
            try
            {
                if (toolSession is not null)
                {
                    await toolSession.CloseAsync();
                }

                if (renewal is not null)
                {
                    await renewal.StopAsync();
                    await renewing;
                }
            }
            finally
            {
                if (lease is not null && this.options.SessionStore is { } releaseStore)
                {
                    await releaseStore.ReleaseAsync(lease, CancellationToken.None);
                }
            }
        }
    }

    private AgentToolSession? CreateToolSession(
        JobAttemptContext context,
        AgentTurnEnvelope turn,
        CancellationToken cancellationToken)
    {
        if (this.sortedTools.Length == 0)
        {
            return null;
        }

        var authority = this.options.AuthorityFactory is { } factory
            ? factory(context, turn)
            : new AgentAuthority
            {
                Tenant = context.Tenant,
                Actor = string.IsNullOrWhiteSpace(turn.Actor) ? "agent-framework" : turn.Actor,
                Grants = turn.Grants.IsDefault ? [] : turn.Grants.ToImmutableHashSet(StringComparer.Ordinal),
            };
        var attempt = new AgentAttempt(
            this.options.JobIdentity,
            authority,
            context.InvocationId.ToString("N"),
            generation: 1,
            attempt: Guid.NewGuid().ToString("N"),
            effect: context.EffectId.ToString("N"))
        {
            StepMemoizer = context.StepMemoizer,
        };

        return new AgentToolSession(
            attempt,
            this.toolsByName,
            this.sortedTools,
            this.options.ToolLimits,
            this.options.ToolAuthorizer ?? AllowGrantedToolAuthorizer.Instance,
            this.options.ToolAudit,
            cancellationToken);
    }

    private sealed class AllowGrantedToolAuthorizer : IAgentToolAuthorizer
    {
        internal static readonly AllowGrantedToolAuthorizer Instance = new();

        public ValueTask<bool> IsAllowedAsync(AgentAttempt attempt, string requiredGrant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(attempt.Authority.Grants.Contains(requiredGrant));
    }

    /// <summary>
    /// Renews a session lease at a third of its duration while a turn runs. A failed renewal cancels the turn, and the runner
    /// then reports the lost lease. The runner stops renewal before it commits or releases, so the revision and token fence
    /// stay with the commit.
    /// </summary>
    private sealed class SessionLeaseRenewal
    {
        private static readonly TimeSpan MinInterval = TimeSpan.FromMilliseconds(10);
        private static readonly TimeSpan MaxDelay = TimeSpan.FromMilliseconds(int.MaxValue - 1);
        private readonly CancellationTokenSource stop = new();
        private readonly TimeSpan interval;
        private Exception? lost;

        public SessionLeaseRenewal(TimeSpan leaseDuration)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(leaseDuration, MinimumRenewableLeaseDuration);
            this.interval = TimeSpan.FromTicks(Math.Clamp(leaseDuration.Ticks / 3, MinInterval.Ticks, MaxDelay.Ticks));
        }

        public Exception? Lost => Volatile.Read(ref this.lost);

        public async Task StopAsync()
        {
            try
            {
                if (!this.stop.IsCancellationRequested)
                {
                    await this.stop.CancelAsync();
                }
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public void ThrowIfLost(AgentSessionLease lease)
        {
            if (this.Lost is { } error)
            {
                throw new InvalidOperationException($"The session lease for '{lease.Session}' expired while the turn ran.", error);
            }
        }

        public async Task RunAsync(IRenewableAgentSessionStore store, AgentSessionLease lease, CancellationTokenSource turn)
        {
            var token = this.stop.Token;
            try
            {
                while (true)
                {
                    await Task.Delay(this.interval, token);
                    await store.RenewLeaseAsync(lease, token);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
            }
            catch (Exception error)
            {
                Volatile.Write(ref this.lost, error);
                try
                {
                    await turn.CancelAsync();
                }
                catch (ObjectDisposedException)
                {
                }
            }
            finally
            {
                this.stop.Dispose();
            }
        }
    }
}
