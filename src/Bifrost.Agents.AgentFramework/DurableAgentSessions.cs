// =============================================================================
// <copyright file="DurableAgentSessions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// Authoritative partition key combining a Bifrost tenant and an application conversation session identifier.
/// </summary>
public readonly record struct AgentSessionIdentity
{
    /// <summary>Gets the authoritative tenant identifier.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the conversation session identifier within <see cref="Tenant"/>.</summary>
    public required string SessionId { get; init; }

    /// <summary>Validates that both <see cref="Tenant"/> and <see cref="SessionId"/> are non-empty.</summary>
    /// <returns>This validated session identity.</returns>
    public AgentSessionIdentity Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(this.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(this.SessionId);
        return this;
    }

    /// <inheritdoc />
    public override string ToString() => $"{this.Tenant}/{this.SessionId}";
}

/// <summary>
/// Immutable input envelope for one Microsoft Agent Framework turn executed inside a Bifrost job attempt.
/// </summary>
public sealed record AgentTurnEnvelope
{
    private readonly ImmutableArray<string> grants;

    /// <summary>
    /// Initializes a new instance of the <see cref="AgentTurnEnvelope"/> class.
    /// </summary>
    /// <param name="SessionId">The conversation session identifier.</param>
    /// <param name="Prompt">The user or workflow prompt text delivered to the agent.</param>
    /// <param name="SerializedSession">
    /// Optional inline serialized <c>AgentSession</c> state carried directly in immutable workflow state.
    /// When <see langword="null"/> and an <see cref="IDurableAgentSessionStore"/> is configured, the runner checks out session state from the store.
    /// </param>
    /// <param name="Actor">Optional authenticated actor identifier used when authorizing Bifrost <c>AgentTool</c> grants.</param>
    /// <param name="Grants">Optional explicit tool grants available to <paramref name="Actor"/> for this turn.</param>
    public AgentTurnEnvelope(
        string SessionId,
        string Prompt,
        JsonElement? SerializedSession = null,
        string? Actor = null,
        ImmutableArray<string> Grants = default)
    {
        this.SessionId = SessionId;
        this.Prompt = Prompt;
        this.SerializedSession = SerializedSession;
        this.Actor = Actor;
        this.grants = Grants.IsDefault ? [] : Grants;
    }

    /// <summary>Gets the conversation session identifier.</summary>
    public string SessionId { get; init; }

    /// <summary>Gets the user or workflow prompt text delivered to the agent.</summary>
    public string Prompt { get; init; }

    /// <summary>Gets the optional inline serialized <c>AgentSession</c> state carried in immutable workflow state.</summary>
    public JsonElement? SerializedSession { get; init; }

    /// <summary>Gets the optional authenticated actor identifier used when authorizing Bifrost <c>AgentTool</c> grants.</summary>
    public string? Actor { get; init; }

    /// <summary>Gets the explicit tool grants available to <see cref="Actor"/> for this turn, normalized to empty when omitted.</summary>
    public ImmutableArray<string> Grants
    {
        get => this.grants.IsDefault ? [] : this.grants;
        init => this.grants = value.IsDefault ? [] : value;
    }

    /// <summary>
    /// Creates an <see cref="AgentTurnEnvelope"/> by parsing an optional raw JSON session snapshot from immutable workflow state.
    /// </summary>
    /// <param name="sessionId">The conversation session identifier.</param>
    /// <param name="prompt">The user or workflow prompt text delivered to the agent.</param>
    /// <param name="serializedSessionJson">Optional serialized <c>AgentSession</c> JSON string from a prior turn.</param>
    /// <param name="actor">Optional authenticated actor identifier.</param>
    /// <param name="grants">Optional explicit tool grants.</param>
    /// <returns>An immutable turn envelope carrying the parsed <see cref="JsonElement"/> snapshot when present.</returns>
    public static AgentTurnEnvelope FromSessionJson(
        string sessionId,
        string prompt,
        string? serializedSessionJson,
        string? actor = null,
        ImmutableArray<string> grants = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentNullException.ThrowIfNull(prompt);
        JsonElement? parsed = null;
        if (!string.IsNullOrWhiteSpace(serializedSessionJson))
        {
            using var document = JsonDocument.Parse(serializedSessionJson);
            parsed = document.RootElement.Clone();
        }

        return new AgentTurnEnvelope(sessionId, prompt, parsed, actor, grants);
    }
}

/// <summary>
/// Immutable result produced by <see cref="DurableAgentRunner.RunTurnAsync"/> after one Microsoft Agent Framework turn completes.
/// </summary>
/// <param name="SessionId">The conversation session identifier.</param>
/// <param name="ResponseText">The assistant text produced by the turn.</param>
/// <param name="SerializedSession">The updated serialized <c>AgentSession</c> state after the turn completed.</param>
/// <param name="ChatCallCount">Total model round-trips observed during the turn, including replayed sub-steps.</param>
/// <param name="ReplayedChatCallCount">Number of model round-trips satisfied from <c>JobAttemptContext.RunAsync</c> memoization.</param>
/// <param name="ToolCallCount">Total tool invocations observed during the turn, including replayed sub-steps.</param>
/// <param name="ReplayedToolCallCount">Number of tool invocations satisfied from <c>JobAttemptContext.RunAsync</c> memoization.</param>
public sealed record AgentTurnOutcome(
    string SessionId,
    string ResponseText,
    JsonElement SerializedSession,
    int ChatCallCount,
    int ReplayedChatCallCount,
    int ToolCallCount,
    int ReplayedToolCallCount)
{
    /// <summary>Gets the raw JSON representation of <see cref="SerializedSession"/> for storage in immutable workflow state records.</summary>
    [JsonIgnore]
    public string SerializedSessionJson =>
        this.SerializedSession.ValueKind == JsonValueKind.Undefined
            ? string.Empty
            : this.SerializedSession.GetRawText();
}

/// <summary>
/// Represents an exclusive single-writer check-out lease over a persisted <c>AgentSession</c> snapshot.
/// </summary>
/// <param name="Session">The leased tenant and session identity.</param>
/// <param name="LeaseToken">The opaque concurrency fence issued by the store on check-out.</param>
/// <param name="Version">The monotonically increasing committed turn count prior to this lease.</param>
/// <param name="SerializedSession">The last committed <c>AgentSession</c> snapshot, or <see langword="null"/> before the first committed turn.</param>
public sealed record AgentSessionLease(
    AgentSessionIdentity Session,
    Guid LeaseToken,
    long Version,
    JsonElement? SerializedSession);

/// <summary>
/// Pluggable single-writer persistence seam for serialized Microsoft Agent Framework <c>AgentSession</c> snapshots
/// when conversation state is stored outside the workflow state record.
/// </summary>
public interface IDurableAgentSessionStore
{
    /// <summary>
    /// Acquires an exclusive single-writer lease for <paramref name="session"/> and returns its latest committed snapshot.
    /// </summary>
    /// <param name="session">The tenant-partitioned session identity.</param>
    /// <param name="cancellationToken">Cancellation token for the check-out operation.</param>
    /// <returns>An exclusive lease carrying the latest committed session state.</returns>
    ValueTask<AgentSessionLease> CheckOutAsync(AgentSessionIdentity session, CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically commits <paramref name="updatedSession"/> under <paramref name="lease"/> if the lease remains active and <paramref name="cancellationToken"/> is not canceled.
    /// </summary>
    /// <param name="lease">The active lease returned by <see cref="CheckOutAsync"/>.</param>
    /// <param name="updatedSession">The serialized <c>AgentSession</c> snapshot produced by the completed turn.</param>
    /// <param name="cancellationToken">Cancellation token guarding commit on timed-out attempts.</param>
    /// <returns>A task representing the asynchronous commit.</returns>
    ValueTask CommitAsync(AgentSessionLease lease, JsonElement updatedSession, CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases an active <paramref name="lease"/> without modifying the committed snapshot if <see cref="CommitAsync"/> did not run.
    /// </summary>
    /// <param name="lease">The lease to release.</param>
    /// <param name="cancellationToken">Cancellation token for the release operation.</param>
    /// <returns>A task representing the asynchronous release.</returns>
    ValueTask ReleaseAsync(AgentSessionLease lease, CancellationToken cancellationToken = default);
}

/// <summary>
/// A session store whose leases expire and can be extended. <see cref="DurableAgentRunner"/> renews the lease while a turn runs
/// and stops before it commits or releases the lease.
/// </summary>
public interface IRenewableAgentSessionStore : IDurableAgentSessionStore
{
    /// <summary>Gets how long a lease stays active after a check-out or a renewal.</summary>
    TimeSpan LeaseDuration { get; }

    /// <summary>Extends an active <paramref name="lease"/> when its revision and lease token still match.</summary>
    /// <param name="lease">The active lease returned by <see cref="IDurableAgentSessionStore.CheckOutAsync"/>.</param>
    /// <param name="cancellationToken">Cancellation token for the renewal.</param>
    /// <returns>A task that completes when the lease is extended.</returns>
    /// <exception cref="InvalidOperationException">The lease is stale or no longer active.</exception>
    ValueTask RenewLeaseAsync(AgentSessionLease lease, CancellationToken cancellationToken = default);
}

/// <summary>
/// Thread-safe in-process <see cref="IDurableAgentSessionStore"/> enforcing single-flight check-out per <see cref="AgentSessionIdentity"/>
/// and leaving prior session history untouched when an attempt times out or faults.
/// </summary>
public sealed class InMemoryDurableAgentSessionStore : IDurableAgentSessionStore
{
    private readonly Lock gate = new();
    private readonly Dictionary<AgentSessionIdentity, Entry> entries = [];
    private int activeCount;
    private int peakConcurrentSessions;

    /// <summary>Gets the peak number of distinct sessions checked out simultaneously.</summary>
    public int PeakConcurrentSessions
    {
        get
        {
            lock (this.gate)
            {
                return this.peakConcurrentSessions;
            }
        }
    }

    /// <summary>Gets the current number of checked-out sessions.</summary>
    public int ActiveCheckedOutSessions
    {
        get
        {
            lock (this.gate)
            {
                return this.activeCount;
            }
        }
    }

    /// <summary>Reads the latest committed session snapshot and version for <paramref name="session"/>, if any.</summary>
    /// <param name="session">The tenant-partitioned session identity.</param>
    /// <returns>The committed version and cloned snapshot, or <c>(0, null)</c> when no turn has committed.</returns>
    public (long Version, JsonElement? SerializedSession) ReadSnapshot(AgentSessionIdentity session)
    {
        session.Validate();
        lock (this.gate)
        {
            if (!this.entries.TryGetValue(session, out var entry))
            {
                return (0, null);
            }

            return (entry.Version, entry.State?.Clone());
        }
    }

    /// <inheritdoc />
    public ValueTask<AgentSessionLease> CheckOutAsync(AgentSessionIdentity session, CancellationToken cancellationToken = default)
    {
        session.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            if (!this.entries.TryGetValue(session, out var entry))
            {
                entry = new Entry();
                this.entries.Add(session, entry);
            }

            if (entry.ActiveLease is not null)
            {
                throw new InvalidOperationException($"Session '{session}' already has an active turn lease.");
            }

            var token = Guid.NewGuid();
            entry.ActiveLease = token;
            this.activeCount++;
            if (this.activeCount > this.peakConcurrentSessions)
            {
                this.peakConcurrentSessions = this.activeCount;
            }

            return ValueTask.FromResult(new AgentSessionLease(session, token, entry.Version, entry.State?.Clone()));
        }
    }

    /// <inheritdoc />
    public ValueTask CommitAsync(AgentSessionLease lease, JsonElement updatedSession, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        lease.Session.Validate();
        if (updatedSession.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Updated session state cannot be undefined.", nameof(updatedSession));
        }

        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            if (!this.entries.TryGetValue(lease.Session, out var entry) || entry.ActiveLease != lease.LeaseToken)
            {
                throw new InvalidOperationException($"The session lease for '{lease.Session}' is no longer active.");
            }

            cancellationToken.ThrowIfCancellationRequested();
            entry.State = updatedSession.Clone();
            entry.Version++;
            return ValueTask.CompletedTask;
        }
    }

    /// <inheritdoc />
    public ValueTask ReleaseAsync(AgentSessionLease lease, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        lease.Session.Validate();
        lock (this.gate)
        {
            if (this.entries.TryGetValue(lease.Session, out var entry) && entry.ActiveLease == lease.LeaseToken)
            {
                entry.ActiveLease = null;
                this.activeCount--;
            }

            return ValueTask.CompletedTask;
        }
    }

    private sealed class Entry
    {
        internal Guid? ActiveLease { get; set; }

        internal long Version { get; set; }

        internal JsonElement? State { get; set; }
    }
}

[JsonSerializable(typeof(AgentTurnOutcome))]
internal sealed partial class AgentFrameworkJsonContext : JsonSerializerContext;
