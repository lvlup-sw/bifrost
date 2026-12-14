// =============================================================================
// <copyright file="SessionLeaseRenewalTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Services;
using Microsoft.Extensions.AI;

namespace Bifrost.Agents.AgentFramework.Tests;

/// <summary>Holds the runner's lease renewal for stores whose session leases expire during a long turn.</summary>
public sealed class SessionLeaseRenewalTests
{
    [Test]
    public async Task RunTurnAsync_TurnOutlivesLease_RenewsUntilCommit()
    {
        var store = new RenewableStore(TimeSpan.FromMilliseconds(30), failRenewal: false);
        var agent = new SlowChatClient(store.RenewedTwice).CreateDurableAIAgent(name: "renewing-agent");
        var runner = new DurableAgentRunner(agent, new DurableAgentRunnerOptions { SessionStore = store });

        var outcome = await runner.RunTurnAsync(CreateContext(), new AgentTurnEnvelope("long-session", "Hello"))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(outcome.ResponseText).IsEqualTo("Echo: Hello");
        await Assert.That(store.Renewals).IsGreaterThanOrEqualTo(2);
        await Assert.That(store.Commits).IsEqualTo(1);
        await Assert.That(store.RenewedAfterCommit).IsFalse();
    }

    [Test]
    public async Task RunTurnAsync_RenewalFails_CancelsTurnAndReportsLostLease()
    {
        var store = new RenewableStore(TimeSpan.FromMilliseconds(30), failRenewal: true);
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var agent = new SlowChatClient(neverCompletes.Task).CreateDurableAIAgent(name: "losing-agent");
        var runner = new DurableAgentRunner(agent, new DurableAgentRunnerOptions { SessionStore = store });

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await runner.RunTurnAsync(CreateContext(), new AgentTurnEnvelope("lost-session", "Hello")).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

        await Assert.That(error!.Message).Contains("expired while the turn ran");
        await Assert.That(store.Commits).IsEqualTo(0);
        await Assert.That(store.Releases).IsEqualTo(1);
    }

    [Test]
    public async Task RunTurnAsync_LeaseDurationBelowMinimum_ThrowsArgumentOutOfRangeException()
    {
        var store = new RenewableStore(TimeSpan.FromMilliseconds(29), failRenewal: false);
        var agent = new SlowChatClient(Task.CompletedTask).CreateDurableAIAgent(name: "short-lease-agent");
        var runner = new DurableAgentRunner(agent, new DurableAgentRunnerOptions { SessionStore = store });

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await runner.RunTurnAsync(CreateContext(), new AgentTurnEnvelope("short-session", "Hello")));
        await Assert.That(store.Commits).IsEqualTo(0);
        await Assert.That(store.Releases).IsEqualTo(1);
    }

    private static JobAttemptContext CreateContext()
    {
        Guid invocationId = Guid.NewGuid();
        return new JobAttemptContext("contoso", invocationId, Guid.NewGuid(), Guid.NewGuid(), new OperationKey(invocationId.ToString("N")));
    }

    /// <summary>Wraps the in-memory store with a short lease and counts renewals, commits and releases.</summary>
    private sealed class RenewableStore(TimeSpan leaseDuration, bool failRenewal) : IRenewableAgentSessionStore
    {
        private readonly InMemoryDurableAgentSessionStore inner = new();
        private readonly TaskCompletionSource renewedTwice = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int renewals;
        private int commits;
        private int releases;
        private volatile bool committed;

        public TimeSpan LeaseDuration => leaseDuration;

        public Task RenewedTwice => this.renewedTwice.Task;

        public int Renewals => Volatile.Read(ref this.renewals);

        public int Commits => Volatile.Read(ref this.commits);

        public int Releases => Volatile.Read(ref this.releases);

        public bool RenewedAfterCommit { get; private set; }

        public ValueTask<AgentSessionLease> CheckOutAsync(AgentSessionIdentity session, CancellationToken cancellationToken = default) =>
            this.inner.CheckOutAsync(session, cancellationToken);

        public ValueTask CommitAsync(AgentSessionLease lease, JsonElement updatedSession, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.commits);
            this.committed = true;
            return this.inner.CommitAsync(lease, updatedSession, cancellationToken);
        }

        public ValueTask ReleaseAsync(AgentSessionLease lease, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.releases);
            return this.inner.ReleaseAsync(lease, cancellationToken);
        }

        public ValueTask RenewLeaseAsync(AgentSessionLease lease, CancellationToken cancellationToken = default)
        {
            if (this.committed)
            {
                this.RenewedAfterCommit = true;
            }

            if (Interlocked.Increment(ref this.renewals) >= 2)
            {
                this.renewedTwice.TrySetResult();
            }

            return failRenewal
                ? ValueTask.FromException(new InvalidOperationException("The session lease is stale."))
                : ValueTask.CompletedTask;
        }
    }

    /// <summary>Answers each prompt once <paramref name="unblock"/> completes, so the turn deterministically outlives lease renewals.</summary>
    private sealed class SlowChatClient(Task unblock) : IChatClient
    {
        public async Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            await unblock.WaitAsync(cancellationToken);
            string latest = messages.Last(m => m.Role == ChatRole.User).Text;
            return new ChatResponse(new ChatMessage(ChatRole.Assistant, $"Echo: {latest}"));
        }

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            var response = await this.GetResponseAsync(messages, options, cancellationToken);
            foreach (var update in response.ToChatResponseUpdates())
            {
                yield return update;
            }
        }

        public object? GetService(Type serviceType, object? serviceKey = null) =>
            serviceKey is null && serviceType.IsInstanceOfType(this) ? this : null;

        public void Dispose()
        {
        }
    }
}
