// =============================================================================
// <copyright file="DurableAgentFrameworkTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Agents.Workers;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using Microsoft.Extensions.AI;
using Microsoft.Extensions.Time.Testing;

// These catalogs do not exercise review; BF113 asks production catalogs for an onReviewRequired reducer.
#pragma warning disable BF113

namespace Bifrost.Agents.AgentFramework.Tests;

public sealed record SupportConversationState(
    string SessionId,
    string LatestPrompt,
    string? SessionJson,
    string? FirstReply,
    string? FollowUpReply,
    DateTimeOffset Deadline);

public sealed record OrderRefundInput(string OrderId, decimal Amount);

public sealed record OrderRefundOutput(string OrderId, string Status);

[JsonSerializable(typeof(SupportConversationState))]
[JsonSerializable(typeof(AgentTurnEnvelope))]
[JsonSerializable(typeof(AgentTurnOutcome))]
[JsonSerializable(typeof(OrderRefundInput))]
[JsonSerializable(typeof(OrderRefundOutput))]
[JsonSerializable(typeof(string))]
internal sealed partial class AgentFrameworkTestJsonContext : JsonSerializerContext;

[Workflow("support-conversation", 1, SupportAgentTestService.StateSchemaId)]
internal sealed class SupportConversationWorkflow : Workflow<SupportConversationState>
{
    private static WorkflowTerminalTarget<SupportConversationState> TimedOutEnd { get; } = Finish("timed-out");

    public override WorkflowPlan<SupportConversationState> Flow =>
    [
        Dispatch(
            "first-turn",
            SupportAgentTestService.RunTurn,
            SupportConversationBindings.BuildFirstTurn,
            SupportConversationBindings.ReadDeadline,
            SupportConversationBindings.ApplyFirstReply),
        AwaitSignal<string>(
            "await-follow-up",
            "support.user-reply",
            SupportAgentTestService.ReplyContract,
            SupportConversationBindings.ApplyFollowUpPrompt,
            timeout: TimeSpan.FromMinutes(10),
            onTimedOut: SupportConversationBindings.MarkTimedOut,
            ifTimedOut: TimedOutEnd),
        Dispatch(
            "follow-up-turn",
            SupportAgentTestService.RunTurn,
            SupportConversationBindings.BuildFollowUpTurn,
            SupportConversationBindings.ReadDeadline,
            SupportConversationBindings.ApplyFollowUpReply),
        Finish("done"),
    ];
}

[Workflow("retrying-support-turn", 1, SupportAgentTestService.StateSchemaId)]
internal sealed class RetryingSupportTurnWorkflow : Workflow<SupportConversationState>
{
    public override WorkflowPlan<SupportConversationState> Flow =>
    [
        Dispatch(
            "ask-with-retry",
            SupportAgentTestService.RunTurn,
            SupportConversationBindings.BuildFirstTurn,
            SupportConversationBindings.ReadDeadline,
            SupportConversationBindings.ApplyFirstReply,
            policy: new VisitPolicy<SupportConversationState>(
                Retry: new RetryPolicy(2, TimeSpan.Zero))),
        Finish("done"),
    ];
}

internal static class SupportConversationBindings
{
    [Binding("support.build-first-turn")]
    public static AgentTurnEnvelope BuildFirstTurn(SupportConversationState state) =>
        AgentTurnEnvelope.FromSessionJson(state.SessionId, state.LatestPrompt, state.SessionJson);

    [Binding("support.build-follow-up-turn")]
    public static AgentTurnEnvelope BuildFollowUpTurn(SupportConversationState state) =>
        AgentTurnEnvelope.FromSessionJson(state.SessionId, state.LatestPrompt, state.SessionJson);

    [Binding("support.deadline")]
    public static DateTimeOffset ReadDeadline(SupportConversationState state) => state.Deadline;

    [Binding("support.apply-first-reply")]
    public static SupportConversationState ApplyFirstReply(SupportConversationState state, AgentTurnOutcome outcome) =>
        state with
        {
            FirstReply = outcome.ResponseText,
            SessionJson = outcome.SerializedSessionJson,
        };

    [Binding("support.apply-follow-up-prompt")]
    public static SupportConversationState ApplyFollowUpPrompt(SupportConversationState state, string reply) =>
        state with { LatestPrompt = reply };

    [Binding("support.mark-timed-out")]
    public static SupportConversationState MarkTimedOut(SupportConversationState state) =>
        state with { FollowUpReply = "TIMED_OUT" };

    [Binding("support.apply-follow-up-reply")]
    public static SupportConversationState ApplyFollowUpReply(SupportConversationState state, AgentTurnOutcome outcome) =>
        state with
        {
            FollowUpReply = outcome.ResponseText,
            SessionJson = outcome.SerializedSessionJson,
        };
}

[Service("support-agent-test")]
[IncludesWorkflow<SupportConversationWorkflow>]
[IncludesWorkflow<RetryingSupportTurnWorkflow>]
internal static partial class SupportAgentTestService
{
    internal const string StateSchemaId = "support.conversation.state.v1";
    internal const string TurnInSchemaId = "agent.turn.envelope.v1";
    internal const string TurnOutSchemaId = "agent.turn.outcome.v1";
    internal const string ReplySchemaId = "support.user-reply.v1";

    public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

    public static Pool Sessions { get; } = new("sessions")
    {
        PerTenantConcurrency = 4,
        FairnessKey = new PoolKeySelector<AgentTurnEnvelope>(TurnInSchemaId, ReadSessionId),
    };

    public static MessageContract<string> ReplyContract { get; } = new(ReplySchemaId, 1);

    public static Job<AgentTurnEnvelope, AgentTurnOutcome> RunTurn { get; } =
        new("run-turn", 1)
        {
            InputSchema = TurnInSchemaId,
            ResultSchema = TurnOutSchemaId,
            Pool = Sessions,
            HandlerKey = "support.run-turn",
            Recovery = JobRecovery.Idempotent,
        };

    [Binding("support.session-id")]
    public static string ReadSessionId(AgentTurnEnvelope turn) => turn.SessionId;
}

public sealed class DurableAgentFrameworkTests
{
    [Test]
    public async Task MultiTurnConversationAcrossCanonicalWorkflowPreservesSessionHistoryThroughSignalWait()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 18, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var chat = new HistoryCountingChatClient();
        var agent = chat.CreateDurableAIAgent(
            instructions: "You are a concise support agent.",
            name: "support-agent");
        var runner = new DurableAgentRunner(agent);

        var compiled = SupportAgentTestService.CompiledService;
        var typedJob = SupportAgentTestService.RunTurn.ToTypedJob();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .BindDurableAgent(typedJob, SupportAgentTestService.RunTurn.HandlerKey, runner)
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                [SupportAgentTestService.Sessions.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 4, FairnessKey = new() { Pending = 8, Concurrency = 1 } },
            },
            clock,
            capabilities: null,
            schedules: null,
            fairness:
            [
                BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(
                    SupportAgentTestService.Sessions.Key,
                    "support.session-id",
                    typedJob.Input,
                    SupportAgentTestService.ReadSessionId),
            ]);

        var jobs = new LocalWorkflowJobs()
            .Bind(typedJob, AgentFrameworkTestJsonContext.Default.AgentTurnEnvelope, AgentFrameworkTestJsonContext.Default.AgentTurnOutcome);
        var workflowRunner = new LocalWorkflowRunner(
            compiled,
            new SupportWorkflowContinuationBindings(),
            dispatcher,
            jobs,
            clock);

        string workflowScope = "conv-alice-1";
        var buffered = await workflowRunner.DeliverSignalAsync(
            new LocalWorkflowScope { Tenant = "contoso", Scope = workflowScope },
            new WorkflowSignal { Name = "support.user-reply", DeliveryKey = "delivery-1", PayloadSchema = SupportAgentTestService.ReplySchemaId },
            "Can you void the second charge?",
            AgentFrameworkTestJsonContext.Default.String);
        await Assert.That(buffered.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);

        var completed = await workflowRunner.RunAsync(
            new VersionedKey("support-conversation", 1),
            new LocalWorkflowScope { Tenant = "contoso", Scope = workflowScope },
            new SupportConversationState(
                SessionId: "alice-session",
                LatestPrompt: "My invoice #404 is duplicated.",
                SessionJson: null,
                FirstReply: null,
                FollowUpReply: null,
                Deadline: anchor.AddHours(1)),
            AgentFrameworkTestJsonContext.Default.SupportConversationState);

        await Assert.That(completed.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(completed.State.FirstReply).IsEqualTo("[1] Echo: My invoice #404 is duplicated.");
        await Assert.That(completed.State.FollowUpReply).IsEqualTo("[2] Echo: Can you void the second charge?");
        await Assert.That(completed.State.SessionJson).IsNotNull();
        await Assert.That(chat.CallCount).IsEqualTo(2);
    }

    [Test]
    public async Task MidTurnToolLoopCrashReplaysCompletedChatAndToolSubStepsOnRetryWithoutDuplicateSideEffects()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 19, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        int toolExecutions = 0;

        var lookupTool = AIFunctionFactory.Create(
            (string ticketId) =>
            {
                int run = Interlocked.Increment(ref toolExecutions);
                return $"ticket={ticketId};status=resolved;run={run.ToString(CultureInfo.InvariantCulture)}";
            },
            name: "lookup_ticket",
            description: "Reads ticket status.");

        var chat = new CrashOnSecondTurnFirstAttemptChatClient();
        var agent = chat.CreateDurableAIAgent(
            instructions: "Use lookup_ticket before answering.",
            name: "ticket-agent",
            tools: [lookupTool]);
        var runner = new DurableAgentRunner(agent);

        var compiled = SupportAgentTestService.CompiledService;
        var typedJob = SupportAgentTestService.RunTurn.ToTypedJob();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .BindDurableAgent(typedJob, SupportAgentTestService.RunTurn.HandlerKey, runner)
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                [SupportAgentTestService.Sessions.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 4, FairnessKey = new() { Pending = 8, Concurrency = 1 } },
            },
            clock,
            capabilities: null,
            schedules: null,
            fairness:
            [
                BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(
                    SupportAgentTestService.Sessions.Key,
                    "support.session-id",
                    typedJob.Input,
                    SupportAgentTestService.ReadSessionId),
            ]);

        var workflowRunner = new LocalWorkflowRunner(
            compiled,
            new SupportWorkflowContinuationBindings(),
            dispatcher,
            new LocalWorkflowJobs().Bind(typedJob, AgentFrameworkTestJsonContext.Default.AgentTurnEnvelope, AgentFrameworkTestJsonContext.Default.AgentTurnOutcome),
            clock);

        var outcome = await workflowRunner.RunAsync(
            new VersionedKey("retrying-support-turn", 1),
            new LocalWorkflowScope { Tenant = "contoso", Scope = "retry-scope-1" },
            new SupportConversationState("retry-session", "Check T-100", null, null, null, anchor.AddHours(1)),
            AgentFrameworkTestJsonContext.Default.SupportConversationState);

        await Assert.That(outcome.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(outcome.State.FirstReply).IsEqualTo("Summary: ticket=T-100;status=resolved;run=1");
        await Assert.That(toolExecutions).IsEqualTo(1);
        await Assert.That(chat.FirstTurnCalls).IsEqualTo(1);
        await Assert.That(chat.SecondTurnCalls).IsEqualTo(2);
    }

    [Test]
    public async Task AuthorizedAgentToolBridgeEnforcesLiveGrantsAuditsDecisionsAndHonorsRevocationOnRetry()
    {
        int refundExecutions = 0;
        var decisions = new ConcurrentQueue<AgentToolDecision>();
        var revocableAuthorizer = new RevocableGrantAuthorizer();
        var audit = new RecordingToolAudit(decisions);

        var refundTool = AgentTool.Create(
            "refund_order",
            "orders.refund",
            AgentFrameworkTestJsonContext.Default.OrderRefundInput,
            AgentFrameworkTestJsonContext.Default.OrderRefundOutput,
            (_, input, _) =>
            {
                Interlocked.Increment(ref refundExecutions);
                return ValueTask.FromResult(new OrderRefundOutput(input.OrderId, "refunded"));
            });

        var chat = new RefundToolCallingChatClient();
        var agent = chat.CreateDurableAIAgent(
            instructions: "Execute requested refunds.",
            name: "billing-agent",
            authorizedTools: [refundTool]);

        var runner = new DurableAgentRunner(
            agent,
            new DurableAgentRunnerOptions
            {
                AuthorizedTools = [refundTool],
                ToolAuthorizer = revocableAuthorizer,
                ToolAudit = audit,
            });

        var memoizer = new InMemoryAttemptStepMemoizer();
        var deniedContext = CreateAttemptContext("contoso", Guid.NewGuid(), memoizer);

        var deniedTurn = await runner.RunTurnAsync(
            deniedContext,
            new AgentTurnEnvelope("s-denied", "Refund ORD-1", Grants: []));
        await Assert.That(refundExecutions).IsEqualTo(0);
        await Assert.That(deniedTurn.ResponseText).Contains("Denied");

        Guid sharedEffect = Guid.NewGuid();
        var allowedContext = CreateAttemptContext("contoso", sharedEffect, memoizer);

        var allowedTurn = await runner.RunTurnAsync(
            allowedContext,
            new AgentTurnEnvelope("s-allowed", "Refund ORD-2", Actor: "billing-bot", Grants: ["orders.refund"]));
        await Assert.That(refundExecutions).IsEqualTo(1);
        await Assert.That(allowedTurn.ResponseText).Contains("refunded");

        revocableAuthorizer.Revoke("orders.refund");
        var revokedRetryTurn = await runner.RunTurnAsync(
            CreateAttemptContext("contoso", Guid.NewGuid(), memoizer),
            new AgentTurnEnvelope("s-revoked", "Refund ORD-2", Actor: "billing-bot", Grants: ["orders.refund"]));
        await Assert.That(refundExecutions).IsEqualTo(1);
        await Assert.That(revokedRetryTurn.ResponseText).Contains("Denied");

        int deniedBeforeReplay = decisions.Count(d => d.Status == AgentToolStatus.Denied);
        var sameEffectRetryTurn = await runner.RunTurnAsync(
            CreateAttemptContext("contoso", sharedEffect, memoizer),
            new AgentTurnEnvelope("s-allowed", "Refund ORD-2", Actor: "billing-bot", Grants: ["orders.refund"]));
        await Assert.That(refundExecutions).IsEqualTo(1);
        await Assert.That(sameEffectRetryTurn.ResponseText).Contains("Denied");
        await Assert.That(decisions.Count(d => d.Status == AgentToolStatus.Denied)).IsEqualTo(deniedBeforeReplay + 1);
        await Assert.That(decisions.Any(d => d.Status == AgentToolStatus.Allowed)).IsTrue();
        await Assert.That(decisions.Any(d => d.Status == AgentToolStatus.Denied)).IsTrue();
    }

    [Test]
    public async Task BridgedToolsAdvertiseTheirTypedInputSchemaAndAreNotWrappedInAnotherMemoizer()
    {
        var refundTool = AgentTool.Create(
            "refund_order",
            "orders.refund",
            AgentFrameworkTestJsonContext.Default.OrderRefundInput,
            AgentFrameworkTestJsonContext.Default.OrderRefundOutput,
            (_, input, _) => ValueTask.FromResult(new OrderRefundOutput(input.OrderId, "refunded")));

        var bridged = BifrostAgentToolBridge.ToAITools([refundTool]).Single();
        var properties = ((AIFunction)bridged).JsonSchema.GetProperty("properties");
        await Assert.That(properties.TryGetProperty("OrderId", out _) || properties.TryGetProperty("orderId", out _)).IsTrue();
        await Assert.That(bridged.WithBifrostStepMemoization()).IsSameReferenceAs(bridged);
    }

    [Test]
    public async Task TimedOutTurnLeavesCommittedSessionStoreHistoryUnchangedAndReleasesLeaseForSuccessorTurn()
    {
        var anchor = new DateTimeOffset(2026, 12, 7, 20, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var attemptTimeout = TimeSpan.FromSeconds(15);
        var sessionStore = new InMemoryDurableAgentSessionStore();
        var chat = new TimeoutAwareHistoryChatClient();
        var agent = chat.CreateDurableAIAgent(name: "session-guarded-agent");
        var runner = new DurableAgentRunner(agent, new DurableAgentRunnerOptions { SessionStore = sessionStore });

        var compiled = SupportAgentTestService.CompiledService;
        var typedJob = SupportAgentTestService.RunTurn.ToTypedJob();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .BindDurableAgent(typedJob, SupportAgentTestService.RunTurn.HandlerKey, runner)
            .Build();

        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            worker,
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>
            {
                [SupportAgentTestService.Sessions.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 2, FairnessKey = new() { Pending = 4, Concurrency = 1 } },
            },
            clock,
            capabilities: null,
            schedules: null,
            fairness:
            [
                BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(
                    SupportAgentTestService.Sessions.Key,
                    "support.session-id",
                    typedJob.Input,
                    SupportAgentTestService.ReadSessionId),
            ]);

        var first = dispatcher.TryDispatch(
            typedJob,
            new("contoso", Guid.NewGuid(), new(Guid.NewGuid().ToString("N")), clock.GetUtcNow().AddMinutes(5), new AgentTurnEnvelope("bob", "Hello"))
            {
                AttemptTimeout = attemptTimeout,
            }).Ticket!;
        var firstOutcome = await first.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(firstOutcome.ResponseText).IsEqualTo("[1] Echo: Hello");

        var stalled = dispatcher.TryDispatch(
            typedJob,
            new("contoso", Guid.NewGuid(), new(Guid.NewGuid().ToString("N")), clock.GetUtcNow().AddMinutes(5), new AgentTurnEnvelope("bob", TimeoutAwareHistoryChatClient.HangPrompt))
            {
                AttemptTimeout = attemptTimeout,
            }).Ticket!;
        await chat.HangStarted.WaitAsync(TimeSpan.FromSeconds(5));

        var successor = dispatcher.TryDispatch(
            typedJob,
            new("contoso", Guid.NewGuid(), new(Guid.NewGuid().ToString("N")), clock.GetUtcNow().AddMinutes(5), new AgentTurnEnvelope("bob", "Still there?"))
            {
                AttemptTimeout = attemptTimeout,
            }).Ticket!;

        clock.Advance(attemptTimeout);
        await Assert.ThrowsAsync<TimeoutException>(async () => await stalled.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

        var successorOutcome = await successor.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(successorOutcome.ResponseText).IsEqualTo("[2] Echo: Still there?");
        await Assert.That(sessionStore.ActiveCheckedOutSessions).IsEqualTo(0);
        await Assert.That(sessionStore.ReadSnapshot(new AgentSessionIdentity { Tenant = "contoso", SessionId = "bob" }).Version).IsEqualTo(2);
    }

    [Test]
    public async Task OpenTelemetryEmitsNestedTurnChatAndToolActivitiesUnderParentWorkflowSpan()
    {
        using var parentSource = new ActivitySource("Bifrost.AgentFramework.Tests.Parent");
        var recorded = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source =>
                source.Name == AgentFrameworkTelemetry.ActivitySourceName ||
                source.Name == "Bifrost.AgentFramework.Tests.Parent",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => recorded.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(listener);

        var pingTool = AIFunctionFactory.Create(
            (string target) => $"pong:{target}",
            name: "ping_target");
        var chat = new SingleToolTurnChatClient("ping_target", "edge-1");
        var agent = chat.CreateDurableAIAgent(name: "telemetry-agent", tools: [pingTool]);
        var runner = new DurableAgentRunner(agent);

        ActivityTraceId parentTraceId;
        using (var parent = parentSource.StartActivity("workflow.step", ActivityKind.Internal)!)
        {
            parentTraceId = parent.TraceId;
            var context = CreateAttemptContext("fabrikam", Guid.NewGuid(), new InMemoryAttemptStepMemoizer());
            var outcome = await runner.RunTurnAsync(context, new AgentTurnEnvelope("trace-session", "Ping edge-1"));
            await Assert.That(outcome.ResponseText).Contains("pong:edge-1");
        }

        var spans = recorded.Where(a => a.Source.Name == AgentFrameworkTelemetry.ActivitySourceName && a.TraceId == parentTraceId).ToArray();
        await Assert.That(spans.Any(a => a.OperationName == AgentFrameworkTelemetry.TurnActivityName)).IsTrue();
        await Assert.That(spans.Any(a => a.OperationName == AgentFrameworkTelemetry.ChatActivityName)).IsTrue();
        await Assert.That(spans.Any(a => a.OperationName == AgentFrameworkTelemetry.ToolActivityName)).IsTrue();
    }

    [Test]
    public async Task StreamedTurnKillAndRetryReplaysStreamedTurnsAndToolCallsWithZeroModelCallsOnRetry()
    {
        int toolExecutions = 0;
        var lookupTool = AIFunctionFactory.Create(
            (string ticketId) =>
            {
                int run = Interlocked.Increment(ref toolExecutions);
                return $"ticket={ticketId};status=open;run={run.ToString(CultureInfo.InvariantCulture)}";
            },
            name: "lookup_ticket",
            description: "Reads ticket status.");

        var chat = new MultiChunkStreamingToolChatClient();
        var agent = chat.CreateDurableAIAgent(
            instructions: "Stream ticket answers.",
            name: "streaming-ticket-agent",
            tools: [lookupTool]);
        var runner = new DurableAgentRunner(agent);
        var memoizer = new InMemoryAttemptStepMemoizer();
        Guid effectId = Guid.NewGuid();

        var attempt1Chunks = new List<string>();
        var attempt1 = CreateAttemptContext("contoso", effectId, memoizer);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await runner.RunStreamingTurnAsync(
                attempt1,
                new AgentTurnEnvelope("stream-session-1", "Check T-900"),
                (update, _) =>
                {
                    if (!string.IsNullOrEmpty(update.Text))
                    {
                        attempt1Chunks.Add(update.Text);
                    }

                    return ValueTask.CompletedTask;
                });
            throw new InvalidOperationException("Simulated worker kill before step outcome commits.");
        });

        await Assert.That(chat.StreamingModelCalls).IsEqualTo(2);
        await Assert.That(chat.NonStreamingModelCalls).IsEqualTo(0);
        await Assert.That(toolExecutions).IsEqualTo(1);
        await Assert.That(attempt1Chunks.Count).IsEqualTo(3);

        var attempt2Chunks = new List<string>();
        var attempt2 = CreateAttemptContext("contoso", effectId, memoizer);
        var replayedOutcome = await runner.RunStreamingTurnAsync(
            attempt2,
            new AgentTurnEnvelope("stream-session-1", "Check T-900"),
            (update, _) =>
            {
                if (!string.IsNullOrEmpty(update.Text))
                {
                    attempt2Chunks.Add(update.Text);
                }

                return ValueTask.CompletedTask;
            });

        await Assert.That(chat.StreamingModelCalls).IsEqualTo(2);
        await Assert.That(chat.NonStreamingModelCalls).IsEqualTo(0);
        await Assert.That(toolExecutions).IsEqualTo(1);
        await Assert.That(replayedOutcome.ChatCallCount).IsEqualTo(2);
        await Assert.That(replayedOutcome.ReplayedChatCallCount).IsEqualTo(2);
        await Assert.That(replayedOutcome.ToolCallCount).IsEqualTo(1);
        await Assert.That(replayedOutcome.ReplayedToolCallCount).IsEqualTo(1);
        await Assert.That(replayedOutcome.ResponseText).IsEqualTo("Streamed summary: ticket=T-900;status=open;run=1 - done.");
        await Assert.That(string.Concat(attempt2Chunks)).IsEqualTo("Streamed summary: ticket=T-900;status=open;run=1 - done.");
    }

    [Test]
    public async Task StreamedTurnKilledMidToolReplaysFirstStreamedModelCallWithoutRebillingProvider()
    {
        int lookupCalls = 0;
        int auditCalls = 0;
        using var attempt1KillCts = new CancellationTokenSource();
        var lookupTool = AIFunctionFactory.Create(
            (string ticketId) =>
            {
                int run = Interlocked.Increment(ref lookupCalls);
                return $"ticket={ticketId};run={run.ToString(CultureInfo.InvariantCulture)}";
            },
            name: "lookup_ticket",
            description: "Reads ticket status.");
        var auditTool = AIFunctionFactory.Create(
            (string ticketId, CancellationToken ct) =>
            {
                if (Interlocked.Increment(ref auditCalls) == 1)
                {
                    attempt1KillCts.Cancel();
                    ct.ThrowIfCancellationRequested();
                }

                return $"audited={ticketId}";
            },
            name: "audit_ticket",
            description: "Audits ticket access.");

        var chat = new TwoToolStreamingChatClient();
        var agent = chat.CreateDurableAIAgent(
            instructions: "Lookup and audit tickets.",
            name: "two-tool-streaming-agent",
            tools: [lookupTool, auditTool]);
        var runner = new DurableAgentRunner(agent);
        var memoizer = new InMemoryAttemptStepMemoizer();
        Guid effectId = Guid.NewGuid();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
        {
            await runner.RunStreamingTurnAsync(
                CreateAttemptContext("contoso", effectId, memoizer),
                new AgentTurnEnvelope("stream-session-2", "Inspect T-777"),
                cancellationToken: attempt1KillCts.Token);
        });

        await Assert.That(chat.FirstTurnStreamingCalls).IsEqualTo(1);
        await Assert.That(chat.SecondTurnStreamingCalls).IsEqualTo(0);
        await Assert.That(lookupCalls).IsEqualTo(1);
        await Assert.That(auditCalls).IsEqualTo(1);

        var completed = await runner.RunStreamingTurnAsync(
            CreateAttemptContext("contoso", effectId, memoizer),
            new AgentTurnEnvelope("stream-session-2", "Inspect T-777"));

        await Assert.That(chat.FirstTurnStreamingCalls).IsEqualTo(1);
        await Assert.That(chat.SecondTurnStreamingCalls).IsEqualTo(1);
        await Assert.That(lookupCalls).IsEqualTo(1);
        await Assert.That(auditCalls).IsEqualTo(2);
        await Assert.That(completed.ReplayedChatCallCount).IsEqualTo(1);
        await Assert.That(completed.ReplayedToolCallCount).IsEqualTo(1);
        await Assert.That(completed.ResponseText).IsEqualTo("Completed: ticket=T-777;run=1 | audited=T-777");
    }

    [Test]
    public async Task ComputePromptDigest_UsesCompactDefaultEscapedCanonicalBytes()
    {
        var compactDefaultOptions = new JsonSerializerOptions(AIJsonUtilities.DefaultOptions)
        {
            WriteIndented = false,
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.Default,
        };
        ChatMessage[][] cases =
        [
            [new ChatMessage(ChatRole.User, "hello")],
            [
                new ChatMessage(ChatRole.System, "Use café & <tag> + 'quote'."),
                new ChatMessage(ChatRole.User, "Order order-é status"),
            ],
        ];

        foreach (var messages in cases)
        {
            string expectedJson = JsonSerializer.Serialize(messages, compactDefaultOptions);
            string expectedDigest = Convert.ToHexStringLower(
                System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(expectedJson)));

            await Assert.That(MemoizingAgentChatClient.ComputePromptDigest(messages)).IsEqualTo(expectedDigest);
        }
    }

    private static JobAttemptContext CreateAttemptContext(string tenant, Guid effectId, IAttemptStepMemoizer memoizer)
    {
        Guid invocationId = Guid.NewGuid();
        return new JobAttemptContext(
            tenant,
            invocationId,
            Guid.NewGuid(),
            effectId,
            new OperationKey(invocationId.ToString("N")))
        {
            StepMemoizer = memoizer,
        };
    }

    private sealed class SupportWorkflowContinuationBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments) =>
            binding.Id switch
            {
                "support.build-first-turn" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.BuildFirstTurn(arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!),
                    AgentFrameworkTestJsonContext.Default.AgentTurnEnvelope),
                "support.build-follow-up-turn" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.BuildFollowUpTurn(arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!),
                    AgentFrameworkTestJsonContext.Default.AgentTurnEnvelope),
                "support.deadline" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.ReadDeadline(arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!).ToString("O", CultureInfo.InvariantCulture),
                    AgentFrameworkTestJsonContext.Default.String),
                "support.apply-first-reply" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.ApplyFirstReply(
                        arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!,
                        arguments[1].Deserialize(AgentFrameworkTestJsonContext.Default.AgentTurnOutcome)!),
                    AgentFrameworkTestJsonContext.Default.SupportConversationState),
                "support.apply-follow-up-prompt" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.ApplyFollowUpPrompt(
                        arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!,
                        arguments[1].Deserialize(AgentFrameworkTestJsonContext.Default.String)!),
                    AgentFrameworkTestJsonContext.Default.SupportConversationState),
                "support.mark-timed-out" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.MarkTimedOut(arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!),
                    AgentFrameworkTestJsonContext.Default.SupportConversationState),
                "support.apply-follow-up-reply" => JsonSerializer.SerializeToElement(
                    SupportConversationBindings.ApplyFollowUpReply(
                        arguments[0].Deserialize(AgentFrameworkTestJsonContext.Default.SupportConversationState)!,
                        arguments[1].Deserialize(AgentFrameworkTestJsonContext.Default.AgentTurnOutcome)!),
                    AgentFrameworkTestJsonContext.Default.SupportConversationState),
                _ => throw new InvalidOperationException($"Unknown support workflow binding '{binding.Id}'."),
            };
    }

    private sealed class HistoryCountingChatClient : IChatClient
    {
        private int callCount;

        internal int CallCount => Volatile.Read(ref this.callCount);

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.callCount);
            var users = messages.Where(m => m.Role == ChatRole.User).ToArray();
            string latest = users.Length == 0 ? string.Empty : users[^1].Text;
            string count = users.Length.ToString(CultureInfo.InvariantCulture);
            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, $"[{count}] Echo: {latest}")));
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

    private sealed class CrashOnSecondTurnFirstAttemptChatClient : IChatClient
    {
        private int firstTurnCalls;
        private int secondTurnCalls;

        internal int FirstTurnCalls => Volatile.Read(ref this.firstTurnCalls);

        internal int SecondTurnCalls => Volatile.Read(ref this.secondTurnCalls);

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            var snapshot = messages.ToArray();
            var toolResult = snapshot
                .SelectMany(m => m.Contents)
                .OfType<FunctionResultContent>()
                .LastOrDefault();

            if (toolResult is null)
            {
                Interlocked.Increment(ref this.firstTurnCalls);
                var call = new FunctionCallContent(
                    "call-ticket-1",
                    "lookup_ticket",
                    new Dictionary<string, object?> { ["ticketId"] = "T-100" });
                return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, [call])));
            }

            int secondCall = Interlocked.Increment(ref this.secondTurnCalls);
            if (secondCall == 1)
            {
                throw new InvalidOperationException("Simulated transient model failure after tool side effect.");
            }

            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, $"Summary: {toolResult.Result}")));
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

    private sealed class RefundToolCallingChatClient : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            var snapshot = messages.ToArray();
            var toolResult = snapshot
                .SelectMany(m => m.Contents)
                .OfType<FunctionResultContent>()
                .LastOrDefault();
            if (toolResult is null)
            {
                var call = new FunctionCallContent(
                    "call-refund-1",
                    "refund_order",
                    new Dictionary<string, object?>
                    {
                        ["OrderId"] = "ORD-2",
                        ["Amount"] = 49.99m,
                    });
                return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, [call])));
            }

            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, $"Outcome: {toolResult.Result}")));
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

    private sealed class TimeoutAwareHistoryChatClient : IChatClient
    {
        internal const string HangPrompt = "__HANG_UNTIL_TIMEOUT__";

        private readonly TaskCompletionSource hangStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task HangStarted => this.hangStarted.Task;

        public async Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            var users = messages.Where(m => m.Role == ChatRole.User).ToArray();
            string latest = users.Length == 0 ? string.Empty : users[^1].Text;
            if (latest == HangPrompt)
            {
                this.hangStarted.TrySetResult();
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
            }

            string count = users.Length.ToString(CultureInfo.InvariantCulture);
            return new ChatResponse(new ChatMessage(ChatRole.Assistant, $"[{count}] Echo: {latest}"));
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

    private sealed class SingleToolTurnChatClient(string toolName, string target) : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            var toolResult = messages
                .SelectMany(m => m.Contents)
                .OfType<FunctionResultContent>()
                .LastOrDefault();
            if (toolResult is null)
            {
                var call = new FunctionCallContent(
                    "call-ping-1",
                    toolName,
                    new Dictionary<string, object?> { ["target"] = target });
                return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, [call])));
            }

            return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, $"Result: {toolResult.Result}")));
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

    private sealed class RevocableGrantAuthorizer : IAgentToolAuthorizer
    {
        private readonly ConcurrentDictionary<string, byte> revoked = new(StringComparer.Ordinal);

        internal void Revoke(string grant) => this.revoked[grant] = 1;

        public ValueTask<bool> IsAllowedAsync(AgentAttempt attempt, string requiredGrant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(attempt.Authority.Grants.Contains(requiredGrant) && !this.revoked.ContainsKey(requiredGrant));
    }

    private sealed class RecordingToolAudit(ConcurrentQueue<AgentToolDecision> sink) : IAgentToolAudit
    {
        public ValueTask RecordAsync(AgentToolDecision decision, CancellationToken cancellationToken)
        {
            sink.Enqueue(decision);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class MultiChunkStreamingToolChatClient : IChatClient
    {
        private int streamingCalls;
        private int nonStreamingCalls;

        internal int StreamingModelCalls => Volatile.Read(ref this.streamingCalls);

        internal int NonStreamingModelCalls => Volatile.Read(ref this.nonStreamingCalls);

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.nonStreamingCalls);
            throw new InvalidOperationException("Streaming turn should not invoke GetResponseAsync.");
        }

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.streamingCalls);
            await Task.Yield();
            var toolResult = messages
                .SelectMany(m => m.Contents)
                .OfType<FunctionResultContent>()
                .LastOrDefault();
            if (toolResult is null)
            {
                var call = new FunctionCallContent(
                    "call-stream-1",
                    "lookup_ticket",
                    new Dictionary<string, object?> { ["ticketId"] = "T-900" });
                yield return new ChatResponseUpdate(ChatRole.Assistant, [call]) { ResponseId = "resp-1" };
                yield break;
            }

            yield return new ChatResponseUpdate(ChatRole.Assistant, "Streamed summary: ") { ResponseId = "resp-2" };
            await Task.Yield();
            yield return new ChatResponseUpdate(ChatRole.Assistant, $"{toolResult.Result}") { ResponseId = "resp-2" };
            await Task.Yield();
            yield return new ChatResponseUpdate(ChatRole.Assistant, " - done.") { ResponseId = "resp-2" };
        }

        public object? GetService(Type serviceType, object? serviceKey = null) =>
            serviceKey is null && serviceType.IsInstanceOfType(this) ? this : null;

        public void Dispose()
        {
        }
    }

    private sealed class TwoToolStreamingChatClient : IChatClient
    {
        private int firstTurnCalls;
        private int secondTurnCalls;

        internal int FirstTurnStreamingCalls => Volatile.Read(ref this.firstTurnCalls);

        internal int SecondTurnStreamingCalls => Volatile.Read(ref this.secondTurnCalls);

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Streaming turn should not invoke GetResponseAsync.");

        public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages,
            ChatOptions? options = null,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            var toolResults = messages
                .SelectMany(m => m.Contents)
                .OfType<FunctionResultContent>()
                .ToArray();
            if (toolResults.Length == 0)
            {
                Interlocked.Increment(ref this.firstTurnCalls);
                var lookup = new FunctionCallContent(
                    "call-lookup",
                    "lookup_ticket",
                    new Dictionary<string, object?> { ["ticketId"] = "T-777" });
                var audit = new FunctionCallContent(
                    "call-audit",
                    "audit_ticket",
                    new Dictionary<string, object?> { ["ticketId"] = "T-777" });
                yield return new ChatResponseUpdate(ChatRole.Assistant, [lookup, audit]) { ResponseId = "resp-tools" };
                yield break;
            }

            Interlocked.Increment(ref this.secondTurnCalls);
            yield return new ChatResponseUpdate(ChatRole.Assistant, "Completed: ") { ResponseId = "resp-final" };
            yield return new ChatResponseUpdate(
                ChatRole.Assistant,
                $"{toolResults[0].Result} | {toolResults[1].Result}")
            {
                ResponseId = "resp-final",
            };
        }

        public object? GetService(Type serviceType, object? serviceKey = null) =>
            serviceKey is null && serviceType.IsInstanceOfType(this) ? this : null;

        public void Dispose()
        {
        }
    }
}
