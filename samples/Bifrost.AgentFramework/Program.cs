using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Bifrost.AgentFramework;
using Bifrost.Agents.AgentFramework;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

var compiled = AgentTurnCatalog.CompiledService;
var job = AgentTurnCatalog.Turn.ToTypedJob();

var client = new ScriptedChatClient();
var fixtureClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
var attemptTimeout = TimeSpan.FromSeconds(30);
var waitForTest = TimeSpan.FromSeconds(10);
var durableSessionStore = new InMemoryDurableAgentSessionStore();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddSingleton<TimeProvider>(fixtureClock);
builder.Services.AddSingleton(durableSessionStore);
builder.Services.AddSingleton<IDurableAgentSessionStore>(durableSessionStore);
builder.Services.AddSingleton<SessionStore>();
builder.Services.AddSingleton<IChatClient>(client);
builder.Services.AddBifrostDurableAgent(services =>
    services.GetRequiredService<IChatClient>()
        .CreateDurableAIAgent(instructions: "You are a support assistant. Answer briefly.", name: "support-agent"));
builder.Services.AddScoped<TurnHandler>();

IServiceScopeFactory? scopes = null;
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, AgentTurnCatalog.Turn.HandlerKey, async (context, turn, cancellationToken) =>
    {
        var factory = scopes ?? throw new InvalidOperationException("The agent host has not been built.");
        await using var attempt = factory.CreateAsyncScope();
        return await attempt.ServiceProvider.GetRequiredService<TurnHandler>().HandleAsync(context, turn, cancellationToken);
    }).Build();

builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddBifrostKeyedLocalExecution(
    compiled,
    worker,
    new Dictionary<string, LocalPoolLimits>
    {
        [AgentTurnCatalog.Sessions.Key] = new() { Pending = 64, PendingPerTenant = 64, Concurrency = 4, FairnessKey = new() { Pending = 8, Concurrency = 1 } },
    },
    [
        BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(
            AgentTurnCatalog.Sessions.Key,
            AgentTurnCatalog.SessionId,
            job.Input,
            AgentTurnCatalog.ConversationKey),
    ]);

var host = builder.Build();
await using var owner = (IAsyncDisposable)host;
scopes = host.Services.GetRequiredService<IServiceScopeFactory>();
await host.StartAsync();
var store = host.Services.GetRequiredService<SessionStore>();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var runner = host.Services.GetRequiredService<DurableAgentRunner>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
var accepted = new List<LocalDispatchTicket<TurnResult>>();

try
{
    var alice = new SessionKey("contoso", "alice");
    var bob = new SessionKey("contoso", "bob");
    var carol = new SessionKey("fabrikam", "carol");
    for (int index = 1; index <= 3; index++)
    {
        Enqueue(alice, $"Alice question {index}");
        Enqueue(bob, $"Bob question {index}");
    }

    for (int index = 1; index <= 12; index++)
    {
        Enqueue(carol, $"Carol burst message {index}");
    }

    await client.BurstStarted.WaitAsync(waitForTest);
    client.CompleteBurst();
    var scopeIds = new HashSet<Guid>();
    foreach (var ticket in accepted)
    {
        scopeIds.Add((await ticket.Completion.WaitAsync(waitForTest)).ScopeId);
    }

    bool passed = SampleReport.Verify(store, scopeIds.Count);
    var interrupted = store.SaveRequest(new("contoso", "timeout"), ScriptedChatClient.TimeoutPrompt);
    var interruptedTicket = Dispatch(interrupted).Ticket
        ?? throw new InvalidOperationException("The timeout fixture turn did not enter the queue.");
    await client.TimeoutStarted.WaitAsync(waitForTest);
    var recovery = store.SaveRequest(interrupted.Session, "Continue after timeout");
    var recoveryTicket = Dispatch(recovery).Ticket
        ?? throw new InvalidOperationException("The successor fixture turn did not enter the queue.");
    fixtureClock.Advance(attemptTimeout);
    try
    {
        await interruptedTicket.Completion.WaitAsync(waitForTest);
        passed = false;
    }
    catch (TimeoutException failure) when (failure.InnerException is OperationCanceledException)
    {
        store.MarkTimedOut(interrupted.TurnId);
    }

    var recovered = await recoveryTicket.Completion.WaitAsync(waitForTest);
    var expired = store.Read(interrupted);
    var resumed = store.Read(recovery);
    passed &= expired.Status == TurnStatus.TimedOut && expired.Reply is null && client.TimeoutCalls == 1 &&
        resumed.Status == TurnStatus.Completed && resumed.Reply == "[1] Noted: Continue after timeout" &&
        scopeIds.Add(recovered.ScopeId);
    Console.WriteLine($"timeout attempts: {client.TimeoutCalls}, successor reply: {resumed.Reply}");

    var workflowCompiled = SupportEscalationCatalog.CompiledService;
    var workflowJob = SupportEscalationCatalog.AgentTurn.ToTypedJob();
    var workflowWorker = new WorkerBindings(workflowCompiled.Worker, workflowCompiled.Digest)
        .BindDurableAgent(workflowJob, SupportEscalationCatalog.AgentTurn.HandlerKey, runner)
        .Build();
    await using var workflowDispatcher = new LocalDispatcher(
        workflowCompiled.Dispatcher,
        workflowWorker,
        workflowCompiled.Digest,
        new Dictionary<string, LocalPoolLimits>
        {
            [SupportEscalationCatalog.Sessions.Key] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 2, FairnessKey = new() { Pending = 4, Concurrency = 1 } },
        },
        fixtureClock,
        capabilities: null,
        schedules: null,
        fairness:
        [
            BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(
                SupportEscalationCatalog.Sessions.Key,
                "escalation.session-id",
                workflowJob.Input,
                SupportEscalationCatalog.ReadSessionId),
        ]);
    var workflowRunner = new LocalWorkflowRunner(
        workflowCompiled,
        new SupportEscalationCatalogContinuationBindings(SupportEscalationJsonContext.Default.Options),
        workflowDispatcher,
        new LocalWorkflowJobs().Bind(workflowJob, SupportEscalationJsonContext.Default.AgentTurnEnvelope, SupportEscalationJsonContext.Default.AgentTurnOutcome),
        fixtureClock);
    await workflowRunner.DeliverSignalAsync(
        new LocalWorkflowScope { Tenant = "contoso", Scope = "ticket-101" },
        new WorkflowSignal { Name = "support.customer-reply", DeliveryKey = "signal-1", PayloadSchema = SupportEscalationCatalog.ReplySchemaId },
        "Please apply the credit.",
        SupportEscalationJsonContext.Default.String);
    var workflowOutcome = await workflowRunner.RunAsync(
        new VersionedKey("support-escalation", 1),
        new LocalWorkflowScope { Tenant = "contoso", Scope = "ticket-101" },
        new SupportEscalationState("workflow-alice", "Order arrived damaged", null, null, null, fixtureClock.GetUtcNow().Add(SupportEscalationWorkflow.RunBudget)),
        SupportEscalationJsonContext.Default.SupportEscalationState,
        cancellationToken: stopping);
    passed &= workflowOutcome.Outcome == EdgeKind.Success &&
        workflowOutcome.State.InitialReply == "[1] Noted: Order arrived damaged" &&
        workflowOutcome.State.FollowUpReply == "[2] Noted: Please apply the credit.";
    Console.WriteLine($"workflow replies: {workflowOutcome.State.InitialReply} -> {workflowOutcome.State.FollowUpReply}");

    Console.WriteLine(passed ? "PASS" : "FAIL");
    return passed ? 0 : 1;
}
finally
{
    client.CompleteBurst();
    await host.StopAsync();
}

void Enqueue(SessionKey session, string message)
{
    var turn = store.SaveRequest(session, message);
    var decision = Dispatch(turn);
    if (decision.Ticket is { } ticket)
    {
        accepted.Add(ticket);
        return;
    }

    store.MarkRejected(turn.TurnId, decision.Outcome);
}

LocalAdmission<TurnResult> Dispatch(AgentTurn turn) =>
    dispatcher.TryDispatch(job, new(turn.Session.TenantId, turn.TurnId, new(turn.TurnId.ToString("N")),
        fixtureClock.GetUtcNow().AddMinutes(1), turn) { AttemptTimeout = attemptTimeout }, stopping);
