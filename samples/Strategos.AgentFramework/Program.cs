using Microsoft.Agents.AI;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

using Strategos.AgentFramework;
using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

var definition = Service.Create("agent-turns");
var input = new Schema<AgentTurn>("agent-turn.request");
var pool = definition.Pool("sessions").PerTenantConcurrency(4).FairnessKey("session-id", input, ConversationKey);
var declared = definition.Job("turn", 1, input, new Schema<TurnResult>("agent-turn.result")).In(pool).Handler("agent.turn");
var job = TypedJob<AgentTurn, TurnResult>.From(declared);
var compiled = ServiceCompiler.Compile(definition.Build()).Service
    ?? throw new InvalidOperationException("The agent turn service did not compile.");
var client = new ScriptedChatClient();
var fixtureClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
var attemptTimeout = TimeSpan.FromSeconds(30);
var waitForTest = TimeSpan.FromSeconds(10);

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddSingleton<TimeProvider>(fixtureClock);
builder.Services.AddSingleton<SessionStore>();
builder.Services.AddSingleton<IChatClient>(client);
builder.Services.AddSingleton<AIAgent>(services => services.GetRequiredService<IChatClient>()
    .AsAIAgent(instructions: "You are a support assistant. Answer briefly.", name: "support-agent"));
builder.Services.AddScoped<TurnHandler>();

IServiceScopeFactory? scopes = null;
var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(job, "agent.turn", async (context, turn, cancellationToken) =>
    {
        var factory = scopes ?? throw new InvalidOperationException("The agent host has not been built.");
        using var timeout = new CancellationTokenSource(attemptTimeout, fixtureClock);
        using var signal = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        await using var attempt = factory.CreateAsyncScope();
        try
        {
            return await attempt.ServiceProvider.GetRequiredService<TurnHandler>().HandleAsync(turn, context.Tenant, signal.Token);
        }
        catch (OperationCanceledException failure) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            attempt.ServiceProvider.GetRequiredService<SessionStore>().MarkTimedOut(turn.TurnId);
            throw new TimeoutException("The agent turn reached its attempt timeout.", failure);
        }
    }).Build();

builder.Services.AddStrategosHostProfile(HostProfile.Development);
builder.Services.AddStrategosKeyedLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
{
    [pool.Key] = new(64, 64, 4, TimeSpan.Zero) { FairnessKey = new(8, 1) },
}, [LocalFairnessBinding.Create(pool.Key, "session-id", input, ConversationKey)]);

var host = builder.Build();
await using var owner = (IAsyncDisposable)host;
scopes = host.Services.GetRequiredService<IServiceScopeFactory>();
await host.StartAsync();
var store = host.Services.GetRequiredService<SessionStore>();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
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
        // The handler's linked token cancelled the Agent Framework call.
    }

    var recovered = await recoveryTicket.Completion.WaitAsync(waitForTest);
    var expired = store.Read(interrupted);
    var resumed = store.Read(recovery);
    passed &= expired.Status == TurnStatus.TimedOut && expired.Reply is null && client.TimeoutCalls == 1 &&
        resumed.Status == TurnStatus.Completed && resumed.Reply == "[1] Noted: Continue after timeout" &&
        scopeIds.Add(recovered.ScopeId);
    Console.WriteLine($"timeout attempts: {client.TimeoutCalls}, successor reply: {resumed.Reply}");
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
        fixtureClock.GetUtcNow().AddMinutes(1), turn), stopping);

static string ConversationKey(AgentTurn turn) => turn.Session.SessionId;
