using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Abstractions;
using Bifrost.Agents;
using Bifrost.Agents.Abstractions;
using Bifrost.Durable;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Steps;

using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

/// <summary>The embedded workflow host of the agent arm, with the limits of the contract.</summary>
internal static class AgentHost
{
    /// <summary>The slots of the supervisor and the retry policy of the workflow, which is compiled into the graph.</summary>
    public static SuiteEffective Effective(BenchProfile profile)
    {
        RetryPolicy retry = new AgentStreamFlow().Flow[0].Retry!;
        return new(Limits(profile).CpuSlots, retry.MaxAttempts, (int)retry.Delay.TotalMilliseconds);
    }

    /// <summary>The connections of the engine and of its clients, with the settings that the product documents for a pool of the application.</summary>
    public static NpgsqlDataSource Pool(SuiteDatabase database) => BifrostNpgsqlDataSourceDefaults.CreatePooled(database.Embedded("bifrost-worker"));

    /// <summary>Builds the host, creates its schema and fills the pool. <paramref name="answer"/> is the body of the durable step.</summary>
    /// <remarks>The contract limits what executes and not what waits, so the number of pending runs has no limit.</remarks>
    public static async Task<IHost> StartAsync(BenchProfile profile, NpgsqlDataSource pool, Func<int, JobAttemptContext, CancellationToken, ValueTask<AgentReply>> answer)
    {
        var graph = AgentService.CompiledService;
        string digest = Convert.ToHexStringLower(SHA256.HashData(await File.ReadAllBytesAsync(typeof(AgentHost).Assembly.Location)));
        var deployment = new WorkflowDeployment
        {
            Bindings = new AgentServiceContinuationBindings(AgentJson.Default.Options).Activate(graph.Coordinator, digest),
            Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
            Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark" }),
            Capabilities = [],
        };
        SupervisorLimits limits = Limits(profile);
        int slots = limits.CpuSlots;
        IHost host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).ConfigureServices(services =>
        {
            services.AddScoped<IDurableWorkflowStartPolicy, AllowAll>();
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = AllowAll.Tenant, ActorId = AllowAll.Actor });
            services.AddSingleton<IDurableResultReader>(new ReplyReader(digest));
            services.AddSingleton<IWorkerEffectPlan, NoEffects>();
            services.AddBifrostWorkflowEffects([]);
            services.AddBifrostJournalWorkerEffectReconciliation();
            var routes = new DurableDispatchRoutes([graph.Dispatcher], graph.Dispatcher.Jobs.Select(job =>
                new DurableJobRoute(graph.Digest, job.Key, AgentService.PoolKey, new() { Pool = slots, PerTenant = slots })
                {
                    Pending = new() { Pool = int.MaxValue, PerTenant = int.MaxValue },
                }));
            var schemas = new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };
            var polling = new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(profile.Int("contract.client_poll_ms")),
                MaxOwned = slots,
                ScanBatch = slots,
            };
            services.AddBifrost(graph, AgentJson.Default.Options)
                .UsePostgres(pool, schemas)
                .AddAllRoles<AllowAll>(deployment, routes, limits, polling)
                .Bind(AgentService.Jobs.AnswerV1, (_, run, attempt, cancellation) => answer(run, attempt, cancellation));
        }).Build();
        await host.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
        await host.StartAsync();
        await SuitePool.FillAsync(pool);
        return host;
    }

    private static SupervisorLimits Limits(BenchProfile profile)
    {
        int slots = profile.Int("contract.max_executing_handlers");
        TimeSpan timeout = TimeSpan.FromSeconds(profile.Number("session.cell_timeout_s"));
        return new SupervisorLimits
        {
            Budget = AgentService.PoolKey,
            CpuSlots = slots,
            ProviderPermits = slots,
            SpendLimit = 1_000_000_000_000,
            LaunchSpend = 1,
            WaitSlots = 1,
            ExternalWait = timeout,
            HeartbeatLease = TimeSpan.FromSeconds(profile.Number("contract.lease_s")),
            ExecutionTimeout = timeout,
        };
    }

    private sealed class AllowAll : IDurableWorkflowStartPolicy, IWorkflowRunAccess
    {
        public const string Tenant = "bench-tenant";
        public const string Actor = "bench-producer";

        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run, WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == Actor);

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
            string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, JsonSerializer.SerializeToElement(new { }), deliveryKey, 1));
    }

    private sealed class ReplyReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == AgentService.ReplySchema && readerDigest == digest && result.Deserialize(AgentJson.Default.AgentReply) is not null;
    }

    /// <summary>The step writes nothing outside the workflow, so a repeated attempt is always safe.</summary>
    private sealed class NoEffects : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) => [];
    }
}

/// <summary>
/// The product agent step over a mock model. The model reads the run index from the prompt, waits <c>chunk_delay_ms</c>
/// before each of <c>chunks</c> chunks, and answers a JSON object that follows from the index and the seed.
/// </summary>
internal sealed class StreamedAgent : IChatClient, IStreamingHandler
{
    private const string PromptPrefix = "Summarize ticket ";
    private const int NoteBytesPerChunk = 16;

    private readonly int _seed;
    private readonly int _chunks;
    private readonly double _delayMs;
    private readonly IAgentStep<PromptState, AgentReply> _step;
    private readonly ConcurrentDictionary<Guid, ConcurrentQueue<string>> _streamed = new();

    public StreamedAgent(BenchProfile profile, SuiteCell cell)
    {
        _seed = profile.Int("contract.seed");
        _chunks = cell.Int("chunks");
        _delayMs = cell.Number("chunk_delay_ms");
        _step = new AgentStepBuilder<PromptState, AgentReply>()
            .WithSystemPrompt(_ => "Answer with one JSON object.")
            .WithUserPrompt(state => $"{PromptPrefix}{state.Run}")
            .WithStreaming(this)
            .WithApplyResult((state, reply, _) => Task.FromResult(StepResult<PromptState>.FromState(state with { Reply = reply })))
            .Build(this);
    }

    /// <summary>For each agent step, the tokens in their order of arrival and then the completed text.</summary>
    public IEnumerable<string> Streamed => _streamed.Values.Select(parts => string.Join('|', parts));

    public void Reset() => _streamed.Clear();

    public AgentReply Reply(int run) => new(run, SuitePayload.Create("json", _seed, run, _chunks * NoteBytesPerChunk));

    /// <summary>What <see cref="Streamed"/> must hold for one step of this run.</summary>
    public string Expected(int run)
    {
        string text = Text(run);
        return string.Join('|', [.. Chunks(text), text]);
    }

    public async ValueTask<AgentReply> AnswerAsync(int run, CancellationToken cancellationToken)
    {
        var state = new PromptState(Guid.NewGuid(), run, null);
        var context = new StepContext { WorkflowId = state.WorkflowId, StepName = "agent", CurrentPhase = "Answer" };
        StepResult<PromptState> result = await _step.ExecuteAsync(state, context, cancellationToken);
        return result.UpdatedState.Reply!;
    }

    public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        string prompt = messages.Last(message => message.Role == ChatRole.User).Text;
        foreach (string chunk in Chunks(Text(int.Parse(prompt.AsSpan(PromptPrefix.Length), CultureInfo.InvariantCulture))))
        {
            await SuiteDelay.WaitAsync(_delayMs, cancellationToken);
            yield return new ChatResponseUpdate(ChatRole.Assistant, chunk);
        }
    }

    public Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("The agent step must use the streaming path.");

    public object? GetService(Type serviceType, object? serviceKey = null) => null;

    public Task OnTokenReceivedAsync(string token, Guid workflowId, string stepName, CancellationToken cancellationToken = default) => Record(workflowId, token);

    public Task OnResponseCompletedAsync(string fullResponse, Guid workflowId, string stepName, CancellationToken cancellationToken = default) => Record(workflowId, fullResponse);

    public void Dispose()
    {
    }

    private string Text(int run) => JsonSerializer.Serialize(Reply(run), AgentJson.Default.AgentReply);

    private IEnumerable<string> Chunks(string text) =>
        Enumerable.Range(0, _chunks).Select(i => text[(text.Length * i / _chunks)..(text.Length * (i + 1) / _chunks)]);

    private Task Record(Guid workflowId, string text)
    {
        _streamed.GetOrAdd(workflowId, static _ => new()).Enqueue(text);
        return Task.CompletedTask;
    }

    private sealed record PromptState(Guid WorkflowId, int Run, AgentReply? Reply) : IWorkflowState;
}
