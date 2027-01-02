using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Agents.Workers;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Agents.Tests.Workers;

/// <summary>Exercises standalone typed inference, tool authorization, and final output admission.</summary>
public sealed class InferenceWorkerTests
{
    internal static AgentWorkerBinding Binding { get; } = CreateBinding("summary", 1);

    internal static AgentWorkerBinding CreateBinding(string job, int version)
    {
        var key = new VersionedKey(job, version);
        var pool = new PoolDefinition("notes-pool", PoolOrdering.TenantRotation, 64, 1, 1, 64);
        var declaration = new JobDefinition(key, pool.Key, "notes.input", "notes.output",
            JobRecovery.Reconcile, null, null, new("notes.inference", ["notes.input"], "notes.output"));
        var compiled = ServiceCompiler.Compile(new ServiceDefinition("notes", 1, [pool], [declaration], [], [], [], [], [])).Service!;
        return AgentWorkerBinding.FromManifest(compiled.Worker, key);
    }

    /// <summary>Creates independent workers with the same CLR input, evidence, and output types.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task StandaloneRegistrationsUseNamedBindings()
    {
        var second = CreateBinding("summary", 2);
        var services = new ServiceCollection()
            .AddInferenceWorker<string, string, string>(Binding, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 }, FixtureJson.Default.String,
                FixtureJson.Default.String, _ => new FixtureProvider(context => new AgentFinal<string>("summary: " + context.Input)))
            .AddInferenceWorker<string, string, string>(second, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 }, FixtureJson.Default.String,
                FixtureJson.Default.String, _ => new FixtureProvider(context => new AgentFinal<string>("excerpt: " + context.Input)));
        await using var host = services.BuildServiceProvider();
        await using var scope = host.CreateAsyncScope();
        var summary = scope.ServiceProvider.GetRequiredKeyedService<AgentWorker<string, string, string>>(Binding.Identity);
        var excerpt = scope.ServiceProvider.GetRequiredKeyedService<AgentWorker<string, string, string>>(second.Identity);

        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "operator", Grants = [] };
        var summaryStamp = new AgentAttempt(Binding.Identity, authority, "review-1", 1, "attempt-1");
        var excerptStamp = new AgentAttempt(second.Identity, authority, "review-2", 1, "attempt-2");
        await Assert.That(summary.Binding.Handler).IsEqualTo("notes.inference");
        await Assert.That(summary.Binding.ResultSchema).IsEqualTo("notes.output");
        await Assert.That((await summary.RunAsync("synthetic note", summaryStamp))!.ReadOutput(FixtureJson.Default.String))
            .IsEqualTo("summary: synthetic note");
        await Assert.That((await excerpt.RunAsync("synthetic note", excerptStamp))!.ReadOutput(FixtureJson.Default.String))
            .IsEqualTo("excerpt: synthetic note");
        await Assert.That(async () => await excerpt.RunAsync("wrong version", summaryStamp)).Throws<InvalidOperationException>();
    }

    /// <summary>Rejects unauthorized calls before parsing and propagates trusted authority to admitted callbacks.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ToolsUseTrustedGrantsAndCloseWithTheAttempt()
    {
        int blocked = 0;
        AgentAttempt? invoked = null;
        AgentToolSession? retained = null;
        var audit = new AuditSink();
        var grants = new List<string> { "note.read" };
        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "sam", Grants = [.. grants] };
        var stamp = new AgentAttempt(Binding.Identity, authority, "review-1", 2, "claim-1");
        grants.Add("note.write");

        var read = AgentTool.Create("read-note", "note.read", FixtureJson.Default.ToolInput, FixtureJson.Default.String,
            (scope, input, _) =>
            {
                invoked = scope;
                return ValueTask.FromResult(input.Term);
            });
        var write = AgentTool.Create("write-note", "note.write", FixtureJson.Default.ToolInput, FixtureJson.Default.String,
            (_, _, _) =>
            {
                blocked++;
                return ValueTask.FromResult("invalid");
            });
        var worker = new AgentWorker<string, string, string>(Binding, new ToolProvider(async (context, _) =>
        {
            retained = context.Tools;
            await Assert.That(context.Tools.Available.Single()).IsEqualTo("read-note");
            await Assert.That((await context.Tools.InvokeAsync("write-note", default)).Status).IsEqualTo(AgentToolStatus.Denied);
            await Assert.That((await context.Tools.InvokeAsync("unregistered", default)).Status).IsEqualTo(AgentToolStatus.Denied);
            var input = JsonSerializer.SerializeToElement(new ToolInput("guide", "attacker-tenant", "attacker-user"), FixtureJson.Default.ToolInput);
            var allowed = await context.Tools.InvokeAsync("read-note", input);
            await Assert.That(allowed.Status).IsEqualTo(AgentToolStatus.Allowed);
            await Assert.That((await context.Tools.InvokeAsync("read-note", input)).Status).IsEqualTo(AgentToolStatus.BudgetExceeded);
            return new AgentFinal<string>(allowed.Output!.Value.GetString()!);
        }), new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 1 }, FixtureJson.Default.String, FixtureJson.Default.String, tools: [read, write], authorizer: new GrantAuthorizer(), audit: audit);

        var result = await worker.RunAsync("review", stamp);
        await Assert.That(result!.ReadOutput(FixtureJson.Default.String)).IsEqualTo("guide");
        await Assert.That(blocked).IsEqualTo(0);
        await Assert.That(invoked).IsEqualTo(stamp);
        await Assert.That(invoked!.Authority.Grants.Single()).IsEqualTo("note.read");
        await Assert.That(audit.Decisions.Count).IsEqualTo(4);
        await Assert.That(audit.Decisions.All(decision => decision.Tenant == "tenant-a" && decision.Actor == "sam" &&
            decision.Invocation == "review-1" && decision.Attempt == "claim-1")).IsTrue();
        await Assert.That((await retained!.InvokeAsync("read-note", default)).Status).IsEqualTo(AgentToolStatus.Closed);
    }

    /// <summary>A final candidate waits for an already authorized tool to leave the attempt.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task FinalCandidateWaitsForStartedTool()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var providerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<AgentToolCall>? runningTool = null;
        var tool = AgentTool.Create("summarize", "summarize.read", FixtureJson.Default.String, FixtureJson.Default.String,
            async (_, value, cancellation) =>
            {
                started.SetResult();
                await release.Task.WaitAsync(cancellation);
                return value;
            });
        var provider = new ToolProvider(async (context, cancellation) =>
        {
            runningTool = context.Tools.InvokeAsync("summarize", JsonSerializer.SerializeToElement("note", FixtureJson.Default.String),
                cancellation).AsTask();
            await started.Task.WaitAsync(cancellation);
            providerDone.SetResult();
            return new AgentFinal<string>("report");
        });
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 1 }, FixtureJson.Default.String,
            FixtureJson.Default.String, tools: [tool], authorizer: new GrantAuthorizer());
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "team-a", Actor = "reviewer", Grants = ["summarize.read"] }, "visit-4", 1, "attempt-4");
        var pending = worker.RunAsync("note", attempt).AsTask();
        try
        {
            await providerDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(pending.IsCompleted).IsFalse();
        }
        finally
        {
            release.SetResult();
        }

        await Assert.That((await runningTool!)!.Status).IsEqualTo(AgentToolStatus.Allowed);
        await Assert.That((await pending)!.ReadOutput(FixtureJson.Default.String)).IsEqualTo("report");
    }

    /// <summary>Bounds evidence by item count and serialized bytes under the same execution authority.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task EvidenceIsScopedAndBounded()
    {
        var source = new FixtureEvidence("abc", new string('x', 100), "not-read");
        var worker = new AgentWorker<string, string, string>(Binding, new FixtureProvider(context =>
        {
            var evidence = context.Evidence.Single();
            return new AgentFinal<string>($"{evidence.Value}:{evidence.Source}:{evidence.Revision}");
        }), new AgentLimits { EvidenceItems = 3, EvidenceBytes = 20, ToolCalls = 0 }, FixtureJson.Default.String, FixtureJson.Default.String, [source]);
        var authority = new AgentAuthority { Tenant = "tenant-b", Actor = "reviewer", Grants = ["evidence.read"] };
        var candidate = await worker.RunAsync("bound", new(Binding.Identity, authority, "review-2", 1, "attempt-1"));
        await Assert.That(candidate!.ReadOutput(FixtureJson.Default.String)).IsEqualTo("abc:notes:v1");
        await Assert.That(source.ItemsRead).IsEqualTo(2);
        await Assert.That(source.Request!.Authority).IsEqualTo(authority);
        await Assert.That(source.Request.MaximumBytes).IsEqualTo(20);

        var limited = new FixtureEvidence("abc", "def");
        var workerByCount = new AgentWorker<string, string, string>(
            Binding,
            new FixtureProvider(context => new AgentFinal<string>(context.Evidence.Single().Value)),
            new AgentLimits { EvidenceItems = 1, EvidenceBytes = 100, ToolCalls = 0 }, FixtureJson.Default.String, FixtureJson.Default.String, [limited]);
        await workerByCount.RunAsync("bound", new(Binding.Identity, authority, "review-2", 1, "attempt-2"));
        await Assert.That(limited.ItemsRead).IsEqualTo(1);
    }

    /// <summary>Progress, failed commits and stale output cannot select or advance a workflow.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task OnlyCommittedFinalOutputCanAdvance()
    {
        var authority = new AgentAuthority { Tenant = "tenant-a", Actor = "reviewer", Grants = [] };
        var initial = new AgentAttempt(Binding.Identity, authority, "visit-1", 1, "claim-1");
        var current = new AgentAttempt(Binding.Identity, authority, "visit-1", 2, "claim-2");
        var outputStore = new FixtureOutputStore(current);
        var worker = new AgentWorker<string, string, string>(Binding, new FixtureProvider(context =>
            context.Input == "partial" ? new AgentIncomplete<string>("truncated") : new AgentFinal<string>(context.Input)),
            new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 }, FixtureJson.Default.String, FixtureJson.Default.String);

        await Assert.That(await worker.RunAndCommitAsync("partial", current, outputStore)).IsNull();
        var stale = (await worker.RunAsync("old report", initial))!;
        var final = (await worker.RunAsync("eligible report", current))!;
        await Assert.That(outputStore.Advances).IsEqualTo(0);
        await Assert.That(await outputStore.CommitFinalAsync(stale, default)).IsEqualTo(AgentCommitStatus.Stale);
        await Assert.That(outputStore.Advances).IsEqualTo(0);

        outputStore.FailNextCommit = true;
        await Assert.That(async () => await outputStore.CommitFinalAsync(final, default)).Throws<InvalidOperationException>();
        await Assert.That(outputStore.Advances).IsEqualTo(0);
        await Assert.That(outputStore.Chosen).IsNull();

        await Assert.That(await worker.RunAndCommitAsync("eligible report", current, outputStore)).IsEqualTo(AgentCommitStatus.Committed);
        await Assert.That(await outputStore.CommitFinalAsync(final, default)).IsEqualTo(AgentCommitStatus.Duplicate);
        await Assert.That(outputStore.Advances).IsEqualTo(1);
        await Assert.That(outputStore.Chosen).IsEqualTo("eligible report");
    }

    /// <summary>Truncated chat responses have no candidate and skip the final decoder.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ChatAdapterRequiresCompletedResponse()
    {
        int decoded = 0;
        var response = new ChatResponse(new ChatMessage(ChatRole.Assistant, "typed response")) { FinishReason = ChatFinishReason.Length };
        using var client = new FixtureChatClient(response);
        var provider = new ChatAgentProvider<string, string, string>(client, "chat:fixture-v1",
            context => [new ChatMessage(ChatRole.User, context.Input)],
            final =>
            {
                decoded++;
                return final.Text;
            });
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 }, FixtureJson.Default.String, FixtureJson.Default.String);
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "tenant-a", Actor = "reviewer", Grants = [] }, "visit-2", 1, "claim-3");
        await Assert.That(await worker.RunAsync("summarize the note", attempt)).IsNull();
        await Assert.That(decoded).IsEqualTo(0);

        response.FinishReason = ChatFinishReason.Stop;
        await Assert.That((await worker.RunAsync("summarize the note", attempt))!.ReadOutput(FixtureJson.Default.String)).IsEqualTo("typed response");
        await Assert.That(decoded).IsEqualTo(1);
        await Assert.That(client.Options!.ToolMode).IsEqualTo(ChatToolMode.None);
    }

    [Test]
    public async Task ChatAdapterRefusesAutomaticToolInvocation()
    {
        using var chat = new FunctionInvokingChatClient(new FixtureChatClient(new ChatResponse()));
        await Assert.That(() => new ChatAgentProvider<string, string, string>(
            chat, "fixture-v1", _ => [], response => response.Text)).Throws<ArgumentException>();
    }

    [Test]
    public async Task GrantRevokedAfterDiscoveryDeniesBeforeParsingAndCallback()
    {
        var authorizer = new GrantAuthorizer();
        var invoked = 0;
        var tool = AgentTool.Create("read-note", "note.read", FixtureJson.Default.String, FixtureJson.Default.String,
            (_, input, _) =>
            {
                invoked++;
                return ValueTask.FromResult(input);
            });
        var provider = new ToolProvider(async (context, cancellationToken) =>
        {
            await Assert.That(context.Tools.Available).IsEquivalentTo(new[] { "read-note" });
            authorizer.Active = false;
            var denied = await context.Tools.InvokeAsync("read-note", default, cancellationToken);
            await Assert.That(denied.Status).IsEqualTo(AgentToolStatus.Denied);
            return new AgentIncomplete<string>("authorization-revoked");
        });
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 1 }, FixtureJson.Default.String,
            FixtureJson.Default.String, tools: [tool], authorizer: authorizer);
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "tenant-a", Actor = "sam", Grants = ["note.read"] }, "review-4", 1, "attempt-4");
        await Assert.That(await worker.RunAsync("review", attempt)).IsNull();
        await Assert.That(invoked).IsEqualTo(0);
    }

    [Test]
    public async Task RevocationDuringAuditStillDeniesTheCallback()
    {
        var authorizer = new GrantAuthorizer();
        var invoked = 0;
        var tool = AgentTool.Create("read-note", "note.read", FixtureJson.Default.String, FixtureJson.Default.String,
            (_, input, _) =>
            {
                invoked++;
                return ValueTask.FromResult(input);
            });
        var argument = JsonSerializer.SerializeToElement("note", FixtureJson.Default.String);
        var provider = new ToolProvider(async (context, cancellationToken) =>
        {
            var outcome = await context.Tools.InvokeAsync("read-note", argument, cancellationToken);
            await Assert.That(outcome.Status).IsEqualTo(AgentToolStatus.Denied);
            return new AgentIncomplete<string>("authorization-revoked");
        });
        var audit = new AuditSink(decision =>
        {
            if (decision.Status == AgentToolStatus.Allowed)
            {
                authorizer.Active = false;
            }
        });
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 1 }, FixtureJson.Default.String,
            FixtureJson.Default.String, tools: [tool], authorizer: authorizer, audit: audit);
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "tenant-a", Actor = "sam", Grants = ["note.read"] }, "review-4", 1, "attempt-4");
        await Assert.That(await worker.RunAsync("review", attempt)).IsNull();
        await Assert.That(invoked).IsEqualTo(0);
        await Assert.That(audit.Decisions.Last().Status).IsEqualTo(AgentToolStatus.Denied);
    }

    [Test]
    public async Task ToolOutputLimitWithholdsOversizedResponse()
    {
        var tool = AgentTool.Create("read-note", "note.read", FixtureJson.Default.String, FixtureJson.Default.String,
            (_, _, _) => ValueTask.FromResult(new string('x', 60)));
        var argument = JsonSerializer.SerializeToElement("note", FixtureJson.Default.String);
        var provider = new ToolProvider(async (context, cancellationToken) =>
        {
            var outcome = await context.Tools.InvokeAsync("read-note", argument, cancellationToken);
            await Assert.That(outcome.Status).IsEqualTo(AgentToolStatus.OutputLimitExceeded);
            await Assert.That(outcome.Output).IsNull();
            return new AgentIncomplete<string>("response-budget");
        });
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 1, ToolOutputBytes = 10 },
            FixtureJson.Default.String, FixtureJson.Default.String, tools: [tool], authorizer: new GrantAuthorizer());
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "tenant-a", Actor = "sam", Grants = ["note.read"] }, "review-4", 1, "attempt-4");
        await Assert.That(await worker.RunAsync("review", attempt)).IsNull();
    }

    [Test]
    public async Task NullOutputCannotBecomeACommitCandidate()
    {
        var provider = new FixtureProvider(_ => new AgentFinal<string>(null!));
        var worker = new AgentWorker<string, string, string>(Binding, provider, new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 0 }, FixtureJson.Default.String,
            FixtureJson.Default.String);
        var attempt = new AgentAttempt(Binding.Identity, new() { Tenant = "tenant-a", Actor = "sam", Grants = [] }, "review-4", 1, "attempt-4");
        var store = new FixtureOutputStore(attempt);
        await Assert.That(await worker.RunAndCommitAsync("review", attempt, store)).IsNull();
        await Assert.That(store.Advances).IsEqualTo(0);
    }

    internal sealed record ToolInput(string Term, string Tenant, string Actor);

    internal sealed class FixtureProvider(Func<AgentContext<string, string>, AgentInferenceResult<string>> run)
        : IAgentProvider<string, string, string>
    {
        public string ModelId => "fixture-model-v1";

        public ValueTask<AgentInferenceResult<string>> InferAsync(AgentContext<string, string> context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(run(context));
    }

    private sealed class ToolProvider(Func<AgentContext<string, string>, CancellationToken, ValueTask<AgentInferenceResult<string>>> run)
        : IAgentProvider<string, string, string>
    {
        public string ModelId => "fixture-model-v1";

        public ValueTask<AgentInferenceResult<string>> InferAsync(AgentContext<string, string> context, CancellationToken cancellationToken) =>
            run(context, cancellationToken);
    }

    private sealed class GrantAuthorizer : IAgentToolAuthorizer
    {
        public bool Active { get; set; } = true;

        public ValueTask<bool> IsAllowedAsync(AgentAttempt attempt, string requiredGrant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(Active && attempt.Authority.Grants.Contains(requiredGrant));
    }

    private sealed class FixtureEvidence(params string[] values) : IAgentEvidenceSource<string, string>
    {
        public int ItemsRead { get; private set; }

        public AgentEvidenceRequest<string>? Request { get; private set; }

        public async IAsyncEnumerable<AgentEvidence<string>> ReadAsync(
            AgentEvidenceRequest<string> request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            this.Request = request;
            foreach (var value in values)
            {
                cancellationToken.ThrowIfCancellationRequested();
                this.ItemsRead++;
                await Task.Yield();
                yield return new(value, "notes", "v1");
            }
        }
    }

    private sealed class AuditSink(Action<AgentToolDecision>? observe = null) : IAgentToolAudit
    {
        public List<AgentToolDecision> Decisions { get; } = [];

        public ValueTask RecordAsync(AgentToolDecision decision, CancellationToken cancellationToken)
        {
            this.Decisions.Add(decision);
            observe?.Invoke(decision);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FixtureOutputStore(AgentAttempt trustedCurrent) : IAgentFinalOutputStore<string>
    {
        public string? Chosen { get; private set; }

        public int Advances { get; private set; }

        public bool FailNextCommit { get; set; }

        public ValueTask<AgentCommitStatus> CommitFinalAsync(AgentFinalCandidate<string> candidate, CancellationToken cancellationToken)
        {
            if (candidate.Attempt != trustedCurrent)
            {
                return ValueTask.FromResult(AgentCommitStatus.Stale);
            }

            if (this.Chosen is not null)
            {
                return ValueTask.FromResult(AgentCommitStatus.Duplicate);
            }

            if (this.FailNextCommit)
            {
                this.FailNextCommit = false;
                throw new InvalidOperationException("Simulated transaction failure.");
            }

            this.Chosen = candidate.ReadOutput(FixtureJson.Default.String);
            this.Advances++;
            return ValueTask.FromResult(AgentCommitStatus.Committed);
        }
    }

    [Test]
    public async Task ChatAgentProvider_ComputePromptDigest_UsesCompactDefaultEscapedCanonicalBytes()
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
            string expectedDigest = Bifrost.Buffers.Utf8Sha256.HexLower(expectedJson);

            await Assert.That(ChatAgentProvider<string, string, string>.ComputePromptDigest(messages)).IsEqualTo(expectedDigest);
        }
    }

    private sealed class FixtureChatClient(ChatResponse response) : IChatClient
    {
        public ChatOptions? Options { get; private set; }

        public Task<ChatResponse> GetResponseAsync(
            IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
        {
            Options = options;
            return Task.FromResult(response);
        }

        public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(
            IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose()
        {
        }
    }
}

[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(InferenceWorkerTests.ToolInput))]
internal sealed partial class FixtureJson : JsonSerializerContext;
