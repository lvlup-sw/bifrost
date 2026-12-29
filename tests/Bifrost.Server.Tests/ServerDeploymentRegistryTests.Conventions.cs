// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Conventions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The convention applied to the server (task 5.12, DR-18, DR-19, U-17). The server refuses at its routes the same
/// invalid wire documents that the TypeScript SDK refuses, and identical and conflicting start, signal and approval
/// requests sent in parallel give one effect, the first receipt for each identical request and a conflict for each
/// changed one.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ServerDeploymentRegistryTests
{
    private const string RaceTenant = PortableTenant;

    /// <summary>The number of identical copies of a request in each race; one changed request runs beside them.</summary>
    private const int IdenticalCopies = 6;

    /// <summary>
    /// Each invalid document of <c>contracts/sdk/test/fixtures/server-ingress/cases.json</c> gets HTTP 400 at its route,
    /// and nothing is stored: no run, no signal and no decision. The TypeScript SDK refuses the same documents in
    /// <c>contracts/sdk/test/conventions.test.mjs</c>. The control of each route is a valid request built here, which
    /// the route accepts or answers with a status that is not 400.
    /// </summary>
    [Test]
    public async Task TheServerRefusesTheSharedInvalidWireFixturesAtItsRoutes()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(GateFlow()));
        using var http = RaceClient(server.BaseUri);
        using var cases = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SdkDirectory(), "test", "fixtures", "server-ingress", "cases.json")));
        string approvalRoute = $"/bifrost/v1/approvals/{Guid.NewGuid():D}/decisions";

        int refused = 0;
        var accepted = new List<string>();
        foreach (var entry in cases.RootElement.GetProperty("cases").EnumerateArray())
        {
            string body = entry.GetProperty("body").GetString()!;
            string route = body switch
            {
                "WorkflowStartRequestV1" => "/bifrost/v1/workflows:start",
                "WorkflowSignalRequestV1" => "/bifrost/v1/workflows:signal",
                "ApprovalDecisionRequestV1" => approvalRoute,
                _ => throw new InvalidOperationException("No route for " + body),
            };
            using var answer = await http.PostAsync(route, RawJson(entry.GetProperty("document").GetRawText()));
            if (answer.StatusCode == HttpStatusCode.BadRequest)
            {
                refused++;
            }
            else
            {
                accepted.Add($"{body}: {entry.GetProperty("name").GetString()} -> {(int)answer.StatusCode} {await answer.Content.ReadAsStringAsync()}");
            }
        }

        await Assert.That(accepted).IsEmpty().Because("each shared invalid document must be refused with 400:\n" + string.Join("\n", accepted));
        await Assert.That(refused).IsGreaterThanOrEqualTo(20);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", RaceTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", RaceTenant)).IsEqualTo(0L);

        using var validStart = await http.PostAsync("/bifrost/v1/workflows:start", WireJson(GateStart("ingress-control", "op-control", count: 1)));
        await Assert.That(validStart.StatusCode).IsEqualTo(HttpStatusCode.Created);
        using var validSignal = await http.PostAsync("/bifrost/v1/workflows:signal", RawJson(cases.RootElement.GetProperty("valid").GetProperty("WorkflowSignalRequestV1").GetRawText()));
        await Assert.That(validSignal.StatusCode).IsNotEqualTo(HttpStatusCode.BadRequest);
        using var validDecision = await http.PostAsync(approvalRoute, RawJson(cases.RootElement.GetProperty("valid").GetProperty("ApprovalDecisionRequestV1").GetRawText()));
        await Assert.That(validDecision.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
    }

    /// <summary>
    /// Start, approval and signal each race <see cref="IdenticalCopies"/> identical requests against one changed request
    /// over HTTP. Each race leaves one effect: one run, one decision, one consumed signal. Every request with the content
    /// of the winner gets the first receipt, and every changed request gets 409. Before task 5.12, a start with another
    /// operation key got the run of the first start with 201. The broken control runs the same race and the same check
    /// against a start that keeps the first row and answers every request with it, which the check must refuse. Two
    /// more races keep the identity and change only the content: a start with the same operation key and another
    /// initial state, and a decision with the same decision id and another outcome. Each must conflict. Before this
    /// round the start with changed content got the first run with 201 (the stored key held no digest of the content).
    /// </summary>
    [Test]
    public async Task IdenticalAndConflictingRequestsInParallelGiveOneEffectTheFirstReceiptAndAConflict()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(GateFlow()));
        using var http = RaceClient(server.BaseUri);

        var starts = await RaceAsync(
            http,
            "/bifrost/v1/workflows:start",
            JsonSerializer.Serialize(GateStart("race", "op-same", count: 1), WireOptions),
            JsonSerializer.Serialize(GateStart("race", "op-changed", count: 2), WireOptions));
        string? storedKey = await ScalarAsync(db.ConnectionString, "SELECT operation_key FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'race'");
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", RaceTenant)).IsEqualTo(1L)
            .Because(string.Join(" | ", starts.Select(static answer => $"{answer.Content} {answer.Status} {answer.Text}")));
        var startsProblems = RaceProblems(starts, storedKey!.StartsWith("op-same#", StringComparison.Ordinal) ? "same" : "changed", static answer => answer.Status == 201, ReceiptOfStart);
        await Assert.That(startsProblems).IsEmpty().Because(string.Join("\n", startsProblems));

        var atGate = await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting);
        Guid approval = await PendingApprovalAsync(db.ConnectionString, RaceTenant, "race");
        string route = $"/bifrost/v1/approvals/{approval:D}/decisions";
        var decisions = await RaceAsync(
            http,
            route,
            JsonSerializer.Serialize(new ApprovalDecisionRequestV1 { DecisionId = "4a3f0c2e-1b2d-4e5f-8a9b-0c1d2e3f4a5b", Outcome = ApprovalOutcomeV1.Approved }, WireOptions),
            JsonSerializer.Serialize(new ApprovalDecisionRequestV1 { DecisionId = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b", Outcome = ApprovalOutcomeV1.Approved }, WireOptions));
        string? decided = await ScalarAsync(db.ConnectionString, $"SELECT decision_id::text FROM bifrost_server.workflow_approval WHERE tenant = $1 AND approval_id = '{approval:D}'");
        await Assert.That(decided).IsNotNull();
        var decisionsProblems = RaceProblems(decisions, decided == "4a3f0c2e-1b2d-4e5f-8a9b-0c1d2e3f4a5b" ? "same" : "changed", static answer => answer.Status == 200, ReceiptOfDecision);
        await Assert.That(decisionsProblems).IsEmpty().Because(string.Join("\n", decisionsProblems));
        await Assert.That(decisions.Count(static answer => answer.Status == 200 && answer.Text.Contains("\"Committed\"", StringComparison.Ordinal))).IsEqualTo(1);

        await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting);
        var signals = await RaceAsync(
            http,
            "/bifrost/v1/workflows:signal",
            JsonSerializer.Serialize(new { workflowName = "gate-flow", workflowVersion = 1, scope = "race", signalName = "go", deduplicationId = "sig-race", payload = new { count = 5, tags = Array.Empty<int>() } }),
            JsonSerializer.Serialize(new { workflowName = "gate-flow", workflowVersion = 1, scope = "race", signalName = "go", deduplicationId = "sig-race", payload = new { count = 9, tags = Array.Empty<int>() } }));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(RaceTenant, "gate-flow", 1, "race", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        int count = ((JsonElement)finished.State.Payload!).GetProperty("count").GetInt32();
        int started = storedKey.StartsWith("op-same#", StringComparison.Ordinal) ? 1 : 2;
        await Assert.That(count == started + 5 || count == started + 9).IsTrue().Because($"one signal adds its count once to {started}, and the run ends with {count}");
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", RaceTenant)).IsEqualTo(1L);
        var signalsProblems = RaceProblems(signals, count == started + 5 ? "same" : "changed", static answer => answer.Status == 200, ReceiptOfSignal);
        await Assert.That(signalsProblems).IsEmpty().Because(string.Join("\n", signalsProblems));
        await Assert.That(atGate.RunId).IsEqualTo(finished.RunId);

        var contentStarts = await RaceAsync(
            http,
            "/bifrost/v1/workflows:start",
            JsonSerializer.Serialize(GateStart("race-content", "op-content", count: 1), WireOptions),
            JsonSerializer.Serialize(GateStart("race-content", "op-content", count: 2), WireOptions));
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'race-content'", RaceTenant)).IsEqualTo(1L);
        var contentGate = await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting, "race-content");
        int contentCount = ((JsonElement)contentGate.State.Payload!).GetProperty("count").GetInt32();
        var contentProblems = RaceProblems(contentStarts, contentCount == 1 ? "same" : "changed", static answer => answer.Status == 201, ReceiptOfStart);
        await Assert.That(contentProblems).IsEmpty().Because("the same operation key with another initial state must conflict:\n" + string.Join("\n", contentProblems));

        Guid contentApproval = await PendingApprovalAsync(db.ConnectionString, RaceTenant, "race-content");
        const string OneDecision = "5b4e1d3f-2c3e-4f60-9b0c-1d2e3f4a5b6c";
        var outcomes = await RaceAsync(
            http,
            $"/bifrost/v1/approvals/{contentApproval:D}/decisions",
            JsonSerializer.Serialize(new ApprovalDecisionRequestV1 { DecisionId = OneDecision, Outcome = ApprovalOutcomeV1.Approved }, WireOptions),
            JsonSerializer.Serialize(new ApprovalDecisionRequestV1 { DecisionId = OneDecision, Outcome = ApprovalOutcomeV1.Rejected }, WireOptions));
        string? outcome = await ScalarAsync(db.ConnectionString, $"SELECT status FROM bifrost_server.workflow_approval WHERE tenant = $1 AND approval_id = '{contentApproval:D}'");
        var outcomeProblems = RaceProblems(outcomes, outcome == "Approved" ? "same" : "changed", static answer => answer.Status == 200, ReceiptOfDecision);
        await Assert.That(outcomeProblems).IsEmpty().Because("the same decision id with another outcome must conflict:\n" + string.Join("\n", outcomeProblems));
        await Assert.That(outcomes.Count(static answer => answer.Status == 200 && answer.Text.Contains("\"Committed\"", StringComparison.Ordinal))).IsEqualTo(1);

        var broken = await BrokenStartRaceAsync(db.ConnectionString);
        await Assert.That(RaceProblems(broken.Answers, broken.Winner, static answer => answer.Status == 201, ReceiptOfStart)).IsNotEmpty()
            .Because("a start that answers a changed request with the first row must fail the race check");
    }

    /// <summary>
    /// Hold the run until PostgreSQL reports the signal waiting for its writer. Cancellation leaves
    /// no receipt, and a retry after release takes effect once.
    /// </summary>
    [Test]
    public async Task AContendedServerSignalWaitsForTheWriterAndHonorsCancellation()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(GateFlow()));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        const string scope = "writer";
        await runtime.StartWorkflowAsync(RaceTenant, GateStart(scope, "op", count: 1), ct);
        await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting, scope);
        Guid approval = await PendingApprovalAsync(db.ConnectionString, RaceTenant, scope);
        await runtime.DecideTenantApprovalAsync(
            RaceTenant, approval, Guid.NewGuid(), "approver", approved: true, new HashSet<string>(StringComparer.Ordinal) { "acct.approve" }, ct);
        await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting, scope);

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using var holderScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync(ct);
        await using var hold = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant=$1 AND scope=$2 FOR NO KEY UPDATE", holder, tx);
        PgParamBuilder.For(hold.Parameters)
            .Text(RaceTenant)
            .Text(scope);
        await Assert.That(await hold.ExecuteScalarAsync(ct)).IsEqualTo(1);

        var input = new ServerWorkflowSignalRequest
        {
            SignalName = "go",
            DeduplicationId = "one",
            Payload = new { count = 5, tags = Array.Empty<int>() },
        };
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
        {
            var canceled = SendAsync(cancel.Token);
            await WaitForWriterAsync(canceled);
            await cancel.CancelAsync();
            await canceled;
        });
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant=$1", RaceTenant)).IsEqualTo(0L);

        var pending = SendAsync(ct);
        await WaitForWriterAsync(pending);
        await FencedCommit.CommitOnceAsync(tx, ct);
        var first = await pending;
        var replay = await SendAsync(ct);
        await Assert.That(replay.RunId).IsEqualTo(first.RunId);
        await Assert.That(replay.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(replay)).IsEqualTo(6);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant=$1", RaceTenant)).IsEqualTo(1L);

        Task<ServerWorkflowSnapshot> SendAsync(CancellationToken token) =>
            runtime.SignalWorkflowAsync(RaceTenant, "gate-flow", 1, scope, input, token).AsTask();

        async Task WaitForWriterAsync(Task request)
        {
            await using var blocked = source.CreateCommand("""
                SELECT EXISTS (
                    SELECT FROM pg_stat_activity WHERE datname=current_database()
                    AND query LIKE '%apply_wait_inputs_v1%' AND $1=ANY(pg_blocking_pids(pid)))
                """);
            PgParamBuilder.For(blocked.Parameters).Int(holder.ProcessID);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => request.IsCompleted || await blocked.ExecuteScalarAsync(token) is true,
                TimeSpan.FromSeconds(30),
                ct);
        }
    }

    /// <summary>
    /// A signal for a run whose row another session holds for longer than the short tries of the server waits for the row.
    /// The first signal is stored and applied, and a copy of it that also met the held row gets the same receipt. Before,
    /// each of them got 409 "Send it again" after about 50 ms, so copies of an accepted signal failed under load.
    /// </summary>
    [Test]
    public async Task ASignalWaitsForARunThatAnotherSessionHoldsAndItsCopyGetsTheSameReceipt()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(GateFlow()));
        using var http = RaceClient(server.BaseUri);
        using var started = await http.PostAsync("/bifrost/v1/workflows:start", WireJson(GateStart("held", "op-held", count: 1)));
        await Assert.That(started.StatusCode).IsEqualTo(HttpStatusCode.Created);
        await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting, "held");
        Guid approval = await PendingApprovalAsync(db.ConnectionString, RaceTenant, "held");
        using var decided = await http.PostAsync(
            $"/bifrost/v1/approvals/{approval:D}/decisions",
            WireJson(new ApprovalDecisionRequestV1 { DecisionId = "6c5f2e4a-3d4f-4a71-8c1d-2e3f4a5b6c7d", Outcome = ApprovalOutcomeV1.Approved }));
        await Assert.That(decided.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await WaitForRaceRunAsync(runtime, static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting, "held");
        string signal = JsonSerializer.Serialize(new { workflowName = "gate-flow", workflowVersion = 1, scope = "held", signalName = "go", deduplicationId = "sig-held", payload = new { count = 5, tags = Array.Empty<int>() } });

        async Task<RaceAnswer> SendAsync()
        {
            using var answer = await http.PostAsync("/bifrost/v1/workflows:signal", RawJson(signal));
            return new RaceAnswer("same", (int)answer.StatusCode, await answer.Content.ReadAsStringAsync());
        }

        Task<RaceAnswer[]> sent;
        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var holder = holderScope.Connection;
            await using var transaction = await holder.BeginTransactionAsync();
            await using (var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'held' FOR NO KEY UPDATE", holder, transaction))
            {
                await hold.ExecuteScalarAsync();
            }

            sent = Task.WhenAll(SendAsync(), SendAsync());
            await using var observerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var observer = observerScope.Connection;
            await using var waiting = new NpgsqlCommand(
                """
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0 AND query LIKE '%apply_wait_inputs_v1%'
                """,
                observer);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => sent.IsCompleted || (long)(await waiting.ExecuteScalarAsync(token))! >= 2L,
                TimeSpan.FromSeconds(30));
            await transaction.RollbackAsync();
        }

        var answers = await sent;
        await Assert.That(answers.Select(static answer => answer.Status)).IsEquivalentTo([200, 200])
            .Because(string.Join("\n", answers.Select(static answer => answer.Text)));
        await Assert.That(answers.Select(ReceiptOfSignal).Distinct(StringComparer.Ordinal).Count()).IsEqualTo(1);
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(RaceTenant, "gate-flow", 1, "held", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(((JsonElement)finished.State.Payload!).GetProperty("count").GetInt32()).IsEqualTo(6);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", RaceTenant)).IsEqualTo(1L);
    }

    /// <summary>
    /// Checks one race. Each identical request that carries the content of the winner must succeed with the same receipt
    /// as the others of that content, and each request with other content must get 409. There must be at least one
    /// conflict, because both contents ran.
    /// </summary>
    private static List<string> RaceProblems(
        IReadOnlyList<RaceAnswer> answers, string winner, Func<RaceAnswer, bool> succeeded, Func<RaceAnswer, string> receipt)
    {
        var problems = new List<string>();
        var winners = answers.Where(answer => answer.Content == winner).ToList();
        var losers = answers.Where(answer => answer.Content != winner).ToList();
        problems.AddRange(winners.Where(answer => !succeeded(answer)).Select(answer => $"a request with the winning content got {answer.Status}: {answer.Text}"));
        if (winners.Count > 0 && winners.All(succeeded) && winners.Select(receipt).Distinct(StringComparer.Ordinal).Count() != 1)
        {
            problems.Add("the requests with the winning content got different receipts: " + string.Join(" | ", winners.Select(receipt)));
        }

        problems.AddRange(losers.Where(static answer => answer.Status != 409).Select(answer => $"a changed request got {answer.Status}, not 409: {answer.Text}"));
        if (losers.Count == 0)
        {
            problems.Add("no changed request ran");
        }

        return problems;
    }

    private static string ReceiptOfStart(RaceAnswer answer)
    {
        var node = JsonNode.Parse(answer.Text)!;
        return $"{node["runId"]}/{node["generation"]}";
    }

    private static string ReceiptOfDecision(RaceAnswer answer)
    {
        var node = JsonNode.Parse(answer.Text)!.AsObject();
        node.Remove("disposition");
        return node.ToJsonString();
    }

    private static string ReceiptOfSignal(RaceAnswer answer)
    {
        var node = JsonNode.Parse(answer.Text)!;
        return $"{node["runId"]}/{node["generation"]}";
    }

    /// <summary>
    /// Sends <see cref="IdenticalCopies"/> copies of <paramref name="same"/> and one <paramref name="changed"/> at once:
    /// each request waits on one gate, which opens for all of them at once.
    /// </summary>
    private static async Task<IReadOnlyList<RaceAnswer>> RaceAsync(HttpClient http, string route, string same, string changed)
    {
        using var gate = new SemaphoreSlim(0);
        var requests = Enumerable.Repeat(("same", same), IdenticalCopies).Append(("changed", changed))
            .Select(async request =>
            {
                await gate.WaitAsync();
                using var answer = await http.PostAsync(route, RawJson(request.Item2));
                return new RaceAnswer(request.Item1, (int)answer.StatusCode, await answer.Content.ReadAsStringAsync());
            })
            .ToList();
        gate.Release(requests.Count);
        return await Task.WhenAll(requests);
    }

    /// <summary>
    /// The broken control: a start that inserts its row unless the scope has one, and then answers every request with
    /// the stored row, whatever its operation key. It runs the same race on a scratch table of the private database.
    /// </summary>
    private static async Task<(IReadOnlyList<RaceAnswer> Answers, string Winner)> BrokenStartRaceAsync(string connectionString)
    {
        await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString))
        {
            var connection = connectionScope.Connection;
            await using var create = new NpgsqlCommand("CREATE TABLE broken_start (scope text PRIMARY KEY, operation_key text NOT NULL, run_id uuid NOT NULL)", connection);
            await create.ExecuteNonQueryAsync();
        }

        using var gate = new SemaphoreSlim(0);
        var requests = Enumerable.Repeat("same", IdenticalCopies).Append("changed")
            .Select(async content =>
            {
                await gate.WaitAsync();
                await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
                var connection = connectionScope.Connection;
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO broken_start VALUES ('race', $1, gen_random_uuid()) ON CONFLICT (scope) DO NOTHING", connection);
                PgParamBuilder.For(insert.Parameters).Text("op-" + content);
                await insert.ExecuteNonQueryAsync();
                await using var read = new NpgsqlCommand("SELECT run_id::text FROM broken_start WHERE scope = 'race'", connection);
                string runId = (string)(await read.ExecuteScalarAsync())!;
                return new RaceAnswer(content, 201, JsonSerializer.Serialize(new { runId, generation = 1 }));
            })
            .ToList();
        gate.Release(requests.Count);
        var answers = await Task.WhenAll(requests);
        string? stored = await ScalarAsync(connectionString, "SELECT operation_key FROM broken_start WHERE scope = 'race' AND $1 <> ''", "unused");
        return (answers, stored == "op-same" ? "same" : "changed");
    }

    private static async Task<ServerWorkflowSnapshot> WaitForRaceRunAsync(ServerWorkflowRuntime runtime, Func<ServerWorkflowSnapshot, bool> reached, string scope = "race")
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            if (await runtime.QueryWorkflowStateAsync(RaceTenant, "gate-flow", 1, scope, timeout.Token) is { } run && reached(run))
            {
                return run;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
        }
    }

    private static async Task<string?> ScalarAsync(string connectionString, string sql, string tenant = RaceTenant)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(read.Parameters).Text(tenant);
        return await read.ExecuteScalarAsync() as string;
    }

    private static HttpClient RaceClient(Uri baseUri)
    {
        var http = CreateHttp2Client(baseUri, RaceTenant);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{RaceTenant}|racer-1|acct.approve");
        return http;
    }

    private static ServerWorkflowStartRequest GateStart(string scope, string operationKey, int count) => new()
    {
        WorkflowName = "gate-flow",
        WorkflowVersion = 1,
        Scope = scope,
        OperationKey = operationKey,
        InitialState = MakeEnvelope(PortableSchema, 1, JsonSerializer.SerializeToElement(new { count, tags = Array.Empty<int>() })),
    };

    private static ByteArrayContent WireJson<T>(T value) => JsonContent(value);

    private static StringContent RawJson(string json) => new(json, Encoding.UTF8, "application/json");

    /// <summary>An approval and then a signal wait, with no job: the server plans every step in process.</summary>
    private static string GateFlow() =>
        $$$$"""
        {"key":{"name":"gate-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"gate","steps":[
         {"kind":"Approval","key":"gate","approvalGrant":"acct.approve","routes":[
           {"kind":"Approved","label":"approved","target":"wait"},{"kind":"Rejected","label":"rejected","target":"finish"}]},
         {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
           {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{Field()}}}}},
           {"kind":"Signaled","label":"signaled","target":"finish","expression":{{{{SetCount(Add(Field("count"), "{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"count\"]}"))}}}}}]},
         {"kind":"End","key":"finish"}]}
        """;

    private sealed record RaceAnswer(string Content, int Status, string Text);
}
