// =============================================================================
// <copyright file="PaymentUnionPersistenceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Npgsql;

namespace Bifrost.Durable.Net11.Tests;

public sealed record Net11PaymentAuthorization(string AuthorizationId);

public sealed record Net11PaymentDecline(string Reason);

public sealed record Net11PaymentReview(string ReviewId);

[JsonConverter(typeof(Net11PaymentConverter))]
#if NET11_0_OR_GREATER
public union Net11Payment(Net11PaymentAuthorization, Net11PaymentDecline, Net11PaymentReview);
#else
public readonly record struct Net11Payment(object Value);
#endif

public sealed class Net11PaymentConverter() : WorkflowUnionConverter<Net11Payment>(
    static payment => payment.Value,
    Define("authorized", "payment.authorized.v1", Net11PaymentJson.Default.Net11PaymentAuthorization,
        static value => new Net11Payment(value), static value => !string.IsNullOrWhiteSpace(value.AuthorizationId)),
    Define("declined", "payment.declined.v1", Net11PaymentJson.Default.Net11PaymentDecline,
        static value => new Net11Payment(value), static value => !string.IsNullOrWhiteSpace(value.Reason)),
    Define("requires-review", "payment.requires-review.v1", Net11PaymentJson.Default.Net11PaymentReview,
        static value => new Net11Payment(value), static value => !string.IsNullOrWhiteSpace(value.ReviewId)));

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    RespectRequiredConstructorParameters = true,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(Net11PaymentAuthorization))]
[JsonSerializable(typeof(Net11PaymentDecline))]
[JsonSerializable(typeof(Net11PaymentReview))]
[JsonSerializable(typeof(Net11Payment))]
[JsonSerializable(typeof(Net11PaymentOrder))]
[JsonSerializable(typeof(int))]
internal sealed partial class Net11PaymentJson : JsonSerializerContext;

public sealed record Net11PaymentOrder(int Id, DateTimeOffset Deadline, Net11Payment Decision, string Status);

[Service("net11-parity")]
[IncludesWorkflow<Net11PaymentWorkflow>]
public static partial class Net11PaymentService
{
    public static Pool Billing { get; } = new("billing");

    public static Job<int, Net11Payment> Charge { get; } = new("charge", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "payment.decision.v1",
        Pool = Billing,
        HandlerKey = "charge",
    };
}

[Workflow("pay", 1, "order.v1")]
public sealed class Net11PaymentWorkflow : Workflow<Net11PaymentOrder>
{
    public enum Destination
    {
        Accept,
        Decline,
        Review,
    }

    public override WorkflowPlan<Net11PaymentOrder> Flow =>
    [
        Dispatch(
            Net11PaymentService.Charge,
            static s => s.Id,
            static s => s.Deadline,
            static (s, payment) => s with { Decision = payment },
            onFailure: static (s, _) => s with { Status = "failed" },
            onCancelled: static (s, _) => s with { Status = "cancelled" },
            onSuperseded: static (s, _) => s with { Status = "superseded" },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        Branch("decision", Choose,
        [
            When(Destination.Accept, "authorized", [Step("approve", static s => s with { Status = "approved" }), Finish("paid")]),
            When(Destination.Decline, "declined", [Step("refuse", static s => s with { Status = "declined" }), Finish("refused")]),
            When(Destination.Review, "requires-review", [Step("refer", static s => s with { Status = "manual" }), Finish("manual")]),
        ]),
    ];

    private static Destination Choose(Net11PaymentOrder order) =>
#if NET11_0_OR_GREATER
        order.Decision switch
#else
        order.Decision.Value switch
#endif
        {
            Net11PaymentAuthorization => Destination.Accept,
            Net11PaymentDecline => Destination.Decline,
            Net11PaymentReview => Destination.Review,
            _ => (Destination)(-1),
        };
}

/// <summary>
/// Isolated .NET 11 / C# 15 union persistence and local/PostgreSQL parity tests extracted from
/// <c>Bifrost.Durable.Tests</c> so CI validates <c>net11.0</c> union semantics without recompiling
/// the full durable suite (U-24).
/// </summary>
public sealed class PaymentUnionPersistenceTests
{
    private const string TemplateKey = "net11-payment-union-v1";

    [Test]
    public async Task LocalRunnerMatchesFixtureVectorsAcrossAllUnionCases()
    {
        var vectors = ReadValidFixtureDecisions();
        var graph = Net11PaymentService.CompiledService;
        var job = new TypedJob<int, Net11Payment>(new VersionedKey("charge", 1), new("durable.value"), new("payment.decision.v1"));
        var worker = new WorkerBindings(graph.Worker, graph.Digest)
            .Bind(job, "charge", (_, orderId, _) => ValueTask.FromResult(vectors[orderId - 1]))
            .Build();
        await using var dispatcher = new LocalDispatcher(
            graph.Dispatcher,
            worker,
            graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });

        var jobs = new LocalWorkflowJobs();
        var runner = new LocalWorkflowRunner(
            graph,
            new Net11PaymentServiceContinuationBindings(JsonSerializerOptions.Web),
            dispatcher,
            jobs.Bind(job, Net11PaymentJson.Default.Int32, Net11PaymentJson.Default.Net11Payment));

        var expectedStatuses = new (int Id, string Status)[]
        {
            (1, "approved"),
            (2, "declined"),
            (3, "manual"),
        };

        foreach (var (id, expectedStatus) in expectedStatuses)
        {
            var initial = new Net11PaymentOrder(id, DateTimeOffset.UtcNow.AddMinutes(5), new(new Net11PaymentReview("pending")), "open");
            var outcome = await runner.RunAsync(
                new("pay", 1),
                new LocalWorkflowScope { Tenant = "tenant-net11", Scope = $"local-{id}" },
                initial,
                Net11PaymentJson.Default.Net11PaymentOrder);
            await Assert.That(outcome.State.Status).IsEqualTo(expectedStatus);
            await Assert.That(outcome.State.Decision.Value).IsEqualTo(vectors[id - 1].Value);
        }
    }

    [Before(Class)]
    public static async Task WarmPostgresTemplateAsync()
    {
        var baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConnection))
        {
            return;
        }

        await using var leased = await PostgresTestTemplateDatabase.LeaseFromTemplateAsync(
            baseConnection,
            TemplateKey,
            "bifrost_n11",
            InitializeWorkflowTemplateAsync);
    }

    [Test]
    public async Task PostgresCheckpointStorageRoundTripsAllUnionCases()
    {
        var baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConnection))
        {
            Skip.Test("Set BIFROST_ALLOCATION_TEST_CONN to run PostgreSQL C# 15 payment union persistence tests.");
            return;
        }

        var vectors = ReadValidFixtureDecisions();
        await using var leased = await PostgresTestTemplateDatabase.LeaseFromTemplateAsync(
            baseConnection,
            TemplateKey,
            "bifrost_n11",
            InitializeWorkflowTemplateAsync);

        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(leased.ConnectionString);
        for (int i = 0; i < vectors.Length; i++)
        {
            var runId = Guid.NewGuid();
            var order = new Net11PaymentOrder(i + 1, DateTimeOffset.UnixEpoch.AddHours(i + 1), vectors[i], "settled");
            string payload = JsonSerializer.Serialize(order, Net11PaymentJson.Default.Net11PaymentOrder);

            await using (var insertCheckpoint = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations)
                VALUES ($1, 1, 1, 'done', 'ef', $2::jsonb, '{}'::jsonb);
                """,
                scope.Connection))
            {
                PgParamBuilder.For(insertCheckpoint.Parameters)
                    .Uuid(runId)
                    .Text(payload);
                await insertCheckpoint.ExecuteNonQueryAsync();
            }

            await using var read = new NpgsqlCommand(
                "SELECT state_envelope::text FROM bifrost_server.workflow_checkpoint WHERE run_id = $1 AND revision = 1",
                scope.Connection);
            PgParamBuilder.For(read.Parameters).Uuid(runId);
            string stored = (string)(await read.ExecuteScalarAsync() ?? throw new InvalidOperationException("Checkpoint not persisted."));
            var roundTripped = JsonSerializer.Deserialize(stored, Net11PaymentJson.Default.Net11PaymentOrder)
                ?? throw new InvalidOperationException("Checkpoint could not be deserialized.");
            await Assert.That(roundTripped.Id).IsEqualTo(order.Id);
            await Assert.That(roundTripped.Decision.Value).IsEqualTo(vectors[i].Value);
        }
    }

    private static async Task InitializeWorkflowTemplateAsync(string conn, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(conn, ct);
        foreach (var store in (string[])["allocator", "effects", "workflow"])
        {
            await using var tx = await scope.Connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, ct);
            await Bifrost.Schema.SchemaMigrator.ApplyAsync(store, Bifrost.Schema.SchemaMigrator.CurrentTarget(store), tx, ct);
            await FencedCommit.CommitOnceAsync(tx, ct);
        }
    }

    private static Net11Payment[] ReadValidFixtureDecisions()
    {
        var fixturePath = Path.Combine(AppContext.BaseDirectory, "payment-union.json");
        var root = JsonNode.Parse(File.ReadAllText(fixturePath))
            ?? throw new InvalidOperationException("payment-union.json could not be parsed.");
        var valid = root["valid"]?.AsArray()
            ?? throw new InvalidOperationException("payment-union.json lacks a valid array.");
        var decisions = new Net11Payment[valid.Count];
        for (var i = 0; i < valid.Count; i++)
        {
            var payload = valid[i]!.ToJsonString();
            decisions[i] = JsonSerializer.Deserialize(payload, Net11PaymentJson.Default.Net11Payment);
        }

        return decisions;
    }
}
