using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The two ways out of review on the embedded host (DR-5, task 5.11): a run in review moves to a fixed program with a new
/// generation, and a child in review is abandoned and releases its parent in the same commit.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private const string ReviewWorkflow = "review-flow";
    private const long MaxCount = 9007199254740991;

    /// <summary>
    /// The host stops while a run of a format 4 program rests in review: the success reducer of its job overflows. A
    /// fresh host that holds the fixed program migrates the run with the run migration of that program, and the run
    /// runs its job again under the new generation and succeeds with the state that the migration and the job give.
    /// </summary>
    /// <remarks>
    /// Controls: on the fresh host the run is still in review, so the hold survived the stop. A migration without the
    /// grant, to a program that the host does not hold, and with a generation that is not the one of the run each change
    /// nothing. The repeat of the applied migration returns its first result (U-17).
    /// </remarks>
    [Test]
    [RecoveryCase("OperatorHold", CountHost.Embedded)]
    public async Task AFreshEmbeddedHostMigratesARunThatItsStoppedHostLeftInReview()
    {
        string schema = "krm" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var v1 = ReviewProgram(fixedReducer: false, migrateFrom: null);
        var v2 = ReviewProgram(fixedReducer: true, migrateFrom: v1.Digest);
        await Assert.That(v1.Digest).IsNotEqualTo(v2.Digest);
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<JsonElement>("kernel-review", ReviewWorkflow, 1, PortableStateSchema);
        var grants = new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.ReviewResolutionGrant };
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        WorkflowRunIdentity run;

        static string DescribeResult(DurableReviewResolution result) =>
            result.Match(static _ => "resolved", static refusal => refusal.Kind.ToString());

        try
        {
            await using (var first = await PinnedProgramHostAsync(v1, schema, retained: null))
            {
                var client = new DurableWorkflowClient(first.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
                run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, Parse("""{"count":5}"""), "review")));
                await WaitForKernelRunStatusAsync(source, first.Documents.Options.DatabaseSchemaName, tenant, run.Scope, "ReviewRequired", timeout.Token);
            }

            await using var fresh = await PinnedProgramHostAsync(v2, schema, retained: null);
            string documents = fresh.Documents.Options.DatabaseSchemaName;
            string before = await ReviewFactsAsync(source, tenant, run.Scope);
            await Assert.That(before).IsEqualTo($"ReviewRequired/{run.Generation}/{v1.Digest}/5/0");

            var refusals = new[]
            {
                await fresh.Coordinator.MigrateReviewedRunAsync(run, new DurableRunMigrationRequest("ops", new HashSet<string>(StringComparer.Ordinal), v2.Digest)),
                await fresh.Coordinator.MigrateReviewedRunAsync(run, new DurableRunMigrationRequest("ops", grants, new string('a', 64))),
                await fresh.Coordinator.MigrateReviewedRunAsync(run with { Generation = run.Generation + 1 }, new DurableRunMigrationRequest("ops", grants, v2.Digest)),
            };
            await Assert.That(string.Join(',', refusals.Select(DescribeResult)))
                .IsEqualTo("Forbidden,NotFound,Superseded");
            await Assert.That(await ReviewFactsAsync(source, tenant, run.Scope)).IsEqualTo(before);

            var migrated = await fresh.Coordinator.MigrateReviewedRunAsync(run, new DurableRunMigrationRequest("ops", grants, v2.Digest, "the reducer is fixed"));
            var resolved = migrated.Match(static value => value, refusal => throw new InvalidOperationException(refusal.Reason));
            await Assert.That(resolved.Generation).IsEqualTo(run.Generation + 1);
            await Assert.That(resolved.TargetStep).IsEqualTo("work");
            await WaitForKernelRunStatusAsync(source, documents, tenant, run.Scope, "Succeeded", timeout.Token);
            await Assert.That(await ReviewFactsAsync(source, tenant, run.Scope)).IsEqualTo($"Succeeded/{run.Generation + 1}/{v2.Digest}/210/1");

            var repeated = await fresh.Coordinator.MigrateReviewedRunAsync(run, new DurableRunMigrationRequest("ops", grants, v2.Digest, "the reducer is fixed"));
            await Assert.That(repeated.Match(static value => $"{value.Replayed}/{value.Generation}/{value.TargetStep}", static refusal => refusal.Kind.ToString()))
                .IsEqualTo($"True/{run.Generation + 1}/work");

            var mismatchedTarget = await fresh.Coordinator.MigrateReviewedRunAsync(run, new DurableRunMigrationRequest("ops", grants, v1.Digest, "different target"));
            await Assert.That(mismatchedTarget.Match(static _ => "resolved", static refusal => refusal.Kind.ToString()))
                .IsEqualTo("Superseded");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A child whose first position fails its decision rests in review while its parent waits at the subworkflow. The
    /// abandon of the child cancels it under a new generation and settles the link of its parent in the same commit, so
    /// the parent leaves the wait. An abandon without the grant changes nothing.
    /// </summary>
    [Test]
    public async Task AbandoningAChildInReviewReleasesItsParent()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var parent = await bench.StartAsync("df-resting", 1, ct);
        string child = await WaitForChildScopeAsync(bench, "df-resting-child", ct);
        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, child, "ReviewRequired", ct);
        var (_, identity) = await bench.WaitHostAsync("df-resting-child", child, ct);
        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();
        string link = $"SELECT COALESCE(l.terminal_outcome, 'open') FROM bifrost_server.workflow_child_link AS l WHERE l.parent_tenant = $1 AND l.child_scope = '{child}'";

        var forbidden = await coordinator.AbandonReviewedRunAsync(identity, new DurableRunAbandonRequest("ops", new HashSet<string>(StringComparer.Ordinal), "no fix"), ct);
        await Assert.That(forbidden.Match(static _ => "resolved", static refusal => refusal.Kind.ToString())).IsEqualTo("Forbidden");
        await Assert.That(await bench.TextAsync(link, ct)).IsEqualTo("open");

        var grants = new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.ReviewResolutionGrant };
        var abandoned = await coordinator.AbandonReviewedRunAsync(identity, new DurableRunAbandonRequest("ops", grants, "no fix"), ct);
        var resolved = abandoned.Match(static value => value, refusal => throw new InvalidOperationException(refusal.Reason));
        await Assert.That(resolved.ParentReleased).IsTrue();
        await Assert.That(resolved.Generation).IsEqualTo(identity.Generation + 1);
        await Assert.That(await ReadRunStatusAsync(bench.Source, bench.Tenant, child, ct)).IsEqualTo("Cancelled");
        await Assert.That(await bench.TextAsync(link, ct)).IsEqualTo("Cancelled");
        await Assert.That(await bench.TextAsync(
            $"SELECT actor || '/' || reason FROM bifrost_server.workflow_operator_event WHERE tenant = $1 AND scope = '{child}' AND action = 'abandon'", ct))
            .IsEqualTo("ops/no fix");

        var replayedAbandon = await coordinator.AbandonReviewedRunAsync(identity, new DurableRunAbandonRequest("ops", grants, "no fix"), ct);
        var replayedResolved = replayedAbandon.Match(static value => value, refusal => throw new InvalidOperationException(refusal.Reason));
        await Assert.That(replayedResolved.Replayed).IsTrue();
        await Assert.That(replayedResolved.ParentReleased).IsTrue();

        string parentScope = parent.Receipt.Scope;
        string parentStatus = await bench.WaitForTextAsync(
            "parent exit from Waiting after child abandonment",
            $"SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = '{parentScope}'",
            static status => status is not null and not "Waiting",
            ct);
        await Assert.That(parentStatus).IsNotEqualTo("Waiting");
    }

    /// <summary>
    /// A fork arm whose dispatch fails its success reducer rests in review while its parent waits at the join. The abandon
    /// of the arm cancels it under a new generation and settles its place in the barrier of the parent in the same
    /// commit, so the parent leaves the wait. An abandon without the grant changes nothing.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when the abandon of an arm names the child link of the scope (as for a child) and not
    /// the arm of the barrier, it releases no parent, and the parent stays Waiting.
    /// </remarks>
    [Test]
    public async Task AbandoningAForkArmInReviewReleasesItsParent()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var parent = await bench.StartAsync("df-review-arm", 1, ct);
        string parentScope = parent.Receipt.Scope;
        string arm = await bench.WaitForTextAsync(
            "fork arm entering ReviewRequired",
            $"SELECT scope FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope LIKE '{parentScope}%' AND scope <> '{parentScope}' AND status = 'ReviewRequired'",
            static scope => !string.IsNullOrEmpty(scope),
            ct);

        await Assert.That(EmbeddedWorkflowKernelStore.TryParseForkArmScope(arm, out _, out _, out _)).IsTrue();
        string workflow = (await bench.TextAsync($"SELECT workflow_name FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = '{arm}'", ct))!;
        var (_, identity) = await bench.WaitHostAsync(workflow, arm, ct);
        var coordinator = bench.Services.GetRequiredService<DurableCoordinator>();

        var forbidden = await coordinator.AbandonReviewedRunAsync(identity, new DurableRunAbandonRequest("ops", new HashSet<string>(StringComparer.Ordinal), "no fix"), ct);
        await Assert.That(forbidden.Match(static _ => "resolved", static refusal => refusal.Kind.ToString())).IsEqualTo("Forbidden");
        await Assert.That(await ReadRunStatusAsync(bench.Source, bench.Tenant, parentScope, ct)).IsEqualTo("Waiting");

        var grants = new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.ReviewResolutionGrant };
        var abandoned = await coordinator.AbandonReviewedRunAsync(identity, new DurableRunAbandonRequest("ops", grants, "no fix"), ct);
        var resolved = abandoned.Match(static value => value, refusal => throw new InvalidOperationException(refusal.Reason));
        await Assert.That(resolved.ParentReleased).IsTrue();
        await Assert.That(resolved.Generation).IsEqualTo(identity.Generation + 1);
        await Assert.That(await ReadRunStatusAsync(bench.Source, bench.Tenant, arm, ct)).IsEqualTo("Cancelled");

        string parentStatus = await bench.WaitForTextAsync(
            "parent exit from Waiting after fork arm abandonment",
            $"SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = '{parentScope}'",
            static status => status is not null and not "Waiting",
            ct);
        await Assert.That(parentStatus).IsNotEqualTo("Waiting");
    }

    /// <summary>Gives the status, generation, digest, count and number of migrate events of a run.</summary>
    private static async Task<string> ReviewFactsAsync(NpgsqlDataSource source, string tenant, string scope)
    {
        await using var command = source.CreateCommand(
            """
            SELECT wr.status || '/' || wr.generation || '/' || wr.graph_digest || '/' || (NULLIF(c.state_envelope, '')::jsonb->>'count')
                || '/' || (SELECT count(*) FROM bifrost_server.workflow_operator_event AS e
                           WHERE e.tenant = wr.tenant AND e.scope = wr.scope AND e.action = 'migrate')
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
            WHERE wr.tenant = $1 AND wr.scope = $2
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>
    /// A format 4 program with one workflow, <c>review-flow</c>, whose job doubles the count of the state. The success
    /// reducer of the broken program adds the largest integer of the schema, so it overflows and the run goes to review.
    /// The fixed program takes the result, and it declares a run migration from the broken program: the count grows by
    /// 100 and the run continues at the job.
    /// </summary>
    private static CompiledService ReviewProgram(bool fixedReducer, string? migrateFrom)
    {
        static JsonObject Pinned(string id, JsonObject shape)
        {
            CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(shape.ToJsonString()), out var canonical, out _);
            return new JsonObject { ["id"] = id, ["digest"] = CanonicalGraphJson.ComputeDigest(canonical), ["shape"] = shape };
        }

        static JsonObject Count() => new() { ["type"] = "integer", ["minimum"] = 0, ["maximum"] = MaxCount };

        static JsonObject Read(string input, params string[] path) => new()
        {
            ["kind"] = "field",
            ["input"] = input,
            ["path"] = new JsonArray([.. path.Select(static member => (JsonNode)member)]),
        };

        static JsonObject SetCount(JsonObject value) => new()
        {
            ["kind"] = "update",
            ["target"] = Read("state"),
            ["set"] = new JsonArray(new JsonObject { ["path"] = new JsonArray("count"), ["value"] = value }),
        };

        static JsonObject Plus(JsonObject left, long right) => new()
        {
            ["kind"] = "binary",
            ["op"] = "add",
            ["left"] = left,
            ["right"] = new JsonObject { ["kind"] = "literal", ["value"] = new JsonObject { ["type"] = "integer", ["value"] = right } },
        };

        static JsonObject Keep(string kind, string label, string? target)
        {
            var route = new JsonObject { ["kind"] = kind, ["label"] = label, ["expression"] = Read("state") };
            if (target is not null)
            {
                route["target"] = target;
            }

            return route;
        }

        var workflow = new JsonObject
        {
            ["key"] = new JsonObject { ["name"] = ReviewWorkflow, ["version"] = 1 },
            ["stateSchema"] = PortableStateSchema,
            ["entry"] = "work",
            ["steps"] = new JsonArray(
                new JsonObject
                {
                    ["kind"] = "Dispatch",
                    ["key"] = "work",
                    ["dispatch"] = new JsonObject
                    {
                        ["job"] = new JsonObject { ["name"] = "execute", ["version"] = 1 },
                        ["request"] = Read("state", "count"),
                        ["deadline"] = new JsonObject
                        {
                            ["kind"] = "literal",
                            ["value"] = new JsonObject { ["type"] = "instant", ["value"] = "2100-01-01T00:00:00.000Z" },
                        },
                    },
                    ["routes"] = new JsonArray(
                        Keep("Failure", "failure", "finish"),
                        Keep("Cancelled", "cancelled", "finish"),
                        Keep("Superseded", "superseded", "finish"),
                        Keep("ReviewRequired", "review", null),
                        new JsonObject
                        {
                            ["kind"] = "Success",
                            ["label"] = "success",
                            ["target"] = "finish",
                            ["expression"] = SetCount(fixedReducer ? Read("result") : Plus(Read("result"), MaxCount)),
                        }),
                },
                new JsonObject { ["kind"] = "End", ["key"] = "finish" }),
        };
        if (migrateFrom is not null)
        {
            workflow["migrations"] = new JsonArray(new JsonObject
            {
                ["source"] = new JsonObject
                {
                    ["graphDigest"] = migrateFrom,
                    ["workflow"] = new JsonObject { ["name"] = ReviewWorkflow, ["version"] = 1 },
                },
                ["target"] = "work",
                ["state"] = SetCount(Plus(Read("state", "count"), 100)),
            });
        }

        var document = new JsonObject
        {
            ["serviceKey"] = "kernel-review",
            ["formatVersion"] = 4,
            ["schemas"] = new JsonArray(
                Pinned(Schema, Count()),
                Pinned(PortableStateSchema, new JsonObject
                {
                    ["type"] = "object",
                    ["properties"] = new JsonObject { ["count"] = Count() },
                    ["required"] = new JsonArray("count"),
                    ["closed"] = true,
                })),
            ["pools"] = new JsonArray(new JsonObject
            {
                ["key"] = "logical",
                ["ordering"] = "TenantRotation",
                ["capacity"] = 8,
                ["perTenantConcurrency"] = 2,
                ["minimumCapacity"] = 1,
                ["maximumCapacity"] = 8,
            }),
            ["jobs"] = new JsonArray(new JsonObject
            {
                ["key"] = new JsonObject { ["name"] = "execute", ["version"] = 1 },
                ["pool"] = "logical",
                ["inputSchema"] = Schema,
                ["resultSchema"] = Schema,
                ["recovery"] = "Idempotent",
                ["receiptRetention"] = "PT86400S",
                ["handler"] = "durable.execute",
            }),
            ["workflows"] = new JsonArray(workflow),
            ["schedules"] = new JsonArray(),
            ["requiredCapabilities"] = new JsonArray(),
            ["roleContracts"] = new JsonArray(),
            ["imports"] = new JsonArray(),
        };
        var compilation = ServiceCompiler.CompileJson(document.ToJsonString());
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics.Select(d => $"{d.Code} {d.Path}: {d.Message}")));
    }
}
