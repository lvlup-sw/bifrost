// =============================================================================
// <copyright file="WorkflowCoordinatorTests.PortableBudget.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The budget of one transition of a format 4 program on the embedded host (task 3.6): a decision over the node limit
/// gives ReviewRequired after one execution of the handler, and an input that does not fit its schema is refused at
/// ingestion.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// The success expression of the one job of the program evaluates more nodes than the limit of a transition. The job
    /// runs once, the decision fails with the limit fault of the budget, and the run ends ReviewRequired with its lease
    /// given back, so a fresh sweep runs the job no second time. A start state that does not fit the pinned schema is
    /// refused before any write.
    /// </summary>
    /// <remarks>
    /// Publication refuses this program, so the test builds it past the cost check, as a host meets a program that was
    /// stored under other limits. Broken control, run by hand: when the host plans the continuation without the review
    /// fallback, the decision throws, the lease is left to expire, and the wait for ReviewRequired times out.
    /// </remarks>
    [Test]
    public async Task AFormat4TransitionOverTheNodeLimitEndsReviewRequiredAfterOneHandlerExecution()
    {
        string schema = "kpb" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        string json = OverLimitDocument().ToJsonString();
        var refused = ServiceCompiler.CompileJson(json);
        await Assert.That(refused.IsSuccess).IsFalse();
        var compiled = EmitPastTheCostCheck(json);
        await Assert.That(compiled.Graph.FormatVersion).IsEqualTo(4);
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<JsonElement>("kernel-portable-budget", "over-limit", 1, PortableStateSchema);
        int executions = 0;

        try
        {
            await using var host = await Fixture.StartAsync(
                service: compiled,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                customBindings: WaitProtocolBinding,
                inProcessWorker: (value, _, _) =>
                {
                    Interlocked.Increment(ref executions);
                    return ValueTask.FromResult(value * 2);
                });
            var client = new DurableWorkflowClient(host.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);

            var unfit = new WorkflowRunIdentity(tenant, "unfit-" + Guid.NewGuid().ToString("N"), 1, new("over-limit", 1), compiled.Digest);
            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(30));
            await Assert.That(async () => await host.Coordinator.StartAsync(unfit, Parse("""{"count":2,"other":1}"""), inputs))
                .Throws<InvalidOperationException>();
            await Assert.That(async () => await host.Coordinator.StartAsync(unfit, Parse("""{"count":-1}"""), inputs))
                .Throws<InvalidOperationException>();
            await Assert.That(await host.ReadRunOrKernelAsync(unfit)).IsNull();

            var run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, Parse("""{"count":3}"""), "budget")));
            await host.WaitForAsync("the run ends ReviewRequired after its decision fails", async () =>
                await KernelRunStatusAsync(tenant, run.Scope) == "ReviewRequired" ? Guid.Empty : null);
            await Assert.That(Volatile.Read(ref executions)).IsEqualTo(1);

            var kernelService = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await kernelService.SweepPoolAsync(host.PhysicalPool, reclaimExpired: true, CancellationToken.None, checkTimedHorizon: true);
            await Assert.That(await KernelRunStatusAsync(tenant, run.Scope)).IsEqualTo("ReviewRequired");
            await Assert.That(await KernelRunLeaseAsync(tenant, run.Scope)).IsNull();
            await Assert.That(Volatile.Read(ref executions)).IsEqualTo(1);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    private static async Task<string?> KernelRunStatusAsync(string tenant, string scope)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var command = source.CreateCommand("SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        return (string?)await command.ExecuteScalarAsync();
    }

    private static async Task<object?> KernelRunLeaseAsync(string tenant, string scope)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var command = source.CreateCommand("SELECT lease_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        return await command.ExecuteScalarAsync() is Guid lease ? lease : null;
    }

    /// <summary>
    /// Builds the compiled service of a format 4 declaration with the private emitter of the compiler, after the reader
    /// and before the cost check, which refuses it.
    /// </summary>
    private static CompiledService EmitPastTheCostCheck(string json)
    {
        var graph = ServiceCompiler.ReadPortableJson(json, out var fault) ?? throw new InvalidOperationException(fault?.Message);
        string canonical = graph.PortableSource!;
        string digest = CanonicalGraphJson.ComputeDigest(Encoding.UTF8.GetBytes(canonical));
        var emit = typeof(ServiceCompiler).GetMethod("Emit", BindingFlags.NonPublic | BindingFlags.Static)!;
        var resolved = (IDictionary)Activator.CreateInstance(emit.GetParameters()[3].ParameterType)!;
        return (CompiledService)emit.Invoke(null, [graph, digest, canonical, resolved])!;
    }

    /// <summary>
    /// A format 4 program with one dispatch at its entry. The success expression sets the count to a sum of 2^14 reads of
    /// the result, a tree of 32,767 nodes, which is more than the 16,384 nodes that one transition may evaluate.
    /// </summary>
    private static JsonObject OverLimitDocument()
    {
        static JsonObject Pinned(string id, JsonObject shape)
        {
            CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(shape.ToJsonString()), out var canonical, out _);
            return new JsonObject { ["id"] = id, ["digest"] = CanonicalGraphJson.ComputeDigest(canonical), ["shape"] = shape };
        }

        static JsonObject Count() => new() { ["type"] = "integer", ["minimum"] = 0, ["maximum"] = 9007199254740991 };

        static JsonObject Sum(int depth) => depth == 0
            ? new JsonObject { ["kind"] = "field", ["input"] = "result", ["path"] = new JsonArray() }
            : new JsonObject { ["kind"] = "binary", ["op"] = "add", ["left"] = Sum(depth - 1), ["right"] = Sum(depth - 1) };

        static JsonObject Keep(string kind, string label, string? target)
        {
            var route = new JsonObject
            {
                ["kind"] = kind,
                ["label"] = label,
                ["expression"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray() },
            };
            if (target is not null)
            {
                route["target"] = target;
            }

            return route;
        }

        return new JsonObject
        {
            ["serviceKey"] = "kernel-portable-budget",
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
            ["workflows"] = new JsonArray(new JsonObject
            {
                ["key"] = new JsonObject { ["name"] = "over-limit", ["version"] = 1 },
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
                            ["request"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray("count") },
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
                                ["expression"] = new JsonObject
                                {
                                    ["kind"] = "update",
                                    ["target"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray() },
                                    ["set"] = new JsonArray(new JsonObject { ["path"] = new JsonArray("count"), ["value"] = Sum(14) }),
                                },
                            }),
                    },
                    new JsonObject { ["kind"] = "End", ["key"] = "finish" }),
            }),
            ["schedules"] = new JsonArray(),
            ["requiredCapabilities"] = new JsonArray(),
            ["roleContracts"] = new JsonArray(),
            ["imports"] = new JsonArray(),
        };
    }
}
