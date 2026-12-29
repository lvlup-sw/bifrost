using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The embedded host runs a format 4 program (task 3.11): the plan of a pinned format 4 activation uses the compiled
/// functions of its program, the one-pass input check runs at ingestion, and a signal payload that fits neither the
/// pinned schema nor an adapter is refused at delivery, or discarded with a receipt when it was buffered.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private const string PortableStateSchema = "portable.order";

    /// <summary>
    /// A format 4 program waits for a signal. A start state with a repeated member name is refused before any write. A
    /// payload that does not fit the pinned schema is refused at delivery and nothing is stored. A buffered payload that
    /// does not fit is discarded by the sweep of the pool with its row kept as the receipt. The run keeps waiting after
    /// both, and a payload that fits is consumed by the evaluator and ends the run with the state that the expression gives.
    /// </summary>
    /// <remarks>
    /// The run goes through the whole durable path of a format 4 program: the start check, the signal expression, the
    /// request and deadline of the dispatch, the in-process job and the success expression. Broken controls, run by hand
    /// and recorded in the report of task 3.11: when the resolver gives no compiled functions, the plan has the captured
    /// bindings and the assertion on the bindings fails. When the host consumes a buffered signal without the check, the
    /// buffered signal is never discarded and the wait for the receipt times out.
    /// </remarks>
    [Test]
    public async Task AFormat4ProgramRefusesOrDiscardsASignalPayloadThatDoesNotFitAndTheRunKeepsWaiting()
    {
        string schema = "kpf" + Guid.NewGuid().ToString("N")[..16];
        string tenant = Guid.NewGuid().ToString("N");
        var compiled = PortableSignalService();
        await Assert.That(compiled.Graph.FormatVersion).IsEqualTo(4);
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(30));
        var refusedStart = new WorkflowRunIdentity(tenant, "refused-" + Guid.NewGuid().ToString("N"), 1, new("portable-signal", 1), compiled.Digest);
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        var handle = new WorkflowHandle<JsonElement>("kernel-portable", "portable-signal", 1, PortableStateSchema);

        try
        {
            await using var host = await PinnedProgramHostAsync(compiled, schema, retained: null);
            var catalog = host.Services.GetRequiredService<WorkflowActivationCatalog>();
            var plan = DurableActivationExecutionCache.ResolveCurrent(catalog, catalog.Current, refusedStart, inputs, null, null);
            await Assert.That(plan.Bindings is PortableFunctions).IsTrue();

            await Assert.That(async () => await host.Coordinator.StartAsync(refusedStart, Parse("""{"count":1,"count":2}"""), inputs))
                .Throws<InvalidOperationException>();
            await Assert.That(await host.ReadRunOrKernelAsync(refusedStart)).IsNull();

            var client = new DurableWorkflowClient(host.Coordinator, new WaitProtocolStartPolicy(), principal, JsonSerializerOptions.Web);
            var run = IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(handle, Parse("""{"count":5}"""), "portable")));
            await Assert.That((await host.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait");

            var bad = new WorkflowSignal { Name = "sig.go", PayloadSchema = PortableStateSchema, DeliveryKey = "bad-1" };
            var refusal = await Assert.That(async () => await host.Coordinator.DeliverSignalAsync(run, bad, Parse("""{"other":1}"""), "caller"))
                .Throws<InvalidOperationException>();
            await Assert.That(refusal!.Message).Contains("does not fit the schema");
            await Assert.That(await SignalRowsAsync(tenant)).IsEqualTo(string.Empty);
            await Assert.That((await host.ReadRunOrKernelAsync(run))!.NextNode).IsEqualTo("wait");

            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            var kernel = new WaitProtocolKernel(source, host.Documents.Options.DatabaseSchemaName, host.PhysicalPool);
            var stored = (await kernel.ApplyWaitInputsAsync(
                [
                    WorkflowKernel.WaitInput.Signal(
                        WorkflowKernel.RunKey.From(run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope),
                        WorkflowKernel.SignalDeliveryId.From("old-1"),
                        "sig.go",
                        """{"other":2}""",
                        WorkflowKernel.SignalFingerprint.From(CanonicalJsonDigest.ComputeHex(Parse("""{"other":2}"""))),
                        payloadSchema: PortableStateSchema,
                        actor: "caller",
                        expectedGeneration: null).StoreRequest(),
                ],
                new WorkflowKernel.WaitInputBatchOptions { Pool = host.PhysicalPool, WaitForLock = true },
                CancellationToken.None))[0];
            await Assert.That(stored.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Buffered);

            var kernelService = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await kernelService.SweepPoolAsync(host.PhysicalPool, reclaimExpired: true, CancellationToken.None, checkTimedHorizon: true);
            await host.WaitForAsync("the sweep discards the buffered signal", async () =>
                await SignalRowsAsync(tenant) == "old-1=true/1" ? Guid.Empty : null);
            var waiting = (await host.ReadRunOrKernelAsync(run))!;
            await Assert.That(waiting.NextNode).IsEqualTo("wait");
            await Assert.That(waiting.TerminalOutcome).IsNull();
            await Assert.That(waiting.State.GetProperty("count").GetInt32()).IsEqualTo(5);

            var good = new WorkflowSignal { Name = "sig.go", PayloadSchema = PortableStateSchema, DeliveryKey = "good-1" };
            var delivered = await host.Coordinator.DeliverSignalAsync(run, good, Parse("""{"count":9}"""), "caller");
            await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            await Assert.That(delivered.NextIntent?.Node).IsEqualTo("work");
            await Assert.That(Encoding.UTF8.GetString([.. delivered.NextIntent!.InputBytes])).IsEqualTo("14");
            await host.WaitForAsync("the run ends with the result of the job", async () =>
                (await host.ReadRunOrKernelAsync(run))?.TerminalOutcome == EdgeKind.Success ? Guid.Empty : null);
            var finished = (await host.ReadRunOrKernelAsync(run))!;
            await Assert.That(finished.State.GetProperty("count").GetInt32()).IsEqualTo(28);
            await Assert.That(await SignalRowsAsync(tenant)).IsEqualTo("good-1=true/0,old-1=true/1");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>Gives each signal row of a tenant as <c>delivery=consumed/disposition</c>, in delivery order.</summary>
    private static async Task<string> SignalRowsAsync(string tenant)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var command = source.CreateCommand("""
            SELECT COALESCE(string_agg(deduplication_id || '=' || consumed || '/' || disposition, ',' ORDER BY deduplication_id), '')
            FROM bifrost_server.workflow_signal WHERE tenant = $1
            """);
        PgParamBuilder.For(command.Parameters).Text(tenant);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static JsonElement Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    /// <summary>
    /// A format 4 program: <c>portable-signal</c> waits for <c>sig.go</c>, and the expression of the signal adds the count
    /// of the payload to the count of the state. The job exists for the host roles and is not dispatched.
    /// </summary>
    private static CompiledService PortableSignalService()
    {
        static JsonObject Pinned(string id, JsonObject shape)
        {
            CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(shape.ToJsonString()), out var canonical, out _);
            return new JsonObject { ["id"] = id, ["digest"] = CanonicalGraphJson.ComputeDigest(canonical), ["shape"] = shape };
        }

        static JsonObject Count() => new() { ["type"] = "integer", ["minimum"] = 0, ["maximum"] = 9007199254740991 };

        static JsonObject Read(string input, string member) => new()
        {
            ["kind"] = "field",
            ["input"] = input,
            ["path"] = new JsonArray(member),
        };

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

        var document = new JsonObject
        {
            ["serviceKey"] = "kernel-portable",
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
                ["key"] = new JsonObject { ["name"] = "portable-signal", ["version"] = 1 },
                ["stateSchema"] = PortableStateSchema,
                ["entry"] = "wait",
                ["steps"] = new JsonArray(
                    new JsonObject
                    {
                        ["kind"] = "Signal",
                        ["key"] = "wait",
                        ["timeout"] = "PT3600S",
                        ["signal"] = new JsonObject { ["signalName"] = "sig.go", ["payloadSchema"] = PortableStateSchema },
                        ["routes"] = new JsonArray(
                            new JsonObject
                            {
                                ["kind"] = "TimedOut",
                                ["label"] = "timed-out",
                                ["target"] = "finish",
                                ["expression"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray() },
                            },
                            new JsonObject
                        {
                            ["kind"] = "Signaled",
                            ["label"] = "signaled",
                            ["target"] = "work",
                            ["expression"] = new JsonObject
                            {
                                ["kind"] = "update",
                                ["target"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray() },
                                ["set"] = new JsonArray(new JsonObject
                                {
                                    ["path"] = new JsonArray("count"),
                                    ["value"] = new JsonObject
                                    {
                                        ["kind"] = "binary",
                                        ["op"] = "add",
                                        ["left"] = Read("state", "count"),
                                        ["right"] = Read("payload", "count"),
                                    },
                                }),
                            },
                        }),
                    },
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
                            ["expression"] = new JsonObject
                            {
                                ["kind"] = "update",
                                ["target"] = new JsonObject { ["kind"] = "field", ["input"] = "state", ["path"] = new JsonArray() },
                                ["set"] = new JsonArray(new JsonObject
                                {
                                    ["path"] = new JsonArray("count"),
                                    ["value"] = new JsonObject { ["kind"] = "field", ["input"] = "result", ["path"] = new JsonArray() },
                                }),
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
        var compilation = ServiceCompiler.CompileJson(document.ToJsonString());
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics.Select(d => $"{d.Code} {d.Path}: {d.Message}")));
    }
}
