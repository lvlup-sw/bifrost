// =============================================================================
// <copyright file="ServiceDeclarationTests.PortableLocalRun.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

[JsonSerializable(typeof(int))]
internal sealed partial class PortableLocalRunJsonContext : JsonSerializerContext;

/// <summary>
/// The differential test of a lowered workflow on the local runner (PR 2, DR-6). One C# catalog opts in with
/// <c>Portable = true</c>. Its workflow has a step, a loop, a dispatch with an operation key and a retry, a branch and an
/// approval. The workflow runs once through the generated C# bindings and once as the lowered format 4 document, and both
/// runs give the same terminal outcome, state and operation keys.
/// </summary>
public sealed partial class ServiceDeclarationTests
{
    private const string PortableLocalRunService = """
        #nullable enable
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using Routes = Bifrost.Services.Routes;

        namespace Domain
        {
            public sealed record Tally(string Id, int Count, int Rounds, string Note, DateTimeOffset Due);

            [Workflow("tally", 1, "tally.state")]
            public sealed class Counting : Routes.WorkflowDefinition<Tally>
            {
                public override void Define(WorkflowRoute<Tally> flow)
                {
                    flow.StartWith(Start).Then(Repeat);
                    flow.From(Repeat).Iterate(Body).ExitTo(Send);
                    flow.From(Body).Then(Repeat);
                    flow.From(Send)
                        .IfFailed(Failed)
                        .IfCancelled(null)
                        .IfSuperseded(null)
                        .IfReviewRequired(null)
                        .Then(Decide);
                    flow.From(Decide).When("big", Rules.Big, Ask).Otherwise(Small);
                    flow.From(Ask).IfRejectedOrTimedOut(Failed).Then(Approved);
                    flow.From(Approved).Complete();
                    flow.From(Small).Complete();
                }

                [Node("start")]
                public Step<Tally> Start { get; } = new() { Run = Rules.Begin };

                [Node("repeat")]
                public Loop<Tally> Repeat { get; } = new() { While = Rules.More, MaxIterations = 5 };

                [Node("body")]
                public Step<Tally> Body { get; } = new() { Run = Rules.Add };

                [Node("send")]
                public Dispatch<Tally, int, int> Send { get; } = new()
                {
                    Job = Tallies.Bump,
                    Request = Rules.Request,
                    OperationKey = Rules.Operation,
                    AdmissionDeadline = Rules.Deadline,
                    OnSuccess = Rules.Apply,
                    OnFailure = Rules.Fail,
                    Retry = new(3, TimeSpan.Zero),
                };

                [Node("decide")]
                public Branch Decide { get; } = new();

                [Node("ask")]
                public Approval Ask { get; } = new() { RequiredGrant = "tally.approve" };

                [Node("approved")]
                public Step<Tally> Approved { get; } = new() { Run = Rules.MarkApproved };

                [Node("small")]
                public Step<Tally> Small { get; } = new() { Run = Rules.MarkSmall };

                [Node("failed")]
                public End<Tally> Failed { get; } = new();
            }

            public static class Rules
            {
                [Binding("tally.begin")]
                public static Tally Begin(Tally s) => s with { Note = "start" };

                [Binding("tally.more")]
                public static bool More(Tally s) => s.Rounds < 3;

                [Binding("tally.add")]
                public static Tally Add(Tally s) => s with { Rounds = checked(s.Rounds + 1), Count = checked(s.Count + 2) };

                [Binding("tally.request")]
                public static int Request(Tally s) => s.Count;

                [Binding("tally.operation")]
                public static OperationKey Operation(Tally s) => new OperationKey($"tally-{s.Id}-{s.Count}");

                [Binding("tally.deadline")]
                public static DateTimeOffset Deadline(Tally s) => s.Due;

                [Binding("tally.apply")]
                public static Tally Apply(Tally s, int result) => s with { Count = checked(s.Count + result) };

                [Binding("tally.fail")]
                public static Tally Fail(Tally s, DispatchFailure failure) => s with { Note = failure.Code };

                [Binding("tally.big")]
                public static bool Big(Tally s) => s.Count > 20;

                [Binding("tally.approved")]
                public static Tally MarkApproved(Tally s) => s with { Note = "approved" };

                [Binding("tally.small")]
                public static Tally MarkSmall(Tally s) => s with { Note = "small" };
            }
        }

        [Service("tally", Portable = true), IncludesWorkflow(typeof(Domain.Counting))]
        public static partial class Tallies
        {
            public static Pool Work { get; } = new("work");

            public static Job<int, int> Bump { get; } = new("bump", 1)
            {
                InputSchema = "bump.request",
                ResultSchema = "bump.result",
                Pool = Work,
                Recovery = JobRecovery.Idempotent,
                HandlerKey = "bump",
            };
        }
        """;

    /// <summary>
    /// A workflow with a step, a loop, a dispatch with an operation key and a retry, a branch and an approval runs on the
    /// local runner through its generated C# bindings and as its lowered format 4 document, with equal terminal outcome,
    /// state and operation keys. Each initial state takes another path: the large one goes through the approval, the small
    /// one through the other branch. The first attempt of each job fails, so the retry key is part of the comparison.
    /// </summary>
    /// <param name="initial">The initial state.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [Arguments("""{"id":"a","count":1,"rounds":0,"note":"","due":"9000-01-01T00:00:00.000Z"}""")]
    [Arguments("""{"id":"b","count":-30,"rounds":1,"note":"","due":"9000-01-01T00:00:00.000Z"}""")]
    public async Task ALoweredWorkflowRunsOnTheLocalRunnerAsItsCSharpBindingsDo(string initial)
    {
        var entry = LowerFixture(new PortableFixture("tally", [], Source: PortableLocalRunService));
        await Assert.That(entry.Reasons).IsEmpty();
        var compiled = ServiceCompiler.CompileJson(entry.Document!);
        await Assert.That(compiled.Diagnostics).IsEmpty();
        var portable = compiled.Service!;

        var legacyRun = await RunLocallyAsync(entry.Legacy!, entry.Adapter!, initial);
        var portableRun = await RunLocallyAsync(portable, new PortableFunctions(portable), initial);

        await Assert.That(portable.Graph.FormatVersion).IsEqualTo(4);
        await Assert.That(portable.Coordinator.Bindings).IsEmpty();
        await Assert.That(entry.Legacy!.Graph.FormatVersion).IsNotEqualTo(4);
        await Assert.That(portableRun.Outcome).IsEqualTo(legacyRun.Outcome);
        await Assert.That(portableRun.State).IsEqualTo(legacyRun.State);
        await Assert.That(portableRun.Operations).IsEquivalentTo(legacyRun.Operations);
        await Assert.That(legacyRun.Operations.Length).IsEqualTo(2);
        await Assert.That(legacyRun.Operations[1]).IsEqualTo(legacyRun.Operations[0] + ":attempt-2");
    }

    /// <summary>The result of one local run: the outcome, the canonical state and the operation key of each job attempt in order.</summary>
    private sealed record LocalRun(EdgeKind Outcome, string State, string[] Operations);

    /// <summary>
    /// Runs the workflow <c>tally</c> on the local runner with a dispatcher and a worker of the service that runs. A format 4
    /// program binds each role with the digest of its own manifest. The first attempt of each operation fails.
    /// </summary>
    private static async Task<LocalRun> RunLocallyAsync(CompiledService service, IContinuationBindings bindings, string initial)
    {
        var typed = new TypedJob<int, int>(new VersionedKey("bump", 1), new Schema<int>("bump.request"), new Schema<int>("bump.result"));
        var operations = new ConcurrentQueue<string>();
        var worker = new WorkerBindings(service.Worker, service.Worker.Header.GraphDigest).Bind(typed, "bump", (context, input, _) =>
        {
            operations.Enqueue(context.Operation.Value);
            return context.Operation.Value.Contains(":attempt-", StringComparison.Ordinal)
                ? ValueTask.FromResult(checked(input * 2))
                : ValueTask.FromException<int>(new InvalidOperationException("The first attempt fails."));
        });
        var jobs = new LocalWorkflowJobs().Bind(typed, PortableLocalRunJsonContext.Default.Int32, PortableLocalRunJsonContext.Default.Int32);
        await using var dispatcher = new LocalDispatcher(
            service.Dispatcher,
            worker.Build(),
            service.Dispatcher.Header.GraphDigest,
            new Dictionary<string, LocalPoolLimits> { ["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });
        var runner = new LocalWorkflowRunner(
            service,
            bindings,
            dispatcher,
            jobs,
            approvalHandler: (_, _) => ValueTask.FromResult(LocalApprovalDecision.Approved));
        using var state = JsonDocument.Parse(initial);
        var result = await runner.RunJsonAsync(
            new VersionedKey("tally", 1),
            new LocalWorkflowScope { Tenant = "tenant", Scope = "tally" },
            state.RootElement);
        return new LocalRun(result.Outcome, PortableDifferential.Canonical(result.State), [.. operations]);
    }
}
