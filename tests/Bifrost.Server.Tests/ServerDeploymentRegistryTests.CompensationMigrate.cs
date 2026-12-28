// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.CompensationMigrate.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Server.Tests;

public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// The undo of the last step finishes, and the plan of the next undo fails. The review keeps the finished undo in the
    /// ledger, and a run whose rollback started cannot migrate to a repaired definition, because that would undo it again.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AnUndoRunsOnceWhenItsSuccessorCannotBePlannedAndTheRunMigrates()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string fourth = SetCount("{\"kind\":\"binary\",\"op\":\"index\",\"left\":" + Field("tags") + ",\"right\":" + Integer(3) + "}");
        string brokenUndo = "\"compensation\":{\"key\":\"undo-s0\",\"expression\":" + fourth + "}";
        string Saga(string undo) => Flow(
            "saga-flow",
            "s0",
            Dispatch("s0", "s1", "finish", Result(), undo),
            Dispatch("s1", "fail", "finish", Result(), Undo("s1")),
            Dispatch("fail", "finish", "finish", Result()));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Saga(brokenUndo));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        string source = PortableProgram(Saga(brokenUndo)).Digest;
        string migrations = ",\"migrations\":[{\"source\":{\"graphDigest\":\"" + source +
            "\",\"workflow\":{\"name\":\"saga-flow\",\"version\":1}},\"target\":\"fail\",\"state\":" + Field() + "}]}";
        var repaired = PortableProgram(Saga(Undo("s0")).TrimEnd()[..^1] + migrations);
        await PublishAsync(server.BaseUri, repaired);

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "run", count: 5));
        var reviewed = await AttachAsync(runtime, "saga-flow", "run");
        await Assert.That(UndoCalls(calls)).IsEquivalentTo(["undo-s1"]);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(1L);

        using var http = PublisherClient(server.BaseUri);
        var moved = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("run", reviewed.Generation, repaired.Digest, "saga-flow"));
        await Assert.That(moved.Status).IsEqualTo(HttpStatusCode.Conflict).Because(moved.Body);
        await Assert.That(UndoCalls(calls).Count(static call => call == "undo-s1")).IsEqualTo(1);
    }
}
