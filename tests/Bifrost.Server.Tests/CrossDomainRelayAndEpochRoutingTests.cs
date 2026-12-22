// =============================================================================
// <copyright file="CrossDomainRelayAndEpochRoutingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using Bifrost.Schema;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed class CrossDomainRelayAndEpochRoutingTests
{
    [Test]
    public async Task Http2CrossDomainRelayDeduplicatesAndBucketEpochMiddlewareFencesStaleWriters(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbSource = $"bifrost_srvs_{Guid.NewGuid():N}"[..31];
        string dbTarget = $"bifrost_srvt_{Guid.NewGuid():N}"[..31];
        await CreateDatabaseAsync(baseConn, dbSource, ct);
        await CreateDatabaseAsync(baseConn, dbTarget, ct);

        var dsSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbSource }.ConnectionString);
        var dsTarget = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbTarget }.ConnectionString);

        WebApplication? appA = null;
        WebApplication? appB = null;
        try
        {
            foreach (NpgsqlDataSource ds in new[] { dsSource, dsTarget })
            {
                await using var conn = await ds.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await tx.CommitAsync(ct);
            }

            await CrossDomainRelayAndEpochRouting.InitializeBucketAsync(dsSource, "bucket-http-1", "cell-a", ct);

            appB = await StartServerAsync(dsTarget, dsSource, "cell-b", null, ct);
            Uri uriB = new(appB.Urls.First());

            var endpoints = new Dictionary<string, string>(StringComparer.Ordinal) { ["cell-b"] = uriB.ToString() };
            appA = await StartServerAsync(dsSource, dsSource, "cell-a", endpoints, ct);
            Uri uriA = new(appA.Urls.First());

            using var handler = new SocketsHttpHandler { AllowAutoRedirect = false };
            using var http = new HttpClient(handler);
            var relay = new CrossDomainHttpRelayClient(http);

            Guid runId = Guid.CreateVersion7();
            Guid visitId = Guid.CreateVersion7();
            const string contractDigest = "sha256:http2.contract.v1";
            const string reqJson = """{"item":"widget"}""";
            const string repJson = """{"ok":true}""";

            CrossDomainInvocationHttpRequest inv = await CrossDomainRelayAndEpochRouting.BeginCrossDomainInvocationAsync(
                dsSource, "domain-a", "domain-b", runId, visitId, 1, contractDigest, reqJson, ct);

            (HttpStatusCode s1, CrossDomainInvocationHttpResponse b1) = await relay.RelayInvocationAsync(uriB, inv, ct: ct);
            (HttpStatusCode s2, CrossDomainInvocationHttpResponse b2) = await relay.RelayInvocationAsync(uriB, inv, ct: ct);
            await Assert.That(s1).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(s2).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(b1.Status).IsEqualTo((short)1);
            await Assert.That(b2.Status).IsEqualTo((short)2);
            await Assert.That(b2.TargetRunId).IsEqualTo(b1.TargetRunId);

            (HttpStatusCode sConf, CrossDomainInvocationHttpResponse bConf) = await relay.RelayInvocationAsync(
                uriB,
                inv with { RequestFingerprintBase64 = CrossDomainRelayAndEpochRouting.ComputeFingerprintBase64("""{"item":"tampered"}""") },
                ct: ct);
            await Assert.That(sConf).IsEqualTo(HttpStatusCode.Conflict);
            await Assert.That(bConf.Status).IsEqualTo((short)3);

            CrossDomainReplyHttpRequest reply = await CrossDomainRelayAndEpochRouting.CompleteCrossDomainInvocationAsync(
                dsTarget, inv.InvocationId, repJson, ct);

            (HttpStatusCode r1, CrossDomainReplyHttpResponse rb1) = await relay.RelayReplyAsync(uriA, reply, ct: ct);
            (HttpStatusCode r2, CrossDomainReplyHttpResponse rb2) = await relay.RelayReplyAsync(uriA, reply, ct: ct);
            (HttpStatusCode rConf, _) = await relay.RelayReplyAsync(
                uriA,
                reply with { ReplyFingerprintBase64 = CrossDomainRelayAndEpochRouting.ComputeFingerprintBase64("""{"ok":false}""") },
                ct: ct);
            await Assert.That(r1).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(rb1.Status).IsEqualTo((short)1);
            await Assert.That(r2).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(rb2.Status).IsEqualTo((short)2);
            await Assert.That(rConf).IsEqualTo(HttpStatusCode.Conflict);

            using (var reqOk = new HttpRequestMessage(HttpMethod.Get, new Uri(uriA, "/bucket-probe")))
            {
                reqOk.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                reqOk.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(reqOk, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            }

            await CrossDomainRelayAndEpochRouting.ExecuteBucketMoveAsync(dsSource, dsTarget, "bucket-http-1", "cell-a", "cell-b", 1, ct);

            using (var staleOnA = new HttpRequestMessage(HttpMethod.Get, new Uri(uriA, "/bucket-probe")))
            {
                staleOnA.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                staleOnA.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(staleOnA, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.TemporaryRedirect);
                await Assert.That(resp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentEpochHeader).Single()).IsEqualTo("2");
                await Assert.That(resp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentOwnerHeader).Single()).IsEqualTo("cell-b");
            }

            using (var staleOnB = new HttpRequestMessage(HttpMethod.Get, new Uri(uriB, "/bucket-probe")))
            {
                staleOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                staleOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(staleOnB, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            }

            using (var freshOnB = new HttpRequestMessage(HttpMethod.Get, new Uri(uriB, "/bucket-probe")))
            {
                freshOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                freshOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "2");
                using HttpResponseMessage resp = await http.SendAsync(freshOnB, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            }
        }
        finally
        {
            if (appA is not null)
            {
                await appA.DisposeAsync();
            }

            if (appB is not null)
            {
                await appB.DisposeAsync();
            }

            await dsSource.DisposeAsync();
            await dsTarget.DisposeAsync();
            await DropDatabaseAsync(baseConn, dbSource);
            await DropDatabaseAsync(baseConn, dbTarget);
        }
    }

    private static async Task<WebApplication> StartServerAsync(
        NpgsqlDataSource workflowDb,
        NpgsqlDataSource controlDb,
        string localCellId,
        IReadOnlyDictionary<string, string>? cellEndpoints,
        CancellationToken ct)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
        });
        WebApplication app = builder.Build();
        app.UseBucketEpochRouting(controlDb, localCellId, cellEndpoints);
        app.MapCrossDomainRelayEndpoints(workflowDb);
        app.MapGet("/bucket-probe", () => Results.Ok(new { cell = localCellId }));
        await app.StartAsync(ct);
        return app;
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var admin = new NpgsqlConnection(baseConn);
        await admin.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var admin = new NpgsqlConnection(baseConn);
        await admin.OpenAsync();
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        term.Parameters.AddWithValue(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
