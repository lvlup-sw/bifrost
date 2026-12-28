using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;
using Bifrost.Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static async Task<WebApplication> StartProducerAdmissionAsync(CompiledService compiled, Fixture fixture, CancellationToken ct,
        Func<HttpContext, RequestDelegate, Task>? beforeAdmission = null, bool enablePoolSearch = true,
        RemoteJobInput? registeredInput = null)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        if (fixture.RemoteEffectReview is { } effectReview)
        {
            builder.Services.AddSingleton(effectReview);
        }

        builder.Services.AddSingleton(fixture.Remote);
        builder.Services.AddSingleton(fixture.RemoteStatus);
        builder.Services.AddSingleton(fixture.RemoteStatusByWorkId);
        builder.Services.AddSingleton(fixture.RemoteOutcomeHistory);
        builder.Services.AddSingleton(fixture.RemoteAttemptHistory);
        builder.Services.AddSingleton(fixture.RemoteAttemptHistoryV2);
        if (fixture.RemoteWaitHistory is { } waitHistory)
        {
            builder.Services.AddSingleton(waitHistory);
        }

        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission();
        if (registeredInput is null)
        {
            builder.Services.AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (principal, operation) => principal.ActorId != "submit-only" || operation == JobHttpOperation.Submit);
        }
        else
        {
            builder.Services.AddBifrostHttpJob(registeredInput, (_, _) => true);
        }

        if (fixture.TenantCounts is { } counts)
        {
            builder.Services.AddSingleton(counts);
        }

        if (fixture.WorkStop is { } stop && fixture.ActionAudit is { } audit)
        {
            builder.Services.AddSingleton(stop);
            builder.Services.AddSingleton(audit);
            builder.Services.AddSingleton(fixture.EffectFreeReruns ?? throw new InvalidOperationException("Expected non-null value."));
        }

        var scopeSearch = fixture.RemoteWorkSearch;
        var poolSearch = fixture.RemotePoolWorkSearch;
        if (scopeSearch is not null || (poolSearch is not null && enablePoolSearch))
        {
            builder.Services.AddSingleton<Microsoft.AspNetCore.DataProtection.IDataProtectionProvider>(
                new Microsoft.AspNetCore.DataProtection.EphemeralDataProtectionProvider());
        }

        if (scopeSearch is not null)
        {
            builder.Services.AddSingleton(scopeSearch);
            builder.Services.UseBifrostScopedWorkSearch();
        }

        if (poolSearch is not null)
        {
            builder.Services.AddSingleton(poolSearch);
            if (enablePoolSearch)
            {
                builder.Services.UseBifrostPoolWorkSearch();
            }
        }

        var app = builder.Build();
        if (beforeAdmission is not null)
        {
            app.Use(beforeAdmission);
        }

        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        app.MapBifrostEffectFreeReruns();
        app.MapBifrostWorkStop();
        app.MapBifrostWorkActionAudit();
        if (fixture.RemoteEffectReview is not null)
        {
            app.MapBifrostEffectReviews();
        }

        try
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static async Task<string> WaitForProducerReceiptAsync(string sqlite, CancellationToken ct)
    {
        string? found = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                if (await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM Documents", token) is not string workId)
                {
                    return false;
                }

                found = workId;
                return true;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return TestValue.Required(found);
    }

    private static async Task<object?> ReadProducerSqliteAsync(string sqlite, string sql, CancellationToken ct)
    {
        await using var connection = new SqliteConnection(sqlite);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync(ct);
    }

    private sealed class LostWorkflowStartReply() : DelegatingHandler(new SocketsHttpHandler { AllowAutoRedirect = false })
    {
        private int successfulReplies;

        internal byte[]? DroppedRequest { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var reply = await base.SendAsync(request, ct);
            if (reply.IsSuccessStatusCode && Interlocked.Increment(ref this.successfulReplies) == 1)
            {
                using (reply)
                {
                    this.DroppedRequest = await reply.Content.ReadAsByteArrayAsync(ct);
                }

                throw new HttpRequestException("The fixture dropped the committed start reply.");
            }

            return reply;
        }
    }

    private sealed class LostProducerReplies() : DelegatingHandler(new SocketsHttpHandler { AllowAutoRedirect = false })
    {
        private int calls;

        internal ConcurrentQueue<(string Path, byte[] Body)> Requests { get; } = new();

        internal ReceiptV1? DroppedReceipt { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            int call = Interlocked.Increment(ref this.calls);
            this.Requests.Enqueue(((request.RequestUri ?? throw new InvalidOperationException("Expected non-null value.")).AbsolutePath, await (request.Content ?? throw new InvalidOperationException("Expected non-null value.")).ReadAsByteArrayAsync(ct)));
            var reply = await base.SendAsync(request, ct);
            if (call is 1 or 2)
            {
                using (reply)
                {
                    await ProcessReplyAsync(ct, call, reply);
                }

                throw new HttpRequestException("The fixture dropped a committed receipt reply.");
            }

            return reply;

            async ValueTask ProcessReplyAsync(CancellationToken ct, int call, HttpResponseMessage reply)
            {
                reply.EnsureSuccessStatusCode();
                if (call == 1)
                {
                    this.DroppedReceipt = WireJson.Deserialize<ReceiptV1>(await reply.Content.ReadAsByteArrayAsync(ct));
                }
            }
        }
    }
}
