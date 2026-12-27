using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text.Encodings.Web;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RemoteStatusReadsOnlyAnAuthorizedRetainedAdmissionOverHttp()
    {
        var authority = new ScopedStatusAccess();
        await using var fixture = await Fixture.StartAsync(remoteAccess: authority);
        var run = fixture.NewRun();
        authority.Scope = run.Scope;
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var intent = (await fixture.StageDispatchAsync(run, Json(27), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        var request = ToWire(intent);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, StatusAuthentication>("fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote);
        builder.Services.AddSingleton(fixture.RemoteStatus);
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(request.Job, request.InputSchema, FixtureFairnessJson.Default.Int32,
                (principal, operation) => principal.ActorId != "receipt-only" || operation == JobHttpOperation.Lookup);
        await using var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);

        using var http = Client("producer");
        var client = new BifrostClient(http);
        await Assert.That(await client.FindStatusAsync(request)).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();

        var receipt = await client.SubmitAsync(request);
        await ExpectAsync(JobStateV1.Pending, 0);
        var work = Guid.ParseExact(receipt.WorkId, "N");
        var lease = (await fixture.ClaimAsync(run.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        await ExpectAsync(JobStateV1.Running, 0);
        await fixture.ExecuteEffectFixtureSqlAsync("""
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second'
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3
            """, run.Tenant, work, lease.LeaseId);
        await ExpectAsync(JobStateV1.Pending, 0);

        var replacement = (await fixture.ClaimAsync(run.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        await ExpectAsync(JobStateV1.Running, 0);
        var review = await fixture.Writer.CompleteAsync(intent.Address, work, replacement.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "operator confirmation required"));
        await Assert.That(review.Status).IsEqualTo(OutcomeStatus.Applied);
        await ExpectAsync(JobStateV1.ReviewRequired, 1);

        var approval = await fixture.Writer.DecideAsync(intent.Address, work,
            new(Guid.NewGuid(), 1, "operator", "reviewed", new(AllocationOutcomeKind.Succeeded)), new(Schema, Json(28)));
        await Assert.That(approval.Status).IsEqualTo(OutcomeStatus.Applied);
        await ExpectAsync(JobStateV1.Succeeded, 2);

        await Assert.That(await client.FindStatusAsync(request with { OperationKey = "different-operation" })).IsNull();
        await Assert.That(await client.FindStatusAsync(request with { Generation = request.Generation + 1 })).IsNull();
        await Assert.That(await client.FindStatusAsync(request with { Input = Json(28) })).IsNull();

        using var unknownActor = Client("untrusted");
        await Assert.That(await new BifrostClient(unknownActor).FindStatusAsync(request)).IsNull();
        using var receiptOnly = Client("receipt-only");
        await Assert.That(await new BifrostClient(receiptOnly).FindStatusAsync(request)).IsNull();
        using var otherTenant = Client("other-tenant");
        var denied = await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(otherTenant).FindStatusAsync(request));
        await Assert.That(denied!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That(await new BifrostClient(otherTenant).FindStatusAsync(request with { TenantId = "other-tenant" })).IsNull();

        var otherScope = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(10), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(otherScope.Address))).Receipt).IsNotNull();
        await Assert.That(await client.FindStatusAsync(ToWire(otherScope))).IsNull();
        await ExpectAsync(JobStateV1.Succeeded, 2);

        HttpClient Client(string label) => new()
        {
            BaseAddress = new(app.Urls.Single()),
            DefaultRequestHeaders = { Authorization = new AuthenticationHeaderValue("Bearer", label) },
        };

        async Task ExpectAsync(JobStateV1 expected, long revision)
        {
            var status = await client.FindStatusAsync(request);
            await Assert.That((status ?? throw new InvalidOperationException("Expected non-null value.")).Receipt).IsEqualTo(receipt);
            await Assert.That(status.State).IsEqualTo(expected);
            await Assert.That(status.Revision).IsEqualTo(revision);
        }
    }

    private sealed class ScopedStatusAccess : IRemoteWorkflowVisitAccess
    {
        internal string? Scope { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken ct) =>
            ValueTask.FromResult(principal.ActorId == "producer" && principal.TenantId == intent.Run.Tenant && intent.Run.Scope == this.Scope);
    }

    private sealed class StatusAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var label = this.Request.Headers.Authorization.ToString();
            if (label is not ("Bearer producer" or "Bearer untrusted" or "Bearer receipt-only" or "Bearer other-tenant"))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var claims = new[]
            {
                new Claim(JobHttpClaimsResolver.TenantClaim, label == "Bearer other-tenant" ? "other-tenant" : "tenant-test"),
                new Claim(ClaimTypes.NameIdentifier, label == "Bearer other-tenant" ? "producer" : label["Bearer ".Length..]),
            };
            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, this.Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, this.Scheme.Name)));
        }
    }
}
