using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Builders;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static readonly JobHandle<int, int> Invoice = new(new("archive-operator", "invoice", 1), "number", "number");

    private static void AddNativeInvoice(IServiceCollection services)
    {
        var service = Service.Create(Invoice.Key.Service);
        var number = new Schema<int>(Invoice.InputSchema);
        var job = service.Job(Invoice.Key.Job, 1, number, number).In(service.Pool("invoices")).Handler("invoice.run");
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var serializers = new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() };
        services.AddSingleton<IJobStartPolicy, InvoiceAccess>();
        services.AddBifrost(compiled, serializers).UseLocalExecution()
            .Bind(Invoice, (_, value, _, _) => ValueTask.FromResult(value));
        services.AddBifrostHttpJob(compiled.Dispatcher, job.Key, (JsonTypeInfo<int>)serializers.GetTypeInfo(typeof(int)), (_, _) => true)
            .AddBifrostLocalWorkManagement<InvoiceAccess>();
    }

    private static async Task CheckNativeAndArchiveAsync(HttpClient http, BifrostClient client, RetainedBifrostWork archived)
    {
        var jobs = client.Jobs(new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() });
        var accepted = (JobStartResult<int>.Accepted)await jobs.StartJobAsync(Invoice, 7, "new-invoice");
        var id = accepted.Ticket.WorkId;
        var status = (await client.Inspection.FindStatusByWorkIdAsync(Invoice.Key, id)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(status.State).IsEqualTo(JobStateV1.Pending);
        var stop = client.Operations.Stops;
        var decision = Guid.NewGuid();
        var target = new WorkDecisionTarget { Job = Invoice.Key, WorkId = id, DecisionId = decision };
        var recorded = await stop.RequestStopAsync(target, status.Revision, "operator cancelled");
        await Assert.That(recorded.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(await stop.RequestStopAsync(target, status.Revision, "operator cancelled")).IsEqualTo(recorded);
        await Assert.That(((await client.GetStatusAsync(Invoice.Key, id)) ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(JobStateV1.Cancelled);
        var rerun = client.Operations.Reruns;
        var replayId = Guid.NewGuid();
        var action = new JobEffectFreeRerunRequestV1(1, "original attempt was cancelled before execution");
        var replacement = await rerun.IssueAsync(new EffectFreeRerunTarget { Job = Invoice.Key, WorkId = id, DecisionId = replayId }, action);
        await Assert.That(replacement.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);
        await Assert.That((await rerun.IssueAsync(new EffectFreeRerunTarget { Job = Invoice.Key, WorkId = id, DecisionId = replayId }, action)).Receipt).IsEqualTo(replacement.Receipt);
        await Assert.That((await rerun.IssueAsync(new EffectFreeRerunTarget { Job = Invoice.Key, WorkId = id, DecisionId = replayId }, action with { Reason = "changed reason" })).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Conflict);

        var archivedAction = Guid.NewGuid();
        await Assert.That((await rerun.IssueAsync(new EffectFreeRerunTarget { Job = Invoice.Key, WorkId = archived.WorkId, DecisionId = archivedAction }, action)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);
        await Assert.That((await rerun.IssueAsync(new EffectFreeRerunTarget { Job = Invoice.Key, WorkId = archived.WorkId, DecisionId = archivedAction }, action)).Receipt).IsNull();
        var historical = (await client.Inspection.ReadArchivedHistoryAsync("tenant-test", archived)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(historical.RerunUnavailableReason).Contains("verified native work receipt");
        await Assert.That(await client.Inspection.ReadArchivedActionAsync("tenant-test", archived, archivedAction)).IsNull();
        await Assert.That(await client.Inspection.FindStatusByWorkIdAsync(Invoice.Key, archived.WorkId)).IsNull();
        await Assert.That(await client.Inspection.ReadArchivedHistoryAsync("tenant-test", archived with { WorkId = id })).IsNull();

        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-tenant-fixture");
        await Assert.That(await client.Inspection.FindStatusByWorkIdAsync(Invoice.Key, id)).IsNull();
        await Assert.That(await client.Inspection.ReadArchivedHistoryAsync("tenant-other", archived)).IsNull();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
    }

    private sealed class InvoiceAccess : IJobStartPolicy, ILocalWorkManagementAccess
    {
        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
            CancellationToken cancellationToken) => ValueTask.FromResult(Visible(principal, job) ? JobStartAccess.Allowed : JobStartAccess.Concealed);

        public bool Allows(RemoteJobPrincipal principal, JobKeyV1 job, string pool, LocalManagementOperation operation,
            string? scope, LocalWorkSnapshot? work) => pool == "invoices" && Visible(principal, job);

        private static bool Visible(RemoteJobPrincipal principal, JobKeyV1 job) =>
            principal == new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" } && job == Invoice.Key;
    }
}
