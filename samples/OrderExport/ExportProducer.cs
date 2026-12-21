using System.Text;
using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Samples.OrderExport;

internal sealed class ExportProducer : IDurableWorkflowStartPolicy
{
    private WorkflowRunIdentity? run;

    internal RemoteJobPrincipal Principal => new() { TenantId = this.Run.Tenant, ActorId = "orders-ingress" };
    internal string Delivery => LocalExportWorker.Digest(Encoding.UTF8.GetBytes(
        FormattableString.Invariant($"{this.Run.Scope}/{this.Run.Generation}")));
    private WorkflowRunIdentity Run => this.run ?? throw new InvalidOperationException("Order export needs an authorized warehouse generation.");

    internal static void Register(IServiceCollection services)
    {
        services.AddScoped<ExportProducer>();
        services.AddScoped<IDurableWorkflowStartPolicy>(s => s.GetRequiredService<ExportProducer>());
        services.AddScoped(s => s.GetRequiredService<ExportProducer>().Principal);
        services.AddDurableWorkflowStarts(ExportJson.Default.Options);
    }

    internal void AuthorizeRun(WorkflowRunIdentity requested)
    {
        if (this.run is not null || (requested.Workflow != OrderExportDefinition.Workflow && requested.Workflow != OrderExportDefinition.Preparation) || requested.Generation < 1)
        {
            throw new InvalidOperationException("Select one declared export generation per producer scope.");
        }

        this.run = requested;
    }

    public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string stateSchema, JsonElement state, string delivery, CancellationToken cancellationToken)
    {
        var prepares = workflow == OrderExportDefinition.Preparation;
        var expectedSchema = prepares ? PrepareExport.StateSchema : OrderExportDefinition.StateSchema;
        if (principal != this.Principal || service != OrderExportDefinition.Service || workflow != this.Run.Workflow ||
            stateSchema != expectedSchema || delivery != this.Delivery)
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        var export = prepares ? InitialExport(state) : state.Deserialize(ExportJson.Default.ExportState);
        if (export is not { Result: null, PendingReview: null } || export.Generation != this.Run.Generation || !ExportSourceSnapshot.Matches(export.Source, export.Rows))
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        using var empty = JsonDocument.Parse("{}");
        return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, empty.RootElement.Clone(),
            this.Run.Scope, this.Run.Generation));
    }

    private static ExportState? InitialExport(JsonElement state) =>
        state.Deserialize(ExportJson.Default.PrepareExportState) is
            { RowCount: 0, TotalQuantity: 0, CheckedRows: 0, GroupCount: 0, MetadataReady: false, Preview: null, PendingReview: null } initial ? initial.Export : null;
}
