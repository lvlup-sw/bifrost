using System.Text.Json;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.AspNetCore;

/// <summary>Authorizes the current actor for one exact tenant, calendar and command on every request.</summary>
public interface IScheduleOperatorAccess
{
    /// <summary>Returns the current grant for this actor and operation, including the requested version.</summary>
    ValueTask<bool> AllowsAsync(JobHttpPrincipal actor, ScheduleScope scope, ScheduleOperatorRequestV1 command, CancellationToken cancellationToken);

    /// <summary>Permits enumeration of this exact directory. Each returned calendar also requires its current state-read grant.</summary>
    ValueTask<bool> AllowsListingAsync(JobHttpPrincipal actor, string service, string tenant, CancellationToken cancellationToken) =>
        ValueTask.FromResult(false);

    /// <summary>Permits enumeration of the service's calendars in every tenant. Each returned calendar also requires its current state-read grant.</summary>
    /// <remarks>
    /// The default refuses. Grant it only to a trusted operator, because the page crosses tenants. The state-read check for each
    /// calendar receives that calendar's own tenant, not the actor's.
    /// </remarks>
    ValueTask<bool> AllowsServiceListingAsync(JobHttpPrincipal actor, string service, CancellationToken cancellationToken) =>
        ValueTask.FromResult(false);

    /// <summary>Resolves a host-approved, compiled calendar definition for the exact authorized address and generation.</summary>
    ValueTask<WorkflowSchedule?> FindDefinitionAsync(ScheduleScope scope, long generation, CancellationToken cancellationToken);
}

/// <summary>Bindings for scoped, authenticated schedule management.</summary>
public static partial class JobHttpEndpoints
{
    /// <summary>Registers the application's authorization and definition source. The host supplies one active schedule store.</summary>
    public static IServiceCollection AddBifrostScheduleOperator<TAccess>(this IServiceCollection services)
        where TAccess : class, IScheduleOperatorAccess
    {
        services.AddAuthorization();
        services.AddDataProtection();
        services.TryAddScoped<IScheduleOperatorAccess, TAccess>();
        services.TryAddSingleton<IJobHttpPrincipalResolver, JobHttpClaimsResolver>();
        services.TryAddSingleton(_ => new LocalScheduleEventLog(1024));
        return services;
    }

    /// <summary>Maps schedule commands for an explicitly configured operator and schedule journal.</summary>
    public static IEndpointConventionBuilder MapBifrostScheduleOperator(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.MapGroup("/bifrost/v1/schedules").RequireAuthorization();
        group.MapPost("/operate", RunScheduleOperatorAsync);
        group.MapPost("/discover", RunScheduleDiscoveryAsync);
        return group;
    }

    private static async Task RunScheduleOperatorAsync(HttpContext context)
    {
        var ct = context.RequestAborted;
        context.Response.Headers.CacheControl = "no-store";
        if (ResolvePrincipal(context) is not { } actor)
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        if (!context.Request.HasJsonContentType())
        {
            context.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
            return;
        }

        ScheduleOperatorRequestV1 command;
        var pooledBody = await ReadPooledRequestAsync(context.Request, 16 * 1024, ct);
        try
        {
            if (pooledBody.IsTooLarge)
            {
                context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
                return;
            }

            try
            {
                command = WireJson.Deserialize<ScheduleOperatorRequestV1>(pooledBody.Memory);
                if (!ScheduleOperatorRules.IsValid(command))
                {
                    throw new JsonException("Invalid schedule operation.");
                }
            }
            catch (JsonException)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
        }
        finally
        {
            pooledBody.Dispose();
        }

        var scope = new ScheduleScope(command.Service, actor.TenantId, command.Schedule);
        var access = context.RequestServices.GetRequiredService<IScheduleOperatorAccess>();
        if (actor.TenantId != command.Tenant || !await access.AllowsAsync(actor, scope, command, ct))
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        var store = context.RequestServices.GetRequiredService<IWorkflowScheduleOperations>() as IWorkflowScheduleAdministration ??
            throw new InvalidOperationException("The configured schedule journal does not provide calendar administration.");
        var receipt = new ScheduleOperatorReceiptV1(1, scope.Service, scope.Tenant, scope.Key, command.Action, "Missing");
        var expected = new ScheduleVersion(command.ExpectedGeneration ?? 0, command.ExpectedRevision ?? 0);
        switch (command.Action)
        {
            case ScheduleOperatorActionV1.Register:
            case ScheduleOperatorActionV1.Replace:
                var definition = await access.FindDefinitionAsync(scope, command.TargetGeneration!.Value, ct);
                if (definition is not null)
                {
                    if (definition.Scope != scope || definition.Definition.Key != scope.Key || definition.Definition.Generation != command.TargetGeneration)
                        throw new InvalidOperationException("The host returned a definition outside the approved schedule address.");
                    var registration = command.Action == ScheduleOperatorActionV1.Register
                        ? await store.CreateAsync(definition, ct)
                        : await store.ReplaceAsync(expected, definition, ct);
                    receipt = receipt with { Outcome = registration.ToString(), Generation = definition.Definition.Generation };
                }

                break;
            case ScheduleOperatorActionV1.Pause:
            case ScheduleOperatorActionV1.Resume:
            case ScheduleOperatorActionV1.Remove:
                var control = command.Action switch
                {
                    ScheduleOperatorActionV1.Pause => ScheduleControl.Pause,
                    ScheduleOperatorActionV1.Resume => ScheduleControl.Resume,
                    _ => ScheduleControl.Remove,
                };
                var changed = await store.ChangeLifecycleAsync(scope, expected, control, ct);
                receipt = WithState(receipt with { Outcome = changed.Outcome.ToString() }, changed.State);
                break;
            case ScheduleOperatorActionV1.Trigger:
                var clock = context.RequestServices.GetService<TimeProvider>() ?? TimeProvider.System;
                var triggered = await store.TriggerAsync(scope, expected, command.RequestId!, clock.GetUtcNow(), ct);
                receipt = receipt with { Outcome = triggered.Outcome.ToString(), OccurrenceId = triggered.OccurrenceId };
                break;
            case ScheduleOperatorActionV1.State:
                if (await store.ReadScheduleAsync(scope, ct) is { } state)
                    receipt = WithState(receipt with { Outcome = "Found" }, state);
                break;
            case ScheduleOperatorActionV1.Occurrence:
                if (await store.ReadOccurrenceAsync(scope, command.OccurrenceId!, ct) is { } occurrence)
                {
                    receipt = receipt with { Outcome = "Found", Generation = occurrence.Occurrence.Generation, OccurrenceId = occurrence.Occurrence.Id,
                        WorkId = occurrence.WorkId?.ToString("D"), Disposition = occurrence.Status.ToString() };
                }

                break;
            case ScheduleOperatorActionV1.History:
                var page = await store.ReadChangesAsync(scope, command.After ?? 0, checked((int)(command.Limit ?? 50)),
                    command.HistoryId is null ? null : Guid.Parse(command.HistoryId), ct);
                receipt = receipt with { Outcome = "Found", Through = page.Through, PartialHistory = page.Partial, Changes = [.. page.Changes], HistoryId = page.HistoryId?.ToString("D") };
                break;
            case ScheduleOperatorActionV1.Occurrences:
                var history = store as IWorkflowScheduleHistory ?? context.RequestServices.GetService<IWorkflowScheduleHistory>() ??
                    throw new InvalidOperationException("The configured schedule journal does not provide occurrence history.");
                var status = command.Status is { } wireStatus ? ToStatus(wireStatus) : (WorkflowOccurrenceStatus?)null;
                WorkflowOccurrenceHistoryCursor? cursor = null;
                if (command.Cursor is not null && !ScheduleOccurrenceCursor.TryDecode(command.Cursor, scope, status, out cursor))
                {
                    context.Response.StatusCode = StatusCodes.Status400BadRequest;
                    return;
                }

                var occurrences = await history.ReadHistoryAsync(scope, status, cursor, checked((int)(command.Limit ?? 50)),
                    WorkflowOccurrenceHistoryOrder.NewestFirst, ct);
                receipt = receipt with
                {
                    Outcome = "Found",
                    Occurrences = [.. occurrences.Occurrences.Select(item => new ScheduleOccurrenceV1(item.Occurrence.Id, item.Occurrence.Generation,
                        item.Occurrence.NominalAt, ToWire(item.Status), item.WorkId?.ToString("D"), item.Reason))],
                    NextCursor = occurrences.NextCursor is { } next ? ScheduleOccurrenceCursor.Encode(next) : null,
                };
                break;
        }

        await WriteJsonAsync(context.Response, StatusCodes.Status200OK, WireJson.Serialize(receipt), ct);
    }

    private static ScheduleOccurrenceStatusV1 ToWire(WorkflowOccurrenceStatus status) => status switch
    {
        WorkflowOccurrenceStatus.Pending => ScheduleOccurrenceStatusV1.Pending,
        WorkflowOccurrenceStatus.Delivered => ScheduleOccurrenceStatusV1.Delivered,
        WorkflowOccurrenceStatus.NeedsReview => ScheduleOccurrenceStatusV1.NeedsReview,
        WorkflowOccurrenceStatus.Superseded => ScheduleOccurrenceStatusV1.Superseded,
        WorkflowOccurrenceStatus.Rejected => ScheduleOccurrenceStatusV1.Rejected,
        WorkflowOccurrenceStatus.Throttled => ScheduleOccurrenceStatusV1.Throttled,
        _ => throw new InvalidOperationException("The journal returned an unknown occurrence status."),
    };

    private static WorkflowOccurrenceStatus ToStatus(ScheduleOccurrenceStatusV1 status) => status switch
    {
        ScheduleOccurrenceStatusV1.Pending => WorkflowOccurrenceStatus.Pending,
        ScheduleOccurrenceStatusV1.Delivered => WorkflowOccurrenceStatus.Delivered,
        ScheduleOccurrenceStatusV1.NeedsReview => WorkflowOccurrenceStatus.NeedsReview,
        ScheduleOccurrenceStatusV1.Superseded => WorkflowOccurrenceStatus.Superseded,
        ScheduleOccurrenceStatusV1.Rejected => WorkflowOccurrenceStatus.Rejected,
        _ => WorkflowOccurrenceStatus.Throttled,
    };

    private static ScheduleOperatorReceiptV1 WithState(ScheduleOperatorReceiptV1 receipt, WorkflowScheduleState? state) =>
        state is null ? receipt : receipt with { Generation = state.Schedule.Definition.Generation, Revision = state.Revision,
            Lifecycle = state.Lifecycle.ToString(), NextAt = state.NextAt };
}
