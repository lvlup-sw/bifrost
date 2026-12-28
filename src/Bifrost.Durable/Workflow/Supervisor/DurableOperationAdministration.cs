using System.Text.Json;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>One supplier operation as observed by a trusted deployment operator.</summary>
/// <param name="Resource">Enrolled physical supplier.</param>
/// <param name="Grant">Expected grant for reconciliation. Empty before admission.</param>
/// <param name="Ordinal">Number of charged starts for this step.</param>
/// <param name="Holding">Whether the operation still consumes concurrency.</param>
/// <param name="GrantedAt">Database time of the grant.</param>
/// <param name="RetryAt">Earliest scheduled retry.</param>
/// <param name="Reason">Current wait or resolution reason.</param>
public sealed record DurableOperationStatus(string Resource, Guid Grant, int Ordinal, bool Holding,
    DateTimeOffset? GrantedAt, DateTimeOffset? RetryAt, string? Reason);

/// <summary>Inspects and reconciles a grant from the trusted deployment host for one exact visit and launch.</summary>
public static class DurableOperationAdministration
{
    /// <summary>Reads the latest reservation for this step, or null for an unknown or mismatched scope.</summary>
    public static Task<DurableOperationStatus?> GetBifrostOperationAsync(this IServiceProvider services, DispatchAddress address,
        Guid launchId, string stepKey, CancellationToken cancellationToken = default) =>
        AccessAsync(services, address, launchId, stepKey, null, null, null, cancellationToken);

    /// <summary>Records independent provider evidence after a launch has closed. Pass the verified result or null for a proven stop.</summary>
    /// <remarks>This releases only the exact grant and never refunds credit. Resolve the work review separately.</remarks>
    public static async Task ReconcileBifrostOperationAsync(this IServiceProvider services, DispatchAddress address,
        Guid launchId, string stepKey, Guid grant, string evidence, JsonElement? result, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(evidence);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(evidence.Length, 512);
        if (grant == Guid.Empty) throw new ArgumentException("Specify the observed grant.", nameof(grant));
        _ = await AccessAsync(services, address, launchId, stepKey, grant, evidence, result, cancellationToken)
            ?? throw new InvalidOperationException("No operation matches this scope.");
    }

    private static async Task<DurableOperationStatus?> AccessAsync(IServiceProvider services, DispatchAddress address, Guid launchId,
        string stepKey, Guid? grant, string? evidence, JsonElement? result, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(address);
        ArgumentException.ThrowIfNullOrWhiteSpace(stepKey);
        await using var scope = services.CreateAsyncScope();
        var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
        return await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome,
            address.InvocationId, null, SupervisorStore.Scope(address), (address, launchId, stepKey, grant, evidence, result),
            static async Task<DurableOperationStatus?> (state, context, ct) =>
            {
                var (address, launchId, stepKey, grant, evidence, result) = state;
                var launch = await SqlSupervisorAndBatchStore.LoadLaunchAsync(context, launchId, ct);
                if (launch?.Request.Address != address || !launch.Metered) return null;
                var key = new AttemptStepKey(address.Tenant, launch.Request.EffectId.ToString("N"), stepKey);
                var id = SupervisorStore.OperationId(key);
                await SupervisorStore.LockStepAsync(context, id, ct);
                var entry = await SqlSupervisorAndBatchStore.LoadOperationAsync(context, id, ct);
                if (entry?.LaunchId != launchId || entry.Tenant != address.Tenant || entry.WorkId != launch.WorkId) return null;
                if (grant is not null)
                {
                    var phase = result.HasValue ? OperationPhase.Completed : OperationPhase.Stopped;
                    if (launch.Phase != SupervisorLaunchPhase.Closed || entry.Grant != grant ||
                        (entry.Phase != OperationPhase.Sending && (entry.Phase != phase || entry.Resolution != evidence)))
                        throw new InvalidOperationException("Reconciliation requires a closed launch and matching unresolved grant.");
                    await DurableDependencyAdministration.LockAsync(context.Transaction, entry.Resource, ct);
                    if (result.HasValue)
                        await PostgresAttemptStepMemoizer.OperationResultAsync(context.Transaction, key, entry.Schema, result, ct);
                    if (entry.Holding)
                    {
                        var now = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, ct);
                        await SupervisorStore.ReleaseOperationAsync(context, entry, phase, now, evidence, ct);
                        await context.ObserveWriteAsync("operation-reconciled", ct);
                    }
                }

                return new(entry.Resource, entry.Grant, entry.Ordinal, entry.Holding, entry.GrantedAt, entry.RetryAt,
                    entry.Resolution ?? entry.Reason ?? (entry.Holding && launch.Phase == SupervisorLaunchPhase.Closed ? "review" : null));
            }, token);
    }
}
