using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Server;

public sealed partial class ServerStepStore
{
    // The signed launch selects the persisted executable and activation. The supervisor rechecks
    // the lease, generation, recovery epoch, launch and pinned resource inside each write transaction.
    internal async Task<IResult> AdvanceOperationAsync(IServiceProvider services, OperationCallbackRequestV1 message, CancellationToken token)
    {
        if (message.ProtocolVersion != "1.0" || !Guid.TryParse(message.InvocationId, out var invocation) ||
            !Guid.TryParse(message.WorkId, out var work) || string.IsNullOrWhiteSpace(message.Dependency) ||
            string.IsNullOrWhiteSpace(message.StepKey) || string.IsNullOrWhiteSpace(message.SchemaId))
            return Results.BadRequest();

        var status = this.VerifyTokenClaims(message.LeaseToken, message.Tenant, message.EffectScope, invocation, work, out var claims, out var callback);
        using var writer = callback;
        if (status == LeaseFenceStatus.Unauthorized) return Results.Unauthorized();
        if (status == LeaseFenceStatus.StaleLease) return Results.Conflict();
        if (status != LeaseFenceStatus.Applied || claims?.MeteredLaunch is not { } id)
            return Results.StatusCode(StatusCodes.Status403Forbidden);

        var grant = Guid.Empty;
        if (message.Transition is not ("acquire" or "dispatch" or "complete") ||
            (message.Transition == "acquire" ? message.GrantId is not null :
                !Guid.TryParseExact(message.GrantId, "N", out grant) || grant == Guid.Empty) ||
            (message.Transition == "complete") != (message.ResultJson is not null))
            return Results.BadRequest();

        var supervisor = services.GetService<AttemptSupervisor>();
        if (supervisor is null) return Results.StatusCode(StatusCodes.Status403Forbidden);
        var address = new DispatchAddress(claims.Tenant, claims.Scope, claims.Generation, invocation);
        var claim = new SupervisedClaim(address, work, claims.LeaseId);
        var launch = await supervisor.Operations.FindLaunchAsync(id, token);
        if (launch is not { Metered: true } || launch.Request.Address != address || launch.WorkId != work ||
            launch.Request.EffectId.ToString("N") != claims.EffectScope)
            return Results.StatusCode(StatusCodes.Status403Forbidden);

        var call = new OperationCall(claim, launch.Request, message.Dependency, message.StepKey, message.SchemaId);
        OperationDecision decision;
        try
        {
            var store = supervisor.Operations;
            decision = message.Transition switch
            {
                "acquire" => await store.AcquireAsync(call, token),
                "dispatch" => await store.DispatchAsync(call, grant, token),
                _ => await store.CompleteAsync(call, grant, JsonElement.Parse(message.ResultJson!), token),
            };
        }
        catch (UnregisteredDependencyException)
        {
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }
        catch (InvalidOperationException)
        {
            return Results.Conflict();
        }
        catch (JsonException)
        {
            return Results.BadRequest();
        }

        return Results.Json(new OperationCallbackResponseV1
        {
            Disposition = decision.Wait is not null ? "deferred" : decision.Result.HasValue ? "replay" :
                message.Transition == "acquire" ? "reserved" : "dispatched",
            GrantId = decision.Grant == Guid.Empty ? null : decision.Grant.ToString("N"),
            ResultJson = decision.Result?.GetRawText(),
            RecheckAtUtc = decision.Wait?.At.ToString("O", CultureInfo.InvariantCulture),
            Reason = decision.Wait?.Reason,
        }, ServerWireJson.Options);
    }
}

/// <summary>Delegates supervised metered jobs to an authenticated HTTP/2 Handler SDK endpoint.</summary>
public static class MeteredHttpWorkerRegistration
{
    /// <summary>Binds a job to its remote replay-safe handler and exact output reader.</summary>
    /// <remarks>Use with the supervised in-process launcher, a signed handler transport and the same operation policy on both hosts.</remarks>
    public static DurableWorkerHandlerBuilder AddMeteredHttpHandler<TRequest, TResult>(this DurableWorkerHandlerBuilder workers,
        JobHandle<TRequest, TResult> job, string operationPolicy, JsonTypeInfo<TResult> resultType)
    {
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(resultType);
        workers.Services.AddHostedService<MeteredTransportStartup>();
        var handler = new MeteredHandler<TRequest, TResult>(workers, operationPolicy, resultType);
        return workers.BindResumable(job, operationPolicy, handler.ExecuteAsync, handler.ExecuteAsync);
    }

    private sealed class MeteredHandler<TRequest, TResult>(
        DurableWorkerHandlerBuilder workers,
        string operationPolicy,
        JsonTypeInfo<TResult> resultType)
    {
        internal async ValueTask<TResult> ExecuteAsync(IServiceProvider services, TRequest input, JobAttemptContext context, CancellationToken token)
        {
            if (services.GetRequiredService<BifrostServerOptions>().HandlerTransportSigningKey.IsEmpty)
                throw new InvalidOperationException("Remote operations require transport signing.");
            var (claim, launch) = OperationAuthority.RemoteLaunch(context);
            var executor = services.GetRequiredService<HttpStepExecutor>();
            var request = new StepExecutionRequest
            {
                Address = claim.Address,
                WorkId = claim.WorkId,
                LeaseId = claim.LeaseId,
                AttemptId = launch.LaunchId,
                EffectId = launch.EffectId,
                ActivationId = launch.ActivationId,
                GraphDigest = workers.GraphFor(launch.ActivationId),
                Executable = launch.Executable,
                OperationKey = launch.OperationKey ?? throw new InvalidOperationException("Missing metered operation key."),
                InputSchema = launch.InputSchema,
                InputUtf8 = JsonMarshal.GetRawUtf8Value(launch.Input).ToArray(),
                ResultSchema = launch.ResultSchema,
                ExecutionDeadline = launch.ExecutionDeadline,
                SubmittedWork = launch.SubmittedWork,
            };
            var response = await executor.ExecuteCoreInternalAsync(request, checked((int)(launch.DurableProgress?.Attempt ?? 1)),
                launch.ActivationId, null, launch.Input, false, null, token, hydratePriorMemos: true, operationPolicy: operationPolicy);
            if (response.YieldRecheckAt is { } at)
                throw new JobDeferredException(at, response.YieldReason ?? "operation-wait");
            if (response.Outcome.Kind != AllocationOutcomeKind.Succeeded || response.Result?.Schema != launch.ResultSchema)
                throw new InvalidOperationException(response.Outcome.Reason ?? "Remote metered handler failed its result contract.");
            return response.Result.Value.Deserialize(resultType) ?? throw new JsonException("Missing metered handler result.");
        }
    }

    private sealed class MeteredTransportStartup(BifrostServerOptions options, IServiceProviderIsService registered) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (options.HandlerTransportSigningKey.IsEmpty || !registered.IsService(typeof(HttpStepExecutor)))
                throw new InvalidOperationException("Register a signed HTTP/2 handler transport before enabling remote operations.");
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
