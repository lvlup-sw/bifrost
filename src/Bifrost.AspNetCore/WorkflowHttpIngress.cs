using System.Security.Claims;
using System.Text.Json;

using Bifrost.Contracts;

using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Bifrost.AspNetCore;

/// <summary>The verified caller and exact workflow target evaluated by the host's ingress policy.</summary>
public sealed record WorkflowHttpStartResource(RemoteJobPrincipal Principal, WorkflowRunIdentity Run);

/// <summary>Connects an application-owned HTTP workflow start route to authenticated admission.</summary>
public static class WorkflowHttpIngress
{
    /// <summary>Registers the shared HTTP principal resolver and authorization services.</summary>
    public static IServiceCollection AddBifrostWorkflowHttpIngress(this IServiceCollection services)
        => JobHttpRegistration.AddHttpAuthorization(services);

    /// <summary>Authorizes an exact workflow start and passes the transport principal to the durable start method.</summary>
    /// <remarks>Use the application policy for this workflow resource. The endpoint owns input validation and
    /// translates an authorization failure to an HTTP response. Bind the durable coordinator's authenticated start method.</remarks>
    /// <exception cref="UnauthorizedAccessException">The caller or the requested workflow is outside the policy.</exception>
    public static Task<DispatchIntent?> StartBifrostWorkflowAsync(this HttpContext context, string policy,
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        Func<RemoteJobPrincipal, WorkflowRunIdentity, JsonElement, WorkflowActivationInputs, CancellationToken, Task<DispatchIntent?>> start)
        => StartAuthorizedAsync(context, policy, run, initialState, inputs, start);

    /// <summary>Authorizes an exact workflow start and returns the issued first job for an external producer.</summary>
    /// <remarks>The application owns the route, body validation and policy. Bind the durable coordinator's
    /// authenticated issuance method. Starts whose first dispatch belongs to a child scope can return no job.</remarks>
    /// <exception cref="UnauthorizedAccessException">The caller or the requested workflow is outside the policy.</exception>
    public static Task<JobRequestV1?> IssueBifrostWorkflowJobAsync(this HttpContext context, string policy,
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        Func<RemoteJobPrincipal, WorkflowRunIdentity, JsonElement, WorkflowActivationInputs, CancellationToken, Task<JobRequestV1?>> start)
        => StartAuthorizedAsync(context, policy, run, initialState, inputs, start);

    private static async Task<TResult?> StartAuthorizedAsync<TResult>(HttpContext context, string policy,
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        Func<RemoteJobPrincipal, WorkflowRunIdentity, JsonElement, WorkflowActivationInputs, CancellationToken, Task<TResult?>> start)
        where TResult : class
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(policy);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(start);

        var services = context.RequestServices;
        var authenticated = FilterAuthenticatedPrincipal(context.User);
        if (authenticated.Identity is null ||
            services.GetRequiredService<IJobHttpPrincipalResolver>().Resolve(authenticated) is not { } caller ||
            string.IsNullOrWhiteSpace(caller.ActorId) || caller.ActorId.Length > 256 ||
            string.IsNullOrWhiteSpace(caller.TenantId) || caller.TenantId != run.Tenant)
        {
            throw new UnauthorizedAccessException("The authenticated principal does not own the requested workflow tenant.");
        }

        var principal = new RemoteJobPrincipal(caller.TenantId, caller.ActorId);
        var resource = new WorkflowHttpStartResource(principal, run);
        var authorization = await services.GetRequiredService<IAuthorizationService>()
            .AuthorizeAsync(authenticated, resource, policy).ConfigureAwait(false);
        if (!authorization.Succeeded)
        {
            throw new UnauthorizedAccessException("The principal is outside the workflow start policy.");
        }

        return await start(principal, run, initialState, inputs, context.RequestAborted).ConfigureAwait(false);
    }

    private static ClaimsPrincipal FilterAuthenticatedPrincipal(ClaimsPrincipal user)
    {
        bool anyUnauthenticated = false;
        bool anyAuthenticated = false;
        foreach (var identity in user.Identities)
        {
            if (identity.IsAuthenticated)
            {
                anyAuthenticated = true;
            }
            else
            {
                anyUnauthenticated = true;
            }
        }

        if (!anyAuthenticated)
        {
            return new ClaimsPrincipal();
        }

        if (!anyUnauthenticated)
        {
            return user;
        }

        var filtered = new List<ClaimsIdentity>(2);
        foreach (var identity in user.Identities)
        {
            if (identity.IsAuthenticated)
            {
                filtered.Add(identity);
            }
        }

        return new ClaimsPrincipal(filtered);
    }
}
