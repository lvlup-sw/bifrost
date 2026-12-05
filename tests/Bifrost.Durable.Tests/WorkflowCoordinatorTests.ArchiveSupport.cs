using System.Security.Claims;
using System.Text.Encodings.Web;

using Bifrost.AspNetCore;

using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string ConnectionVariable = "STRATEGOS_ALLOCATION_TEST_CONN";

    private sealed class ProducerAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string? actor = this.Request.Headers.Authorization.ToString() switch
            {
                "Bearer producer-fixture" or "Bearer mismatched-sub-fixture" or "Bearer raw-sub-fixture" or "Bearer duplicate-subject-fixture" or "Bearer other-tenant-fixture" => "producer",
                "Bearer other-actor-fixture" => "different-actor",
                "Bearer submit-only-fixture" => "submit-only",
                "Bearer operator-fixture" => "operator",
                _ => null,
            };
            if (actor is null)
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string tenant = this.Request.Headers.Authorization.ToString() == "Bearer other-tenant-fixture" ? "tenant-other" : "tenant-test";
            var identity = new ClaimsIdentity(
                [new(JobHttpClaimsResolver.TenantClaim, tenant), new(ClaimTypes.NameIdentifier, actor)],
                this.Scheme.Name);
            if (this.Request.Headers.Authorization.ToString() == "Bearer raw-sub-fixture")
            {
                identity.RemoveClaim(identity.FindFirst(ClaimTypes.NameIdentifier));
                identity.AddClaim(new Claim("sub", actor));
            }

            if (this.Request.Headers.Authorization.ToString() == "Bearer mismatched-sub-fixture")
                identity.AddClaim(new Claim("sub", "different-actor"));
            if (this.Request.Headers.Authorization.ToString() == "Bearer duplicate-subject-fixture")
                identity.AddClaim(new Claim(ClaimTypes.NameIdentifier, actor));
            return Task.FromResult(AuthenticateResult.Success(new(new(identity), this.Scheme.Name)));
        }
    }
}
