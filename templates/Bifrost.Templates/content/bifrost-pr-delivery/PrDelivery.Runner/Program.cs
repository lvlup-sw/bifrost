using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.WorkerRunner.Docker;
using Bifrost.WorkerRunner.Hosting;
using Marten;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;
using Npgsql;
using PrDelivery.Catalog;
using Wolverine;

if (args is ["pin", var image, var output, ..])
{
    var bytes = DeliveryCatalog.WorkerDeployments(Environment.GetEnvironmentVariable("DELIVERY_TENANT") ?? "default", image);
    await File.WriteAllBytesAsync(output, bytes);
    Console.WriteLine(Convert.ToHexStringLower(SHA256.HashData(bytes)));
    return 0;
}

RunnerToken.EnsureConfigured();
var builder = WebApplication.CreateBuilder(args);
string Required(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } value
    ? value
    : throw new InvalidOperationException($"Set {name}.");
string Connection(string aspireName, string direct) =>
    Environment.GetEnvironmentVariable(aspireName) is { Length: > 0 } name &&
    Environment.GetEnvironmentVariable("ConnectionStrings__" + name) is { Length: > 0 } fromAspire
        ? fromAspire
        : Required(direct);

var workloadConnection = Connection("BIFROST_WORKLOAD_CONNECTION", "DELIVERY_WORKLOAD_CONNECTION");
var workload = NpgsqlDataSource.Create(workloadConnection);
var ledger = NpgsqlDataSource.Create(Connection("BIFROST_RUNNER_CONNECTION", "DELIVERY_RUNNER_LEDGER_CONNECTION"));
var dataRoot = Required("DELIVERY_RUNNER_DATA");
var deployments = await PinnedWorkerIsolationDeployments.LoadAsync(
    Path.GetFullPath(Required("DELIVERY_DEPLOYMENTS")), Required("DELIVERY_DEPLOYMENTS_SHA256"));

builder.Host.UseWolverine(wolverine => wolverine.UseBifrostWorkflowPostgresql(
    workloadConnection, DeliveryCatalog.Schemas, DurableWorkflowDocuments.Configure));
builder.Services.AddBifrostDockerWorkerIsolation(options =>
{
    options.StateDirectory = Path.Combine(dataRoot, "runner-state");
    options.ArtifactDirectory = Required("DELIVERY_ARTIFACTS");
});
builder.Services.AddSingleton<IWorkerIsolationDeployments>(deployments);
builder.Services.AddScoped(services => new TrustedWorkerRunner(
    workload,
    services.GetRequiredService<IDocumentStore>(),
    services.GetRequiredService<PostgresAllocator>(),
    ledger,
    services.GetRequiredService<IWorkerIsolationDeployments>(),
    services.GetRequiredService<IWorkerIsolationBackend>()));
builder.Services.AddAuthentication(RunnerToken.SchemeName)
    .AddScheme<AuthenticationSchemeOptions, RunnerToken>(RunnerToken.SchemeName, _ => { });
builder.Services.AddAuthorization(options => options.AddPolicy(RunnerToken.SchemeName, policy => policy.RequireAuthenticatedUser()));

var app = builder.Build();
await TrustedWorkerRunner.MigrateAsync(ledger);
app.UseAuthentication();
app.UseAuthorization();
app.MapBifrostTrustedWorkerRunner(RunnerToken.SchemeName);
await app.RunAsync();
return 0;

/// <summary>Accepts the coordinator's bearer token from <c>DELIVERY_RUNNER_TOKEN</c>, compared in constant time.</summary>
internal sealed class RunnerToken(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    internal const string SchemeName = "delivery-dispatcher";

    private static readonly byte[] Expected = SHA256.HashData(Encoding.UTF8.GetBytes(
        Environment.GetEnvironmentVariable("DELIVERY_RUNNER_TOKEN") is { Length: >= 32 } token
            ? token
            : throw new InvalidOperationException("Set DELIVERY_RUNNER_TOKEN to at least 32 characters.")));

    /// <summary>Fails at startup when <c>DELIVERY_RUNNER_TOKEN</c> is missing or shorter than 32 characters.</summary>
    internal static void EnsureConfigured() => _ = Expected.Length;

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var header = this.Request.Headers.Authorization.ToString();
        if (!header.StartsWith("Bearer ", StringComparison.Ordinal) ||
            !CryptographicOperations.FixedTimeEquals(SHA256.HashData(Encoding.UTF8.GetBytes(header[7..])), Expected))
        {
            return Task.FromResult(AuthenticateResult.NoResult());
        }

        var identity = new ClaimsIdentity([new Claim(ClaimTypes.Name, "coordinator")], SchemeName);
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), SchemeName)));
    }
}
