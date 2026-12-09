using System.Collections.Concurrent;
using System.Net;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Bifrost.AspNetCore;
using Bifrost.Contracts;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;
using Bifrost.Execution;

var builder = WebApplication.CreateSlimBuilder();
builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, FixtureAuthentication>("fixture", _ => { });
builder.Services.AddBifrostJobHttp();
builder.Services.AddSingleton<IJobStartPolicy, FixturePolicy>();
builder.Services.AddSingleton<ScopeLog>();
builder.Services.AddScoped<ScopedHandler>();
builder.Services.AddBifrost(Echo.CompiledService, SampleJson.Default.Options)
    .UseLocalExecution(options =>
    {
        options.ReceiptCapacity = 16;
        options.ReceiptLifetime = TimeSpan.FromSeconds(6);
    })
    .Bind(Echo.Jobs.EchoV1, (services, input, _, ct) => services.GetRequiredService<ScopedHandler>().Run(input, ct));
await using var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapBifrostJobHttp();
await app.StartAsync();
await File.WriteAllTextAsync(args.Single(), app.Urls.Single());
await app.WaitForShutdownAsync();

var log = app.Services.GetRequiredService<ScopeLog>();
if (log.Executed.Count != 2 || !log.Executed.Keys.Order().SequenceEqual(log.Disposed.Keys.Order()) ||
    !log.Executed.Values.Order().SequenceEqual(new[] { "first", "second" }))
{
    throw new InvalidOperationException("Expected two unique, independently disposed handler scopes and one execution per delivery.");
}

Console.WriteLine("HTTP host verified both handler scopes were disposed after exactly two executions.");

internal sealed class ScopeLog
{
    internal ConcurrentDictionary<Guid, string> Executed { get; } = new();
    internal ConcurrentDictionary<Guid, bool> Disposed { get; } = new();
}

internal sealed class ScopedHandler(ScopeLog log) : IAsyncDisposable
{
    private readonly Guid id = Guid.NewGuid();

    internal ValueTask<string> Run(EchoRequest input, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (!log.Executed.TryAdd(id, input.Text))
        {
            throw new InvalidOperationException("The host reused a handler scope.");
        }

        return ValueTask.FromResult(input.Text);
    }

    public ValueTask DisposeAsync()
    {
        if (!log.Disposed.TryAdd(id, true))
        {
            throw new InvalidOperationException("The handler scope was disposed twice.");
        }

        return ValueTask.CompletedTask;
    }
}

internal sealed class FixturePolicy : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal caller, JobKeyV1 job, JobStartOperation operation,
        CancellationToken ct) => ValueTask.FromResult(caller.ActorId == "producer" && job == Echo.Jobs.EchoV1.Key
            ? JobStartAccess.Allowed : JobStartAccess.Concealed);
}

internal sealed class FixtureAuthentication(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var tenant = Request.Headers.Authorization.ToString() switch
        {
            "Bearer fixture-owner" => "tenant-a",
            "Bearer fixture-foreign" => "tenant-b",
            _ => null,
        };
        if (tenant is null)
        {
            return Task.FromResult(AuthenticateResult.NoResult());
        }

        var identity = new ClaimsIdentity([new Claim(JobHttpClaimsResolver.TenantClaim, tenant),
            new Claim(ClaimTypes.NameIdentifier, "producer")], Scheme.Name);
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), Scheme.Name)));
    }
}
