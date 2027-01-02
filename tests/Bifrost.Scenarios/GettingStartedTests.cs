using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Scenarios.GettingStarted;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Scenarios;

/// <summary>Runs each getting-started scenario the way a new user would.</summary>
public sealed class GettingStartedTests
{
    [Test]
    public async Task InvoiceAuthoringInfersTheDispatchAndPreservesRetryAndReview()
    {
        var table = Billing.CompiledService.Transitions.Single();
        await Assert.That(table.Nodes["send"].Retry!.MaxAttempts).IsEqualTo(3);
        await Assert.That(table.FindEdge("send", Bifrost.Services.EdgeKind.Success)!.Target).IsEqualTo("done");
        await Assert.That(table.FindEdge("send", Bifrost.Services.EdgeKind.ReviewRequired)!.Function).IsNotNull();
    }

    [Test]
    public async Task LocalJobStartsWithNoPolicyOrPrincipalAndReturnsTypedResult()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var host = LocalJobs.Build(new FakeRenderer());
        await host.StartAsync(timeout.Token);

        var result = await LocalJobs.SubmitAsync(host.Services, timeout.Token);

        await host.StopAsync(timeout.Token);
        await Assert.That(result?.Value).IsEqualTo(new Pdf("invoice-42", 3));
    }

    [Test]
    public async Task OwnPrincipalWithoutPolicyFailsAtStartup()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IRenderer>(new FakeRenderer());
        builder.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant-a", ActorId = "web" });
        builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
            .UseLocalExecution()
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
        using var host = builder.Build();

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());

        await Assert.That(failure!.Message).Contains("IJobStartPolicy");
    }

    [Test]
    public async Task InProcessDefaultDeniesACallerThatOnlyCopiesItsValues()
    {
        using var host = LocalJobs.Build(new FakeRenderer());
        await host.StartAsync();
        await using var scope = host.Services.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var local = scope.ServiceProvider.GetRequiredService<RemoteJobPrincipal>();
        var input = System.Text.Json.JsonSerializer.SerializeToElement(new RenderRequest("x"), AppJson.Default.RenderRequest);
        var start = new JobStartV1(1, Documents.Jobs.RenderV1.Key, "copied", Documents.Jobs.RenderV1.InputSchema, input);

        var copied = await store.StartAsync(local with { }, start, CancellationToken.None);

        await host.StopAsync();
        await Assert.That(copied).IsTypeOf<JobStartResult.Rejected>();
    }

    [Test]
    public async Task RemoteJobStartsOverHttpForAnAllowedTenantOnly()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var app = RemoteJobs.BuildHost(new FakeRenderer(), builder => builder.Services
            .AddAuthentication(BearerTenant.Name)
            .AddScheme<AuthenticationSchemeOptions, BearerTenant>(BearerTenant.Name, _ => { }));
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, timeout.Token);
        using var allowed = Connect(app, "tenant-a");
        using var other = Connect(app, "tenant-b");

        var result = await RemoteJobs.SubmitAsync(allowed, timeout.Token);
        var concealed = await new BifrostClient(other).Jobs(AppJson.Default)
            .StartJobAsync(Documents.Jobs.RenderV1, new RenderRequest("invoice-42"), "invoice-42", timeout.Token);

        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
        await Assert.That(result?.Value).IsEqualTo(new Pdf("invoice-42", 3));
        await Assert.That(concealed).IsEqualTo<JobStartResult<Pdf>>(new JobStartResult<Pdf>.Rejected(JobStartFailure.NotFound));
    }

    [Test]
    public async Task HttpHostWithoutPolicyFailsAtStartup()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Services.AddSingleton<IRenderer>(new FakeRenderer());
        builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
            .UseLocalExecution()
            .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
        builder.Services.AddBifrostJobHttp();
        await using var app = builder.Build();

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app));

        await Assert.That(failure!.Message).Contains("IJobStartPolicy");
    }

    [Test]
    public async Task SingleServiceRegistrationsResolveWithoutAServer()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Redis"] = "localhost:6379",
            ["ConnectionStrings:Workflows"] = "Host=localhost;Database=workflows",
            ["ConnectionStrings:Ontology"] = "Host=localhost;Database=ontology",
            ["Embeddings:ApiKey"] = "test-key",
        }).Build();
        var services = new ServiceCollection().AddLogging();
        ServiceExtensions.AddFusionCache(services, configuration);
        ServiceExtensions.AddEmbeddings(services, configuration);
        Knowledge.Register(services);

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });

        await Assert.That(ServiceExtensions.AddRedisWake(new ServiceCollection(), configuration).Count).IsGreaterThan(0);
        await Assert.That(ServiceExtensions.AddPgVector(new ServiceCollection(), configuration).Count).IsGreaterThan(0);
        await Assert.That(Knowledge.RegisterMcp(new ServiceCollection()).Count).IsGreaterThan(0);
    }

    [Test]
    public async Task InspectorServesTheCatalog()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        await using var app = GettingStarted.Inspector.Build(builder);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };

        using var response = await http.GetAsync("/bifrost/");

        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
        await Assert.That(response.StatusCode).IsNotEqualTo(HttpStatusCode.NotFound);
    }

    private static HttpClient Connect(WebApplication app, string tenant)
    {
        var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tenant);
        return http;
    }

    private sealed class BearerTenant(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        internal const string Name = "tenant";

        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (Request.Headers.Authorization.ToString() is not ['B', 'e', 'a', 'r', 'e', 'r', ' ', .. var tenant])
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var identity = new ClaimsIdentity(
                [new Claim(JobHttpClaimsResolver.TenantClaim, tenant), new Claim(ClaimTypes.NameIdentifier, "producer")], Name);
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), Name)));
        }
    }

    private sealed class FakeRenderer : IRenderer
    {
        public ValueTask<Pdf> RenderAsync(RenderRequest request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new Pdf(request.DocumentId, 3));
    }
}
