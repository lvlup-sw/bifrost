using Bifrost.Execution;
using Bifrost.Services.Compilation;
using BifrostStarter.Catalog;
using BifrostStarter.Worker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var compiled = OrderFulfillmentCatalog.CompiledService;
var job = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddScoped<ValidateAndPriceHandler>();
builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddSingleton(provider =>
{
    var scopes = provider.GetRequiredService<IServiceScopeFactory>();
    return new WorkerBindings(compiled.Worker, compiled.Digest)
        .Bind(job, OrderFulfillmentCatalog.ValidateAndPrice.HandlerKey, async (ctx, req, ct) =>
        {
            await using var scope = scopes.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetRequiredService<ValidateAndPriceHandler>();
            return await handler.HandleAsync(req, ctx, ct);
        })
        .Build();
});

var host = builder.Build();
await host.RunAsync();
