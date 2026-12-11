// Getting-started scenarios for LevelUp.Bifrost.Server and LevelUp.Bifrost.Server.Sdk.
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Microsoft.AspNetCore.Builder;

namespace Bifrost.Scenarios.GettingStarted;

public sealed record ChargeOrderInput(string OrderId, int AmountCents);

public sealed record ChargeOrderReceipt(string OrderId, bool Captured);

internal static class ServerMode
{
    internal static WebApplication BuildServerHost(WebApplicationBuilder builder, string connectionString)
    {
        #region server-host
        builder.Services.AddBifrostServer(connectionString, options =>
        {
            options.DefaultHandlerBaseUri = new Uri("https://orders-worker:8443");
            options.LeaseSigningKey = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        #endregion
        return app;
    }

    internal static WebApplication BuildHandlerWorker(WebApplicationBuilder builder)
    {
        #region server-handler-sdk
        builder.Services.AddBifrostHandlerSdk(
            options => options.ServerBaseUri = new Uri("https://bifrost-server:8443"),
            handlers => handlers.AddJobHandler<ChargeOrderInput, ChargeOrderReceipt>(
                "charge-order",
                1,
                (ctx, input, ct) => ctx.RunAsync(
                    "capture-charge",
                    _ => ValueTask.FromResult(new ChargeOrderReceipt(input.OrderId, Captured: true)),
                    cancellationToken: ct)));
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        #endregion
        return app;
    }
}
