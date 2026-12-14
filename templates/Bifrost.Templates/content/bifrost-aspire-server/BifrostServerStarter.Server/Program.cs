using Bifrost.Inspector;
using Bifrost.Server;
using BifrostServerStarter.Catalog;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

if (string.IsNullOrWhiteSpace(builder.Configuration["Kestrel:Endpoints:Http2:Url"]))
{
    builder.WebHost.ConfigureKestrel(kestrel =>
    {
        kestrel.ListenAnyIP(8080, listen => listen.Protocols = HttpProtocols.Http2);
        kestrel.ListenAnyIP(8081, listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
    });
}

string connectionString = builder.Configuration["BIFROST_POSTGRES_CONNECTION"]
    ?? builder.Configuration.GetConnectionString("bifrost-db")
    ?? throw new InvalidOperationException("BIFROST_POSTGRES_CONNECTION or ConnectionStrings:bifrost-db is required.");

builder.Services.AddBifrostServer(connectionString, options =>
{
    if (builder.Environment.IsDevelopment())
    {
        options.UseInsecureDevelopmentDefaults();
    }
});
builder.Services.AddBifrostInspector(ServerOrderCatalog.CompiledService, options =>
{
    options.Title = "Order Fulfillment · Bifrost Server";
});

var app = builder.Build();

app.MapGet("/", () => Results.Redirect("/bifrost"));
app.MapBifrostServer("/bifrost/v1");
app.MapBifrostInspector("/bifrost");

await app.RunAsync();
