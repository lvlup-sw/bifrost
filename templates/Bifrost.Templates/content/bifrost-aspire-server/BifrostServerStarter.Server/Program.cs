using Bifrost.Inspector;
using Bifrost.Server;
using BifrostServerStarter.Catalog;

var builder = WebApplication.CreateBuilder(args);

string connectionString = builder.Configuration["BIFROST_POSTGRES_CONNECTION"]
    ?? builder.Configuration.GetConnectionString("bifrost-db")
    ?? throw new InvalidOperationException("BIFROST_POSTGRES_CONNECTION or ConnectionStrings:bifrost-db is required.");

string? defaultHandlerUrl = builder.Configuration["BIFROST_DEFAULT_HANDLER_URL"];

builder.Services.AddBifrostServer(connectionString, options =>
{
    options.AllowTenantHeaderFallback = builder.Environment.IsDevelopment();
    if (Uri.TryCreate(defaultHandlerUrl, UriKind.Absolute, out var handlerUri))
    {
        options.DefaultHandlerBaseUri = handlerUri;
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
