using Bifrost.Inspector;
using Bifrost.Server;
using BifrostServerStarter.Catalog;

var builder = WebApplication.CreateBuilder(args);

string connectionString = builder.Configuration["BIFROST_POSTGRES_CONNECTION"]
    ?? builder.Configuration.GetConnectionString("bifrost-db")
    ?? throw new InvalidOperationException("BIFROST_POSTGRES_CONNECTION or ConnectionStrings:bifrost-db is required.");

builder.Services.AddBifrostServer(connectionString);
builder.Services.AddBifrostInspector(ServerOrderCatalog.CompiledService, options =>
{
    options.Title = "Order Fulfillment · Bifrost Server";
});

var app = builder.Build();

app.MapGet("/", () => Results.Redirect("/bifrost"));
app.MapBifrostServer("/bifrost/v1");
app.MapBifrostInspector("/bifrost");

await app.RunAsync();
