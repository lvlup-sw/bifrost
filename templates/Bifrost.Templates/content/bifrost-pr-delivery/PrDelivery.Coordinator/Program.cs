using PrDelivery.Coordinator;

var builder = WebApplication.CreateBuilder(args);
var options = DeliveryHost.ReadOptions(Environment.GetEnvironmentVariable);
DeliveryHost.Configure(builder, options);

var app = builder.Build();
await DeliveryHost.MigrateAsync(app.Services);
DeliveryHost.Map(app);
await app.RunAsync();
