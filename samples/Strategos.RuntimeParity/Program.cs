using Strategos.Samples.RuntimeParity;
using Strategos.Services;

if (args is not (["memory"] or ["memory", "full"] or ["postgres"] or ["postgres", "full"]))
{
    Console.Error.WriteLine("Usage: dotnet run -- memory|postgres [full]");
    return 2;
}

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var key = new OperationKey(Environment.GetEnvironmentVariable("STRATEGOS_PARITY_REQUEST_ID") ?? Guid.NewGuid().ToString("N"));
var scenario = new ParityScenario(key.Value, args.Length == 2);
if (args[0] == "memory")
{
    await scenario.RunLocalAsync(timeout.Token);
}
else
{
    string connection = Environment.GetEnvironmentVariable("STRATEGOS_PARITY_POSTGRES")
        ?? throw new InvalidOperationException("Set STRATEGOS_PARITY_POSTGRES to a disposable PostgreSQL database connection.");
    await scenario.RunPostgresAsync(connection, timeout.Token);
}

return 0;
