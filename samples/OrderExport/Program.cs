using Strategos.Samples.OrderExport;

if (args is ["--print-definition"])
{
    Console.WriteLine(OrderExportDefinition.CompiledService.PortableJson);
    return 0;
}

if (args is ["--check-definition"])
{
    OrderExportDefinition.VerifyDefinitions();
    return 0;
}

if (args is ["--verify"])
{
    var connection = Environment.GetEnvironmentVariable("STRATEGOS_SAMPLE_POSTGRES");
    if (string.IsNullOrWhiteSpace(connection))
    {
        Console.Error.WriteLine("Set STRATEGOS_SAMPLE_POSTGRES to a disposable PostgreSQL test database.");
        return 2;
    }

    using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
    await ExportVerification.RunAsync(OrderExportDefinition.VerifyDefinitions(), connection, timeout.Token);
    return 0;
}

Console.Error.WriteLine("Usage: dotnet run -- --check-definition | --verify");
return 2;
