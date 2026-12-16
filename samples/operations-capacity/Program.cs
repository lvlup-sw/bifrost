using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;

if (args.Length is < 2 or > 3)
{
    Console.Error.WriteLine("Usage: capacity <server> <pool> [fairness-key]");
    return 2;
}

using var http = new HttpClient { BaseAddress = new Uri(args[0]) };
if (Environment.GetEnvironmentVariable("BIFROST_READ_TOKEN") is { Length: > 0 } token)
{
    if (http.BaseAddress.Scheme != Uri.UriSchemeHttps) throw new InvalidOperationException("Use HTTPS for bearer authentication.");
    http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
}

var client = new BifrostClient(http);
var snapshot = await client.ObserveAsync(new OperationsQueryV1 { View = "Capacity", Pool = args[1], Key = args.Length == 3 ? args[2] : null });
Console.WriteLine(JsonSerializer.Serialize(snapshot));
return 0;
