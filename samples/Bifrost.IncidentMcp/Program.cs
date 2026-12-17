using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Schema;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

var endpoint = new Uri(Environment.GetEnvironmentVariable("BIFROST_OPERATIONS_URL") ?? throw new InvalidOperationException("Missing operations URL."));
if (endpoint.Scheme != "https" && !(endpoint.IsLoopback && endpoint.Scheme == "http"))
    throw new InvalidOperationException("Use HTTPS for remote operations.");
using var http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false }) { BaseAddress = endpoint };
http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer",
    Environment.GetEnvironmentVariable("BIFROST_OPERATIONS_TOKEN") ?? throw new InvalidOperationException("Missing operations credential."));
var client = new BifrostClient(http);
var builder = Host.CreateApplicationBuilder();
builder.Logging.ClearProviders();
builder.Services.AddMcpServer().WithStdioServerTransport().WithTools(new[]
{
    Read<RunSearchPageV1>("search_runs", "Read a tenant-scoped page of at most 20 runs. Continue with the same status and cursor.", SearchAsync),
    Read<RunTraceV1>("run_trace", "Read up to 200 visits and their launch IDs for an exact run.", TraceAsync),
    Read<FailureDetailV1>("launch_failure", "Read sanitized causes for a failed launch.", FailureAsync),
});
using var host = builder.Build();
await host.RunAsync();

Task<CallToolResult> SearchAsync(CancellationToken cancellationToken, string? status = null, string? cursor = null) =>
    ResultAsync(() => client.SearchRunsAsync(new() { Limit = 20, Status = status, Cursor = cursor, Descending = true }, cancellationToken));

Task<CallToolResult> TraceAsync(string runId, CancellationToken cancellationToken) =>
    ResultAsync(() => client.ReadTraceAsync(new() { RunId = runId }, cancellationToken));

Task<CallToolResult> FailureAsync(string launchId, CancellationToken cancellationToken) =>
    ResultAsync(() => client.ReadFailureAsync(new() { LaunchId = launchId }, cancellationToken));

static McpServerTool Read<T>(string name, string description, Delegate handler)
{
    var schema = JsonSerializerOptions.Default.GetJsonSchemaAsNode(typeof(T));
    schema["type"] = "object";
    schema["properties"]!["_meta"] = new JsonObject { ["type"] = "object" };
    return McpServerTool.Create(handler, new McpServerToolCreateOptions
    {
        Name = name, Description = description, Title = name.Replace('_', ' '), ReadOnly = true,
        Destructive = false, Idempotent = true, OpenWorld = true, UseStructuredContent = true,
        OutputSchema = JsonSerializer.SerializeToElement(schema),
    });
}

static async Task<CallToolResult> ResultAsync<T>(Func<Task<T>> read)
{
    var meta = new JsonObject { ["requestId"] = Guid.NewGuid().ToString("D") };
    try
    {
        var data = JsonSerializer.SerializeToNode(await read())!.AsObject();
        data["_meta"] = meta.DeepClone();
        var bytes = JsonSerializer.SerializeToUtf8Bytes(data);
        if (bytes.Length > 262144) throw new InvalidDataException();
        return new CallToolResult
        {
            ResultType = "complete", Meta = meta, StructuredContent = JsonSerializer.Deserialize<JsonElement>(bytes),
            Content = [new TextContentBlock { Text = "Read completed." }],
        };
    }
    catch (Exception error) when (error is HttpRequestException or JsonException or InvalidDataException)
    {
        return new CallToolResult
        {
            ResultType = "complete", Meta = meta, IsError = true,
            Content = [new TextContentBlock { Text = "Unavailable in this scope or exceeds the read limit." }],
        };
    }
}
