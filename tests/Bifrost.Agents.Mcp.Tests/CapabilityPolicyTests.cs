using System.IO.Pipelines;
using System.Security.Claims;
using System.Text.Json;
using Bifrost.Mcp;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace Bifrost.Agents.Mcp.Tests;

public sealed class CapabilityPolicyTests
{
    [Test]
    public async Task BothDirectionsRequireEveryGrantAndPolicyBeforeInvoking()
    {
        var services = new ServiceCollection();
        var first = new Policy();
        var second = new Policy();
        services.AddSingleton<IMcpCapabilityPolicy>(first);
        services.AddSingleton<IMcpCapabilityPolicy>(second);
        var calls = 0;
        var connections = 0;
        var schema = JsonSerializer.SerializeToElement(new { type = "object" });
        services.AddMcpServer().WithBifrostCapabilities([new("report", "Read report", "read", schema, (_, _) =>
        {
            calls++;
            return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { complete = true }));
        })]);
        var peerServices = new ServiceCollection();
        var peerTool = McpServerTool.Create(() => "peer result", new() { Name = "report" });
        peerServices.AddMcpServer().WithTools([peerTool]);
        await using var peerProvider = peerServices.BuildServiceProvider();
        var peers = new List<McpServer>();
        services.AddBifrostMcpClient([new("report", "read")], (sp, actor, token) =>
        {
            connections++;
            var requests = new Pipe();
            var replies = new Pipe();
            var incoming = new StreamServerTransport(requests.Reader.AsStream(), replies.Writer.AsStream(), "peer");
            var peer = McpServer.Create(incoming, peerProvider.GetRequiredService<IOptions<McpServerOptions>>().Value,
                serviceProvider: peerProvider);
            peers.Add(peer);
            _ = peer.RunAsync();
            return ValueTask.FromResult<IClientTransport>(new StreamClientTransport(requests.Writer.AsStream(), replies.Reader.AsStream()));
        });

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var contextServices = scope.ServiceProvider;
        var options = contextServices.GetRequiredService<IOptions<McpServerOptions>>().Value;
        await using var transport = new StreamServerTransport(Stream.Null, Stream.Null, "test");
        await using var server = McpServer.Create(transport, options, serviceProvider: contextServices);
        var principal = new ClaimsPrincipal(new ClaimsIdentity([
            new Claim(ClaimTypes.NameIdentifier, "actor"),
            new Claim(McpClaimsAuthorityResolver.TenantClaim, "tenant"),
            new Claim(McpClaimsAuthorityResolver.GrantClaim, "read")], "test"));
        var authority = new McpAuthority("tenant", "actor", ["read"]);
        var list = new RequestContext<ListToolsRequestParams>(server, new JsonRpcRequest { Method = "tools/list", Id = new(1) }, new())
        { Services = contextServices, User = principal };
        var call = new RequestContext<CallToolRequestParams>(server, new JsonRpcRequest { Method = "tools/call", Id = new(2) }, new() { Name = "report" })
        { Services = contextServices, User = principal };
        var client = contextServices.GetRequiredService<BifrostMcpClient>();
        foreach (var denied in new[] { first, second })
        {
            denied.Allow = false;
            await Assert.That((await (options.Handlers.ListToolsHandler ?? throw new InvalidOperationException("Expected non-null value."))(list, default)).Tools.Count).IsEqualTo(0);
            await Assert.ThrowsAsync<McpProtocolException>(async () => await (options.Handlers.CallToolHandler ?? throw new InvalidOperationException("Expected non-null value."))(call, default));
            await Assert.That((await client.ListToolsAsync(authority)).Count).IsEqualTo(0);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => client.InvokeAsync(authority, "report"));
            denied.Allow = true;
        }

        await Assert.That(calls).IsEqualTo(0);
        await Assert.That(connections).IsEqualTo(0);
        await Assert.That((await options.Handlers.ListToolsHandler!(list, default)).Tools.Single().Name).IsEqualTo("report");
        await options.Handlers.CallToolHandler!(call, default);
        await Assert.That(calls).IsEqualTo(1);
        try
        {
            var names = await client.ListToolsAsync(authority);
            await Assert.That(names.Single().Name).IsEqualTo("report");
            var answer = await client.InvokeAsync(authority, "report");
            await Assert.That(answer.Content.OfType<TextContentBlock>().Single().Text).IsEqualTo("peer result");
        }
        finally
        {
            foreach (var peer in peers) await peer.DisposeAsync();
        }

        await Assert.That(connections).IsEqualTo(2);
    }

    [Test]
    public async Task CatalogRefusesAnAdditionalSdkToolInEitherRegistrationOrder()
    {
        foreach (var catalogFirst in new[] { true, false })
        {
            var services = new ServiceCollection();
            var builder = services.AddMcpServer();
            var sdkTool = McpServerTool.Create(() => "plain", new() { Name = "plain" });
            if (catalogFirst) builder.WithBifrostCapabilities([]);
            builder.WithTools([sdkTool]);
            if (!catalogFirst) builder.WithBifrostCapabilities([]);
            await using var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<IOptions<McpServerOptions>>();
            Assert.Throws<OptionsValidationException>(() => _ = options.Value);
        }
    }

    private sealed class Policy : IMcpCapabilityPolicy
    {
        public bool Allow { get; set; } = true;

        public ValueTask<bool> AuthorizeAsync(McpCapabilityRequest request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(Allow && request.Authority.ActorId == "actor" && request.Authority.TenantId == "tenant");
    }
}
