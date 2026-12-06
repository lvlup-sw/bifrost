// =============================================================================
// <copyright file="McpToolSourceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.AI;
using Strategos.Agents.Abstractions;
using Strategos.Agents.Diagnostics;
using Strategos.Agents.Exceptions;
using Strategos.Agents.Mcp;

namespace Strategos.Agents.Mcp.Tests;

[Property("Category", "Integration")]
public sealed class McpToolSourceTests
{
    // Point at a closed local port. The MCP handshake (or transport open) must fail.
    // The exception must (a) be AgentMcpException, (b) carry AGAG004, (c) the
    // RedactedEndpoint property must NOT contain any embedded credentials (user:pass).
    [Test]
    public async Task GetToolsAsync_UnreachableEndpoint_ThrowsAgentMcpExceptionWithAGAG004AndRedactedEndpoint()
    {
        var endpointWithCredentials = "http://nobody:secret-token@127.0.0.1:1/mcp";

        var source = McpToolSource.ForHttpEndpoint(new Uri(endpointWithCredentials), TimeSpan.FromSeconds(2));
        await using var _ = source;

        var ex = await Assert.ThrowsAsync<AgentMcpException>(async () =>
            await source.GetToolsAsync(CancellationToken.None));

        await Assert.That(ex!.Diagnostic).IsEqualTo(AgentDiagnostics.AGAG004);
        await Assert.That(ex.RedactedEndpoint).IsNotNull();
        await Assert.That(ex.RedactedEndpoint!.Contains("secret-token")).IsFalse();
        await Assert.That(ex.RedactedEndpoint.Contains("nobody")).IsFalse();
    }

    // DR-7: the MCP adapter implements the generalized IToolSource port.
    [Test]
    public async Task McpToolSource_Implements_IToolSource()
    {
        var source = McpToolSource.ForHttpEndpoint(new Uri("http://127.0.0.1:1/mcp"), TimeSpan.FromSeconds(2));
        await using var _ = source;
        await Assert.That(source is IToolSource).IsTrue();
    }

    [Test]
    public async Task McpToolSource_ImplementsIAsyncDisposable()
    {
        var source = McpToolSource.ForHttpEndpoint(new Uri("http://127.0.0.1:1/mcp"), TimeSpan.FromSeconds(2));
        await Assert.That(source is IAsyncDisposable).IsTrue();
        await source.DisposeAsync();
    }

    // The documented contract is an absolute HTTP/HTTPS URI; a relative URI must
    // fail fast at construction rather than surfacing later as a transport error.
    [Test]
    public async Task ForHttpEndpoint_RelativeUri_ThrowsArgumentException()
    {
        var ex = Assert.Throws<ArgumentException>(() =>
            McpToolSource.ForHttpEndpoint(new Uri("/mcp", UriKind.Relative), TimeSpan.FromSeconds(2)));

        await Assert.That(ex!.ParamName).IsEqualTo("endpoint");
    }

    [Test]
    public async Task ForHttpEndpoint_NonHttpScheme_ThrowsArgumentException()
    {
        var ex = Assert.Throws<ArgumentException>(() =>
            McpToolSource.ForHttpEndpoint(new Uri("ftp://example.com/mcp"), TimeSpan.FromSeconds(2)));

        await Assert.That(ex!.ParamName).IsEqualTo("endpoint");
    }
}
