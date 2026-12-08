# LevelUp.Bifrost.Agents.Mcp

Model Context Protocol adapter for `LevelUp.Bifrost.Agents`. Provides the `McpToolSource` `IToolSource` implementation that wraps `ModelContextProtocol.Client` so Bifrost agents can consume external MCP servers as skill providers.

This package is separate from `LevelUp.Bifrost.Agents` by design: the core agents package stays free of MCP dependencies (port/adapter separation).

## Status

Preview — tracks the 2026-07-28 MCP specification.

For a tenant-scoped connection, use `McpToolSource.ForScopedPeer`. Supply a transport factory that authenticates the tenant and actor for the expected server. Give the source the expected server name and version.

Pin the input and output schemas for every import with `McpApprovedTool`. Supply deterministic validators for those schemas. The source rechecks the peer, tool schemas, and live grant before invocation. It returns structured output after validation.

Create a new source when the connection's authority changes. Existing callers that trust a full peer catalog can use `ForHttpEndpoint`. Pass your own `HttpClient`, for example one from `IHttpClientFactory` with an authentication handler, when the endpoint needs credentials. The source never disposes it.
