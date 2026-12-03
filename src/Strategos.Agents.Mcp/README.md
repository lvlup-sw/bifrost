# LevelUp.Strategos.Agents.Mcp

Model Context Protocol adapter for `LevelUp.Strategos.Agents`. Provides the `McpToolSource` `IToolSource` implementation that wraps `ModelContextProtocol.Client` so Strategos agents can consume external MCP servers as skill providers.

This package is separate from `LevelUp.Strategos.Agents` by design: the core agents package stays free of MCP dependencies (port/adapter separation).

## Status

Preview — tracks the 2026-07-28 MCP specification.

For a tenant-scoped connection, create the tool source with
`McpToolSource.ForScopedPeer`. Supply a transport factory that binds the
authenticated tenant and actor to the connection. Pass a tool name and
required grant for each import and supply a callback that reads the caller's
current authority. The client checks the connection and current grants before
discovery and before every call. Create a new source when the connection's
authority changes. The `ForHttpEndpoint` overload remains available for existing
callers that trust the entire peer catalog.
