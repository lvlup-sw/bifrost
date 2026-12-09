# LevelUp.Bifrost.Mcp

Inbound ontology tools and outbound worker tools over the shared MCP SDK.

Use `WithBifrostCapabilities` to expose a general application tool catalog. Register `IMcpCapabilityPolicy` implementations to govern both incoming requests and calls made with `AddBifrostMcpClient`. Every policy must allow discovery and invocation. Use a separate server for tools registered directly with the SDK.

## Getting started

Register the ontology and add its query and action tools to the MCP server. The tools resolve the ontology graph and object-set providers from the container.

<!-- snippet: mcp-tools -->
```csharp
services
    .AddOntology(options => options.AddDomain<InvoiceOntology>())
    .AddMcpServer()
    .AddOntologyTools();
```
