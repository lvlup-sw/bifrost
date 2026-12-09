// The getting-started scenario for LevelUp.Bifrost.Inspector: serve the read-only inspector UI for the documents catalog.
// src/Bifrost.Inspector/README.md quotes the snippet below.
using Bifrost.Inspector;
using Microsoft.AspNetCore.Builder;

namespace Bifrost.Scenarios.GettingStarted;

internal static class Inspector
{
    internal static WebApplication Build(WebApplicationBuilder builder)
    {
        // begin-snippet: inspector
        builder.Services.AddBifrostInspector(Documents.CompiledService);

        var app = builder.Build();
        app.MapBifrostInspector("/bifrost");
        // end-snippet
        return app;
    }
}
