// The getting-started scenario for LevelUp.Bifrost.Knowledge and LevelUp.Bifrost.Mcp: describe a domain, register it,
// and expose it to agents as MCP tools. The package READMEs quote the snippets below.
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.ObjectSets;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios.GettingStarted;

// begin-snippet: knowledge-domain
public sealed class InvoiceOntology : DomainOntology
{
    public override string DomainName => "billing";

    protected override void Define(IOntologyBuilder builder) =>
        builder.Object<Invoice>(invoice =>
        {
            invoice.Key(i => i.Id);
            invoice.Property(i => i.Customer).Required();
            invoice.Property(i => i.Total);
        });
}

// end-snippet

public sealed record Invoice(string Id, string Customer, decimal Total);

internal static class Knowledge
{
    internal static IServiceCollection Register(IServiceCollection services)
    {
        // begin-snippet: knowledge-register
        services.AddOntology(options =>
        {
            options.AddDomain<InvoiceOntology>();
            options.UseObjectSetProvider<InMemoryObjectSetProvider>();
        });
        // end-snippet
        return services;
    }

    internal static IServiceCollection RegisterMcp(IServiceCollection services)
    {
        // begin-snippet: mcp-tools
        services
            .AddOntology(options => options.AddDomain<InvoiceOntology>())
            .AddMcpServer()
            .AddOntologyTools();
        // end-snippet
        return services;
    }
}
