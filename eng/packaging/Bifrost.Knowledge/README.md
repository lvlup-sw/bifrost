# LevelUp.Bifrost.Knowledge

Scoped ontology queries and actions. Add the storage or embeddings provider selected by the host.

Set `<BifrostAnalyzeOntology>true</BifrostAnalyzeOntology>` in a project that authors domain models to enable the bundled compile-time diagnostics.

## Getting started

Describe a domain object, then register the domain with an object-set provider. The in-memory provider suits tests; `LevelUp.Bifrost.Knowledge.Npgsql` stores objects in PostgreSQL with pgvector.

<!-- snippet: knowledge-domain -->
```csharp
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
```

<!-- snippet: knowledge-register -->
```csharp
services.AddOntology(options =>
{
    options.AddDomain<InvoiceOntology>();
    options.UseObjectSetProvider<InMemoryObjectSetProvider>();
});
```
