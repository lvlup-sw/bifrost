using Marten;
using Strategos.Durable.Hosting;

namespace Strategos.Durable.Tests;

public sealed class MartenDefinitionTests
{
    [Test]
    public async Task StandaloneDefinitionMatchesNativeSchemaAndDocumentIndex()
    {
        const string connection = "Host=localhost;Database=unused;Username=unused";
        using var native = DocumentStore.For(store =>
        {
            store.Connection(connection);
            store.DatabaseSchemaName = "invoices";
            store.Schema.For<Invoice>().DocumentAlias("invoice").Index(invoice => invoice.Amount);
        });
        var definition = new MartenDefinition("invoices")
        {
            Documents = [new Document<Invoice>(mapping => mapping.DocumentAlias("invoice").Index(invoice => invoice.Amount))],
        };
        using var declared = DocumentStore.For(store =>
        {
            store.Connection(connection);
            definition.Apply(store);
        });
        var actual = declared.Storage.ToDatabaseScript();
        await Assert.That(actual).IsEqualTo(native.Storage.ToDatabaseScript());
        await Assert.That(actual).Contains("invoices.mt_doc_invoice");
        await Assert.That(actual).Contains("mt_doc_invoice_idx_amount");
    }

    public sealed record Invoice(Guid Id, decimal Amount);
}
