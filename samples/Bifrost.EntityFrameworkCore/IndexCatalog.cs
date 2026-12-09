using System.Globalization;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.EntityFrameworkCore;

[Service("ef-index")]
internal static partial class IndexCatalog
{
    internal const string DocumentId = "document-id";

    internal static Pool Documents { get; } = new("documents")
    {
        PerTenantConcurrency = 2,
        FairnessKey = new PoolKeySelector<IndexDocument>("ef-index.request", DocumentKey),
    };

    internal static Job<IndexDocument, IndexResult> Index { get; } = new("index", 1)
    {
        InputSchema = "ef-index.request",
        ResultSchema = "ef-index.result",
        Pool = Documents,
        HandlerKey = "ef-index.handler",
    };

    [Binding(DocumentId)]
    internal static string DocumentKey(IndexDocument work) => work.DocumentId.ToString(CultureInfo.InvariantCulture);
}
