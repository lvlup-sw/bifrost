using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ManagedWork;

[Service("managed-work", Portable = true)]
internal static partial class ManagedWorkCatalog
{
    internal const string DocumentTenant = "document.tenant";

    internal static Pool Documents { get; } = new("documents")
    {
        PerTenantConcurrency = 1,
        FairnessKey = new PoolKeySelector<DurableWork>("document.work", TenantKey),
    };

    internal static Job<DurableWork, string> IndexDocument { get; } = new("index-document", 1)
    {
        InputSchema = "document.work",
        ResultSchema = "document.result",
        Pool = Documents,
        HandlerKey = "document.index",
    };

    [Binding(DocumentTenant)]
    internal static string TenantKey(DurableWork work) => work.Tenant;
}
