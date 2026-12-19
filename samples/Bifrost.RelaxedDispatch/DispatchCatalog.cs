using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.RelaxedDispatch;

[Service("relaxed-dispatch", Portable = true)]
internal static partial class DispatchCatalog
{
    internal const string KeyedPriorityRoute = "sample.keyed-priority-route";

    internal const string KeyedRoute = "sample.keyed-route";

    private const string RequestSchema = "sample.request";

    internal static Pool Requests { get; } = new("requests")
    {
        Ordering = PoolOrdering.TenantRotationRelaxedPriority,
        PerTenantConcurrency = 1,
    };

    internal static Pool Fifo { get; } = new("fifo-baseline")
    {
        Ordering = PoolOrdering.TenantRotation,
    };

    internal static Pool Exact { get; } = new("exact-priority")
    {
        Ordering = PoolOrdering.TenantRotation,
    };

    internal static Pool Keyed { get; } = new("keyed")
    {
        Ordering = PoolOrdering.TenantRotation,
        PerTenantConcurrency = 2,
        FairnessKey = new PoolKeySelector<string>(RequestSchema, ReadKey),
    };

    internal static Pool KeyedPriority { get; } = new("keyed-priority")
    {
        Ordering = PoolOrdering.TenantRotation,
        PerTenantConcurrency = 2,
        FairnessKey = new PoolKeySelector<string>(RequestSchema, ReadPriorityKey),
    };

    internal static Job<string, string> Process { get; } = new("process", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = RequestSchema,
        Pool = Requests,
        HandlerKey = "sample.process",
    };

    internal static Job<string, string> FifoBaseline { get; } = new("fifo-baseline", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = RequestSchema,
        Pool = Fifo,
        HandlerKey = "sample.fifo-baseline",
    };

    internal static Job<string, string> ExactPriority { get; } = new("exact-priority", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = RequestSchema,
        Pool = Exact,
        HandlerKey = "sample.exact-priority",
    };

    internal static Job<string, string> KeyedProbe { get; } = new("keyed", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = RequestSchema,
        Pool = Keyed,
        HandlerKey = "sample.keyed",
    };

    internal static Job<string, string> KeyedPriorityProbe { get; } = new("keyed-priority", 1)
    {
        InputSchema = RequestSchema,
        ResultSchema = RequestSchema,
        Pool = KeyedPriority,
        HandlerKey = "sample.keyed-priority",
    };

    [Binding(KeyedRoute)]
    internal static string ReadKey(string input) => input;

    [Binding(KeyedPriorityRoute)]
    internal static string ReadPriorityKey(string input) => input;
}
