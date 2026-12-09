using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Samples.RuntimeParity;

[Service(ServiceId)]
internal static partial class RuntimeParityCatalog
{
    internal const string ServiceId = "runtime-parity";
    internal const string ScheduleKey = "daily-report";
    internal const string Projection = "report.input";
    internal const string Document = "A one-page document";

    internal static Pool Reports { get; } = new("reports")
    {
        Ordering = PoolOrdering.TenantRotationRelaxedPriority,
        PerTenantConcurrency = 1,
    };

    internal static Job<string, string> Report { get; } = new("report", 1)
    {
        InputSchema = "report.document",
        ResultSchema = "report.digest",
        Pool = Reports,
        HandlerKey = "report.run",
    };

    internal static InstallRelativeSchedule<string> DailyReport { get; } = new(ScheduleKey, 1)
    {
        Target = Report,
        OnceAfterInstall = TimeSpan.FromHours(1),
        Input = Project,
    };

    [Binding(Projection)]
    internal static string Project(ScheduleOccurrence _) => Document;
}
