using System.Globalization;

using BifrostWorkflowBench;

using PostgresDispatchBench;

namespace BifrostWolverineBench;

/// <summary>
/// The embedded Bifrost engine with a message transport between a finished run and the outbox of the application. The arms
/// have their own driver, because the other embedded arms must not load Wolverine. The commands are in <see cref="SuiteCommand"/>.
/// </summary>
internal static class Program
{
    private static readonly Dictionary<string, SuiteArm> Arms = new()
    {
        ["bifrost-wolverine-tx-admit-emit"] = SuiteDriver.Arm(static _ => new WolverineOrders()),
        ["bifrost-rabbitmq-tx-admit-emit"] = SuiteDriver.Arm(static cell => new RabbitOrders(cell.Store)),
    };

    public static Task<int> Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        return SuiteCommand.Matches(args)
            ? SuiteCommand.RunWithAsyncLimitsAsync(args, Arms, static profile => SuiteDriver.EffectiveAsync(profile, static _ => new WolverineOrders()))
            : throw new ArgumentException("Usage: BifrostWolverineBench suite-probe|suite-run --store <store.json> --cells <cells.json> --out <file>");
    }
}
