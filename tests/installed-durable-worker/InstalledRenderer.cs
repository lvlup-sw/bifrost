using Strategos.Services;
using R = Strategos.Services.Routes;

[Service("installed-one-job")]
public static partial class InstalledRenderer
{
    public const string Dependency = "installed-renderer";

    public static R.Pool Logical { get; } = new("logical");

    public static R.Job<int, int> Double { get; } = new("double", 1, "number", "number")
    {
        Pool = Logical,
        HandlerKey = "double.execute",
        Dependency = Dependency,
        StandaloneRetry = new(2, TimeSpan.FromSeconds(1)),
    };
}
