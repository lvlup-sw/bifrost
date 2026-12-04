using Strategos.Services;

[Service("installed-one-job")]
public static partial class InstalledRenderer
{
    public const string Dependency = "installed-renderer";

    public static void Define(ServiceBuilder service)
    {
        var pool = service.Pool("logical");
        service.Job("double", 1, new Schema<int>("number"), new Schema<int>("number"))
            .In(pool).Handler("double.execute").RequiresDependency(Dependency)
            .RetryDurableStandaloneAttempts(2, TimeSpan.FromSeconds(1));
    }
}
