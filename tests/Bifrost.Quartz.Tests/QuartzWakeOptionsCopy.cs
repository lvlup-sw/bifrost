using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Quartz.Tests;

/// <summary>Lets a test build one options value and register it on several hosts.</summary>
internal static class QuartzWakeOptionsCopy
{
    public static IServiceCollection AddBifrostQuartzWake(this IServiceCollection services, QuartzWakeOptions source) =>
        services.AddBifrostQuartzWake(options =>
        {
            options.Service = source.Service;
            options.ConnectionString = source.ConnectionString;
            options.ConfigureDataSource = source.ConfigureDataSource;
            options.DataSourceFactory = source.DataSourceFactory;
            options.WakeInterval = source.WakeInterval;
            options.IdleWaitTime = source.IdleWaitTime;
            options.WakeLimit = source.WakeLimit;
            options.TablePrefix = source.TablePrefix;
            options.CalendarClock = source.CalendarClock;
            options.ProvisionQuartzSchema = source.ProvisionQuartzSchema;
            options.UseRecoveryFence = source.UseRecoveryFence;
        });
}
