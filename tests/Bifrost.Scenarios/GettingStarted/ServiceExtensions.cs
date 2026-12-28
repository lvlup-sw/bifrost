// Getting-started registrations for the packages that add one service to a host: LevelUp.Bifrost.Durable.Redis,
// LevelUp.Bifrost.Quartz, LevelUp.Bifrost.Caching.Fusion, LevelUp.Bifrost.Knowledge.Embeddings and
// LevelUp.Bifrost.Knowledge.Npgsql. Each package README quotes its snippet; ServiceExtensionTests resolves what can be
// resolved without a server.
using Bifrost.Caching.Fusion;
using Bifrost.Durable.Redis;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Npgsql;
using Bifrost.Quartz;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios.GettingStarted;

internal static class ServiceExtensions
{
    internal static IServiceCollection AddRedisWake(IServiceCollection services, IConfiguration configuration)
    {
        #region redis-wake
        services.AddBifrostDurableRedisWake(options =>
        {
            options.ConnectionString = configuration.GetConnectionString("Redis");
            options.ChannelPrefix = "bifrost:wake:";
            options.CoalesceWindow = TimeSpan.FromMilliseconds(2);
        });
        #endregion
        return services;
    }

    internal static IServiceCollection AddQuartzWake(IServiceCollection services, IConfiguration configuration)
    {
        #region quartz-wake
        services.AddBifrostQuartzWake(options =>
        {
            options.Service = "documents";
            options.ConnectionString = configuration.GetConnectionString("Workflows") ?? throw new InvalidOperationException("Set ConnectionStrings:Workflows in the configuration.");
            options.WakeInterval = TimeSpan.FromSeconds(5);
        });
        #endregion
        return services;
    }

    internal static IServiceCollection AddFusionCache(IServiceCollection services, IConfiguration configuration)
    {
        #region fusion-cache
        services.AddBifrostFusionCache(options =>
        {
            options.DefaultDuration = TimeSpan.FromMinutes(15);
            options.JitterMaxDuration = TimeSpan.FromSeconds(5);
            options.EnableFailSafe = true;
            options.ServiceName = "orders";
            options.RedisConnectionString = configuration.GetConnectionString("Redis");
        });
        #endregion
        return services;
    }

    internal static IServiceCollection AddEmbeddings(IServiceCollection services, IConfiguration configuration)
    {
        #region openai-embeddings
        services.AddOpenAiEmbeddings(options =>
        {
            options.Endpoint = "https://api.openai.com/v1";
            options.ApiKey = configuration["Embeddings:ApiKey"] ?? throw new InvalidOperationException("Set Embeddings:ApiKey in the configuration.");
            options.Model = "text-embedding-3-small";
            options.Dimensions = 1536;
        });
        #endregion
        return services;
    }

    internal static IServiceCollection AddPgVector(IServiceCollection services, IConfiguration configuration)
    {
        #region pgvector-object-sets
        services.AddPgVectorObjectSets(options =>
        {
            options.ConnectionString = configuration.GetConnectionString("Ontology") ?? throw new InvalidOperationException("Set ConnectionStrings:Ontology in the configuration.");
            options.Schema = "ontology";
            options.AutoCreateSchema = true;
            options.IndexType = PgVectorIndexType.Hnsw;
        });
        #endregion
        return services;
    }
}
