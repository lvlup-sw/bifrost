using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using global::Npgsql;
using Bifrost.Ontology.Configuration;

namespace Bifrost.Ontology.Npgsql.Tests.Provider;

/// <summary>
/// DR-13 (R5, #130): the provider's database entry point is an INJECTED
/// <see cref="NpgsqlDataSource"/> (never an internally-constructed connection /
/// connection string), and the DI wiring documents a <c>Max Auto Prepare</c>
/// posture so the stable relate/unrelate/traversal statements are auto-prepared by
/// Npgsql across the pooled connections — server-side plan caching without the
/// provider having to hold a connection to call <c>PrepareAsync</c> explicitly.
/// </summary>
/// <remarks>
/// These are reflection / DI-configuration assertions — no live database (INV-2).
/// </remarks>
public class DataSourcePostureTests
{
    // The provider's single public constructor must take an NpgsqlDataSource as
    // its DB entry point — injected, not built from a connection string inside
    // the provider. This is what lets the DI layer own pooling, vector mapping,
    // and the Max Auto Prepare posture.
    //
    // No public/instance constructor accepts a raw connection string — the
    // provider never owns connection-string-to-data-source construction.
    [Test]
    public async Task Provider_EntryPoint_IsInjectedNpgsqlDataSource()
    {
        var ctors = typeof(PgVectorObjectSetProvider)
            .GetConstructors(BindingFlags.Public | BindingFlags.Instance);

        await Assert.That(ctors).HasSingleItem();

        var firstParam = ctors[0].GetParameters()[0];
        await Assert.That(firstParam.ParameterType).IsEqualTo(typeof(NpgsqlDataSource));

        var takesConnectionString = ctors.Any(c =>
            c.GetParameters().Any(p => p.ParameterType == typeof(string)));
        await Assert.That(takesConnectionString).IsFalse();
    }

    // The DI shorthand builds the NpgsqlDataSource; it must enable Max Auto
    // Prepare so the stable, repeated relate/traversal statements are prepared
    // (server-side plan cache) transparently across pooled connections. We pin
    // the documented posture by inspecting the data source the DI path builds.
    //
    // The built data source's connection string carries a non-zero
    // Max Auto Prepare (auto-prepare enabled).
    [Test]
    public async Task UsePgVector_ConfiguresMaxAutoPrepare()
    {
        var options = new OntologyOptions();
        options.UsePgVector("Host=localhost;Database=bifrost;Username=u;Password=p");

        var services = new ServiceCollection();
        foreach (var registration in options.ServiceRegistrations)
        {
            registration(services);
        }

        await using var host = services.BuildServiceProvider();
        var dataSource = host.GetRequiredService<NpgsqlDataSource>();

        var csb = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        await Assert.That(csb.MaxAutoPrepare).IsGreaterThan(0);
        await Assert.That(csb.AutoPrepareMinUsages).IsEqualTo(2);
    }

    [Test]
    public async Task UsePgVector_WithBuilderCallback_KeepsThePostureAndAppliesTheHostSettings()
    {
        IServiceProvider? seen = null;
        var options = new OntologyOptions();
        options.UsePgVector(
            "Host=localhost;Database=bifrost;Username=u",
            (services, builder) =>
            {
                seen = services;
                builder.ConnectionStringBuilder.ApplicationName = "ontology-host";
                builder.UsePasswordProvider(static _ => "token", static (_, _) => ValueTask.FromResult("token"));
            });

        var services = new ServiceCollection();
        foreach (var registration in options.ServiceRegistrations)
        {
            registration(services);
        }

        await using var host = services.BuildServiceProvider();
        var dataSource = host.GetRequiredService<NpgsqlDataSource>();

        var csb = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        await Assert.That(csb.MaxAutoPrepare).IsGreaterThan(0);
        await Assert.That(csb.AutoPrepareMinUsages).IsEqualTo(2);
        await Assert.That(csb.ApplicationName).IsEqualTo("ontology-host");
        await Assert.That(seen).IsNotNull();
    }

    [Test]
    public async Task UsePgVector_WithNullBuilderCallback_Throws()
    {
        var options = new OntologyOptions();

        await Assert.That(() => options.UsePgVector("Host=localhost", null!)).Throws<ArgumentNullException>();
    }
}
