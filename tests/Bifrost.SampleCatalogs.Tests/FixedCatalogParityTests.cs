using System.Security.Cryptography;
using System.Text;
using AgenticCoder;
using ContentPipeline;
using MultiModelRouter;
using Bifrost.AgentFramework;
using Bifrost.EntityFrameworkCore;
using Bifrost.ManagedWork;
using Bifrost.RelaxedDispatch;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.EntityFrameworkCore;

namespace Bifrost.SampleCatalogs.Tests;

public sealed class FixedCatalogParityTests
{
    // Hashes captured from the seven original executables at PR #351 commit 4ae7200.
    [Test]
    [Arguments("agentic-coder", "c20f46d0a5b4f6108f516f41ecaa1b82ad123afcf86e69a23055e0a0c3176ad0",
        "6f68b794fc13ef6915c1f86777b60f64aa4f71c4729d6e5354a1904fb92c52ac")]
    [Arguments("content-pipeline", "dd6085ca5932d602acf1fbd00ef2583a30ca321a87bcf76f9f2c461a4c012842",
        "184e12259232d09539d404398701176e102c9f579eaef73e9caacb67f40fb813")]
    [Arguments("multi-model-router", "2426ac3ea115f48776d0d864c2a2c1b283bc98355e5856f93ca3d32eab9c69dd",
        "c34d0be7a5e7cd1489c994695ee3def48a3d15c55ae8245b914eb4a4bafe9532")]
    [Arguments("agent-turns", "97ad02cbd63e06afae2d63d0e8ca9c1c87b4dea69c19641905088f9c52ddc21a",
        "43bef09ceb4a6aece934454dc808fd4305e6d3ed4b597577c72f89db83587102")]
    [Arguments("ef-index", "3f958ba804a6da5d6998430813b312063f305f5c266fdde928b9cb980250f773",
        "65131f79e366bc1d8c71b1a778671e741055038d83f450538e6b3f27e936e9eb")]
    [Arguments("managed-work", "43708a7234cc27bf4f58defd267283a251df2eb530a5c531087638a5826b9b2f",
        "94ab6f402a5eac8005c3c8fe9002b51c6afd4dbc8b22f0ce2e87e4632b9dd714")]
    [Arguments("relaxed-dispatch", "b8ea987c2402d3c385567f59d819d25192f3c30527a912c2a4bbce5ce6ab6d22",
        "42e4764fa4f53e40b8184e46985013824dae71449c554128135165005bd6b1c4")]
    public async Task SampleMatchesFluentCatalogAndHistoricalBytes(string sample, string graphHash, string rolesHash)
    {
        var (actual, declaration) = sample switch
        {
            "agentic-coder" => (ServiceCompiler.Compile(CoderCatalog.CompiledService.Graph with { Workflows = [] }).Service!,
                FluentCatalogs.AgenticCoder()),
            "content-pipeline" => (ContentCatalog.CompiledService, FluentCatalogs.ContentPipeline()),
            "multi-model-router" => (RouterCatalog.CompiledService, FluentCatalogs.MultiModelRouter()),
            "agent-turns" => (AgentTurnCatalog.CompiledService, FluentCatalogs.AgentFramework()),
            "ef-index" => (IndexCatalog.CompiledService, FluentCatalogs.EntityFrameworkCore()),
            "managed-work" => (ServiceCompiler.Compile(ManagedWorkCatalog.CompiledService.Graph with
            {
                Workflows = [],
                Jobs = [ManagedWorkCatalog.CompiledService.Graph.Jobs.Single() with { Recovery = JobRecovery.Reconcile }],
            }).Service!, FluentCatalogs.ManagedWork()),
            "relaxed-dispatch" => (DispatchCatalog.CompiledService, FluentCatalogs.RelaxedDispatch()),
            _ => throw new ArgumentOutOfRangeException(nameof(sample)),
        };
        var compilation = ServiceCompiler.Compile(declaration.Build());
        var fluent = compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
        await Assert.That(actual.PortableJson).IsEqualTo(fluent.PortableJson);
        await Assert.That(actual.Digest).IsEqualTo(fluent.Digest);
        await Assert.That(Hash(actual.PortableJson)).IsEqualTo(graphHash);

        var expectedArtifacts = RoleOutputs(fluent);
        var artifacts = RoleOutputs(actual);
        foreach (var (name, json) in artifacts)
        {
            await Assert.That(json).IsEqualTo(expectedArtifacts.Single(a => a.Name == name).Json).Because(name);
        }

        await Assert.That(Hash(string.Join('\n', artifacts.Select(a => a.Json)))).IsEqualTo(rolesHash);
    }

    [Test]
    public async Task ManagedWorkDeclaresIdempotentRecoveryAndRejectsConflictingInput()
    {
        var graph = ManagedWorkCatalog.CompiledService.Graph;
        await Assert.That(graph.Jobs.Single().Recovery).IsEqualTo(JobRecovery.Idempotent);
        await Assert.That(graph.Workflows.Single().Key.Name).IsEqualTo("index");

        await using var connection = new Microsoft.Data.Sqlite.SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<SampleStore>().UseSqlite(connection).Options;
        await using var store = new SampleStore(options);
        await store.Database.EnsureCreatedAsync();
        var handler = new StoreEffect(store, OfflineAgent.Create(), new FaultInjection("none"));
        var input = new DurableWork("operation", ManagedWorkCatalog.Tenant, "original");
        await Assert.That(await handler.HandleAsync(input, default)).IsEqualTo(input.OperationId);
        await Assert.That(await handler.HandleAsync(input, default)).IsEqualTo(input.OperationId);
        await Assert.ThrowsAsync<InvalidOperationException>(() => handler.HandleAsync(input with { Text = "changed" }, default).AsTask());
        await Assert.That(await store.Effects.SingleAsync()).IsEqualTo(new Effect(input.OperationId, "original", "Indexed original"));
    }

    [Test]
    public async Task CoderWorkflowMatchesIndependentPortableDeclarationInAllRoles()
    {
        var actual = CoderCatalog.CompiledService;
        var expected = ServiceCompiler.Compile(FluentCatalogs.CoderWorkflow().Build()).Service!;
        await Assert.That(actual.PortableJson).IsEqualTo(expected.PortableJson);
        await Assert.That(actual.Digest).IsEqualTo(expected.Digest);
        await Assert.That(RoleOutputs(actual)).IsEquivalentTo(RoleOutputs(expected), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(actual.Digest).IsEqualTo("05e7b41b6f01f3e64803789393287eacd86812d7cbb4cc3f0d416079c7cad808");
        await Assert.That(Hash(string.Join('\n', RoleOutputs(actual).Select(a => a.Json))))
            .IsEqualTo("01e51745c5c94db587cccd6f3c46a83dc14bc73162c5fe62884735dde9d0eed9");
    }

    internal static (string Name, string Json)[] RoleOutputs(CompiledService service) =>
    [
        ("Coordinator manifest", RoleArtifacts.Write(service.Coordinator)),
        ("Coordinator requirements", RoleArtifacts.Write(RoleArtifacts.Requirements(service.Coordinator))),
        ("Coordinator jobs", RoleArtifacts.Write(service.JobsFor(ServiceRole.Coordinator))),
        ("Dispatcher manifest", RoleArtifacts.Write(service.Dispatcher)),
        ("Dispatcher requirements", RoleArtifacts.Write(RoleArtifacts.Requirements(service.Dispatcher))),
        ("Dispatcher jobs", RoleArtifacts.Write(service.JobsFor(ServiceRole.Dispatcher))),
        ("Worker manifest", RoleArtifacts.Write(service.Worker)),
        ("Worker requirements", RoleArtifacts.Write(RoleArtifacts.Requirements(service.Worker))),
        ("Worker jobs", RoleArtifacts.Write(service.JobsFor(ServiceRole.Worker))),
    ];

    private static string Hash(string json) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(json)));
}
