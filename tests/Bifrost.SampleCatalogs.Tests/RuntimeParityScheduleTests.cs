using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Samples.RuntimeParity;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.SampleCatalogs.Tests;

public sealed class RuntimeParityScheduleTests
{
    [Test]
    [Arguments(9, 0, "73297ea90f7392c712f288e7ed43f09ea0cd8b86e545245400e305ec43ad8a8f", "c72febcdfd7897d4314b630ffd1c95d8f96ee39bbe4f602850a3ffc408117bfa")]
    [Arguments(23, 30, "674ffb121b90f5401703cc49c2847109a8217378f8d4a9a9ff8707f60a6166e7", "b2caed32a80494152d5665e106f9e47fb47099afddaae4bbd8abcf3f4e978440")]
    public async Task InstallationMatchesOriginalExecutableAndFluentGraph(int hours, int minutes, string digest, string rolesHash)
    {
        var anchor = new DateTimeOffset(2025, 3, 8, hours, minutes, 0, TimeSpan.Zero);
        var actual = RuntimeParityCatalog.Compile(anchor);
        var fluent = Service.Create("runtime-parity");
        var pool = fluent.Pool("reports").OrderBy(PoolOrdering.TenantRotationRelaxedPriority).PerTenantConcurrency(1);
        var job = fluent.Job("report", 1, new Schema<string>("report.document"), new Schema<string>("report.digest"))
            .In(pool).Handler("report.run");
        fluent.Schedule("daily-report", 1, job, CadenceDefinition.Once(anchor.AddHours(1))).Input("report.input", Project);
        var expected = ServiceCompiler.Compile(fluent.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(actual.PortableJson).IsEqualTo(expected.PortableJson);
        await Assert.That(actual.Digest).IsEqualTo(digest);
        await Assert.That(actual.Dispatcher.Schedules.Single().Cadence.At).IsEqualTo(anchor.AddHours(1));
        await Assert.That(RuntimeParityCatalog.Compile(anchor.ToOffset(TimeSpan.FromHours(9))).PortableJson).IsEqualTo(actual.PortableJson);
        var artifacts = FixedCatalogParityTests.RoleOutputs(actual);
        await Assert.That(artifacts).IsEquivalentTo(FixedCatalogParityTests.RoleOutputs(expected), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        var bytes = Encoding.UTF8.GetBytes(string.Join('\n', artifacts.Select(a => a.Json)));
        await Assert.That(Convert.ToHexStringLower(SHA256.HashData(bytes))).IsEqualTo(rolesHash);
    }

    [Test]
    public async Task AutomaticallyDeliversOneReportAtTheInstalledInstant()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var anchor = new DateTimeOffset(2025, 3, 8, 23, 30, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(anchor);
        var compiled = RuntimeParityCatalog.Compile(anchor);
        var job = RuntimeParityCatalog.Report.ToTypedJob();
        var inputs = new ConcurrentQueue<string>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, RuntimeParityCatalog.Report.HandlerKey, (_, input, _) =>
            {
                inputs.Enqueue(input);
                return ValueTask.FromResult(input);
            }).Build();
        var bindings = new LocalScheduleBindings(compiled.Dispatcher,
            [LocalScheduleBinding.Create(RuntimeParityCatalog.ScheduleKey, RuntimeParityCatalog.Projection, job, RuntimeParityCatalog.Project)]);
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            new Dictionary<string, LocalPoolLimits> { [RuntimeParityCatalog.Reports.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
            clock, schedules: bindings);
        var journal = new InMemoryWorkflowScheduleJournal(new());
        var scope = new ScheduleScope(RuntimeParityCatalog.ServiceId, "tenant", RuntimeParityCatalog.ScheduleKey);
        await journal.RegisterAsync(new(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest, anchor,
            TimeSpan.Zero, TimeSpan.FromMinutes(5)), ct);
        var harness = new LocalSchedulerHarness(new(journal, dispatcher, bindings, clock));
        await harness.AdvanceAsync(TimeSpan.FromMinutes(59), ct);
        await Assert.That(inputs.Count).IsEqualTo(0);
        await harness.AdvanceAsync(TimeSpan.FromMinutes(1), ct);
        await Assert.That(inputs.ToArray()).IsEquivalentTo(new[] { "A one-page document" });
        await harness.AdvanceAsync(TimeSpan.FromDays(2), ct);
        await Assert.That(inputs.Count).IsEqualTo(1);
        await Assert.That(((await journal.ReadScheduleAsync(scope, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).NextAt).IsNull();
    }

    private static string Project(ScheduleOccurrence _) => "A one-page document";
}
