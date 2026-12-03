using System.Text.Json;
using System.Text.Json.Nodes;

using Strategos.Durable.Workflow.Recovery;

namespace Strategos.Durable.Tests;

[ControllerRecoveryFenceTests.ShellRequired]
public sealed class ControllerRecoveryFenceTests
{
    private static readonly RecoveryFenceEvidence Evidence = new(new("fixture-a", 4), "immutable-fence", "certified-point",
        new DateTimeOffset(2026, 11, 1, 6, 0, 0, TimeSpan.Zero));

    [Test]
    public async Task VerifiesExactRecordedEvidenceThroughTheReadOnlyControllerVerb()
    {
        using var fixture = new ControllerFenceFixture();
        fixture.Write(ControllerFenceFixture.Observation(Evidence));
        await Assert.That(await fixture.Authority().VerifyRevocationAsync(Evidence, CancellationToken.None)).IsTrue();
        using var wire = JsonDocument.Parse(File.ReadAllText(fixture.RequestPath));
        var request = wire.RootElement;
        await Assert.That(request.GetProperty("installation").GetString()).IsEqualTo("fixture-a");
        await Assert.That(request.GetProperty("previous_epoch").GetInt64()).IsEqualTo(4);
        await Assert.That(request.GetProperty("evidence_id").GetString()).IsEqualTo("immutable-fence");
        await Assert.That(request.GetProperty("restore_point_id").GetString()).IsEqualTo("certified-point");
        await Assert.That(request.GetProperty("restore_point").GetDateTimeOffset()).IsEqualTo(Evidence.RestorePoint);
    }

    [Test]
    public async Task RefusesAnUnprovenFenceEvenWhenTheControllerSucceeds()
    {
        using var fixture = new ControllerFenceFixture();
        var authority = fixture.Authority();
        foreach (var (field, value) in new (string, object)[]
        {
            ("contract", "other"), ("installation", "foreign"), ("previous_epoch", 3), ("fenced_epoch", 6),
            ("evidence_id", "different-fence"), ("restore_point_id", "different-point"), ("restore_point", Evidence.RestorePoint.AddSeconds(1)),
            ("writer_route_closed", false), ("former_writer_fenced", false), ("old_database_sessions_revoked", false),
            ("old_database_credentials_revoked", false),
            ("old_ingress_credentials_revoked", false), ("old_scheduler_credentials_revoked", false), ("old_worker_credentials_revoked", false),
            ("old_callback_credentials_revoked", false), ("old_publisher_credentials_revoked", false), ("restore_point_verified", false),
        })
        {
            var observation = ControllerFenceFixture.Observation(Evidence);
            observation[field] = JsonSerializer.SerializeToNode(value);
            fixture.Write(observation);
            await Assert.That(await authority.VerifyRevocationAsync(Evidence, CancellationToken.None)).IsFalse();
        }

        var incomplete = ControllerFenceFixture.Observation(Evidence);
        incomplete.Remove("old_worker_credentials_revoked");
        fixture.Write(incomplete);
        await Assert.That(await authority.VerifyRevocationAsync(Evidence, CancellationToken.None)).IsFalse();
    }

    [Test]
    public async Task RefusesAmbiguousUnboundedAndUnsuccessfulControllerOutput()
    {
        using var fixture = new ControllerFenceFixture();
        var observation = ControllerFenceFixture.Observation(Evidence).ToJsonString();
        var authority = fixture.Authority();
        foreach (var output in new[] { "not-json", "null", observation.Insert(1, "\"installation\":\"fixture-a\","), observation + new string(' ', 16 * 1024) })
        {
            fixture.Write(output);
            await Assert.That(await authority.VerifyRevocationAsync(Evidence, CancellationToken.None)).IsFalse();
        }

        fixture.Write(observation);
        await Assert.That(await fixture.Authority("cat \"$2\"; exit 5").VerifyRevocationAsync(Evidence, CancellationToken.None)).IsFalse();
        var hanging = fixture.Authority("exec sleep 15", TimeSpan.FromMilliseconds(150));
        await Assert.That(await hanging.VerifyRevocationAsync(Evidence, CancellationToken.None)).IsFalse();
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));
        var cancellable = fixture.Authority("exec sleep 15");
        await Assert.ThrowsAsync<OperationCanceledException>(() => cancellable.VerifyRevocationAsync(Evidence, cancel.Token).AsTask());
    }

    public sealed class ShellRequiredAttribute() : SkipAttribute("Requires the POSIX controller test fixture")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) => Task.FromResult(!File.Exists("/bin/sh"));
    }
}

internal sealed class ControllerFenceFixture : IDisposable
{
    private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("strategos-controller-fence-");

    public string RequestPath => Path.Combine(this.directory.FullName, "request.json");

    private string ResponsePath => Path.Combine(this.directory.FullName, "response.json");

    public ControllerRecoveryFenceAuthority Authority(string command = "cat \"$2\"", TimeSpan? timeout = null) =>
        new("/bin/sh", this.Arguments("observe-runtime-fence", command), timeout);

    public ControllerRecoveryReconciliationAuthority ScopeAuthority(PostgresRecoveryRuntimeGate gate,
        string command = "cat \"$2\"", TimeSpan? timeout = null) =>
        new(gate, "/bin/sh", this.Arguments("observe-runtime-scope", command), timeout);

    private string[] Arguments(string verb, string command) =>
        ["-c", "[ \"$3\" = \"$4\" ] && cat > \"$1\" || exit 9; " + command, "fixture", this.RequestPath, this.ResponsePath, verb];

    public void Write(string response) => File.WriteAllText(this.ResponsePath, response);

    public void Write(JsonObject response) => this.Write(response.ToJsonString());

    public static JsonObject Observation(RecoveryFenceEvidence evidence) => new()
    {
        ["contract"] = "strategos-runtime-fence/v1",
        ["installation"] = evidence.Epoch.Installation,
        ["previous_epoch"] = evidence.Epoch.Value,
        ["fenced_epoch"] = evidence.Epoch.Value + 1,
        ["evidence_id"] = evidence.EvidenceId,
        ["restore_point_id"] = evidence.RestorePointId,
        ["restore_point"] = evidence.RestorePoint,
        ["writer_route_closed"] = true,
        ["former_writer_fenced"] = true,
        ["old_database_sessions_revoked"] = true,
        ["old_database_credentials_revoked"] = true,
        ["old_ingress_credentials_revoked"] = true,
        ["old_scheduler_credentials_revoked"] = true,
        ["old_worker_credentials_revoked"] = true,
        ["old_callback_credentials_revoked"] = true,
        ["old_publisher_credentials_revoked"] = true,
        ["restore_point_verified"] = true,
    };

    public void Dispose() => this.directory.Delete(recursive: true);
}
