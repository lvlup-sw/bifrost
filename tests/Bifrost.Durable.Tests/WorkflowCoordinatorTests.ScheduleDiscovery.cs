using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // The wake cursor advances as soon as positions are recorded. A descriptor still points at the first unacknowledged fire.
    // Keep this service's other calendars out of the delivery selection.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ScheduleDiscoveryReturnsScopedSnapshotsAndAcknowledgedCheckpoints(bool durable)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        var service = "discovery-" + Guid.NewGuid().ToString("N");
        const string tenant = "tenant-test";
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var interval = TimeSpan.FromSeconds(1);
        var baseCadence = CadenceDefinition.Every(interval);
        WorkflowSchedule Calendar(string key, CadenceDefinition cadence) => new(new(service, tenant, key),
            new(key, 1, new("export", 1), cadence, "UTC", MissedOccurrencePolicy.Replay, 10,
                new("project", [PlatformSchemas.Occurrence], "job-input")), new string('a', 64), now, TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5));
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        var registrations = new ServiceCollection();
        var callback = new DiscoveryCadence();
        registrations.AddBifrostScheduleCadence(_ => callback);
        using var services = registrations.BuildServiceProvider();
        var cadences = services.GetRequiredService<WorkflowScheduleCadences>();
        var limits = new WorkflowScheduleLimits { SchedulesPerService = 100, SchedulesPerTenant = 99 };
        IWorkflowScheduleAdministration store = durable ? new PostgresWorkflowScheduleJournal(db, null, null, null, limits, cadences) :
            new InMemoryWorkflowScheduleJournal(limits, cadences);
        if (store is PostgresWorkflowScheduleJournal postgres) await postgres.InitializeAsync(ct);
        var worker = (IWorkflowScheduleJournal)store;
        var access = new DiscoveryAccess(service);
        await using var host = await StartCalendar(store, access, ct);
        using var http = ConnectCalendar(host, "operator-fixture");
        using var httpReader = ConnectCalendar(host, "producer-fixture");
        var client = new BifrostClient(http);
        var reader = new BifrostClient(httpReader);
        var query = new ScheduleDiscoveryQueryV1(1, service, tenant);
        var alpha = Calendar("alpha", baseCadence);
        var get = query with { Name = "alpha" };
        await Assert.That((await client.DiscoverSchedulesAsync(query, ct))!.Items).IsEmpty();
        await Assert.That(await client.GetScheduleAsync(service, tenant, "alpha", ct)).IsNull();
        await store.CreateAsync(alpha, ct);
        await store.CreateAsync(Calendar("zulu", CadenceDefinition.Once(now.AddHours(1))), ct);
        for (int i = 0; i < 65; i++)
            await store.CreateAsync(Calendar($"beta-secret-{i:D2}", baseCadence), ct);
        var cron = Calendar("gamma", CadenceDefinition.CronExpression("0 * * * *"));
        await store.CreateAsync(cron, ct);
        await store.CreateAsync(alpha with { Scope = new(service, "other-tenant", "alpha") }, ct);
        var page = (await client.DiscoverSchedulesAsync(query with { Limit = 1 }, ct))!;
        var first = page.Items.Single();
        await Assert.That(await client.GetScheduleAsync(service, tenant, "alpha", ct)).IsEqualTo(first);
        await Assert.That(first.Name).IsEqualTo("alpha");
        await Assert.That(first.State).IsEqualTo("Running");
        await Assert.That(first.IsRunning).IsTrue();
        await Assert.That(first.Cadence).IsEqualTo(new ScheduleCadenceV1("Interval", "UTC", Interval: "00:00:01"));
        await Assert.That(first.LastFiredAt).IsNull();
        await Assert.That(first.NextFireAt).IsEqualTo(now + interval);
        await Assert.That(page.Cursor).IsNotNull();
        var rest = (await client.DiscoverSchedulesAsync(query with { Cursor = page.Cursor }, ct))!;
        await Assert.That(rest.Items.Select(d => d.Name).SequenceEqual(["gamma", "zulu"])).IsTrue();
        await Assert.That(rest.Items[0].Cadence.Cron).IsEqualTo("0 * * * *");
        await Assert.That(rest.Items[1].Cadence.At).IsEqualTo(now.AddHours(1));
        await Assert.That(rest.Cursor).IsNull();
        await Assert.That(await reader.DiscoverSchedulesAsync(query with { Tenant = "other-tenant" }, ct)).IsNull();
        await Assert.That(await client.DiscoverSchedulesAsync(query with { Name = "beta-secret-03" }, ct)).IsNull();
        await Assert.That(async () => await reader.DiscoverSchedulesAsync(query with { Cursor = page.Cursor }, ct)).Throws<HttpRequestException>();
        await Assert.That(async () => await client.DiscoverSchedulesAsync(query with { Cursor = "broken" }, ct)).Throws<HttpRequestException>();
        await Assert.That(await client.DiscoverSchedulesAsync(query with { Service = "other" }, ct)).IsNull();

        var secondAt = now + interval + interval;
        var wake = (await worker.ReadDueAsync(service, secondAt, 10, ct)).Single(w => w.Scope == alpha.Scope);
        await worker.ReconcileAsync(wake, secondAt, ct);
        var firstClaim = (await worker.ClaimAsync(service, secondAt, TimeSpan.FromMinutes(1), ct))!;
        var secondClaim = (await worker.ClaimAsync(service, secondAt, TimeSpan.FromMinutes(1), ct))!;
        await Assert.That(await worker.SettleAsync(secondClaim, ScheduleSettlement.Delivered, secondAt, cancellationToken: ct)).IsTrue();
        var pending = (await client.DiscoverSchedulesAsync(get, ct))!.Items.Single();
        await Assert.That(pending.LastFiredAt).IsNull();
        await Assert.That(pending.NextFireAt).IsEqualTo(now + interval);
        await Assert.That(await worker.SettleAsync(firstClaim, ScheduleSettlement.Delivered, secondAt, cancellationToken: ct)).IsTrue();
        var settled = (await client.DiscoverSchedulesAsync(get, ct))!.Items.Single();
        await Assert.That(settled.LastFiredAt).IsEqualTo(secondAt);
        await Assert.That(settled.NextFireAt).IsEqualTo(secondAt + interval);
        await store.ChangeLifecycleAsync(alpha.Scope, new(1, 0), ScheduleControl.Pause, ct);
        var paused = (await client.DiscoverSchedulesAsync(get, ct))!.Items.Single();
        await Assert.That(paused.State).IsEqualTo("Paused");
        await Assert.That(paused.IsRunning).IsFalse();
        await Assert.That(first.IsRunning).IsTrue();
        await Assert.That(paused.LastFiredAt).IsEqualTo(secondAt);
        var reopened = durable ? new PostgresWorkflowScheduleJournal(db, null, null, null, limits, cadences) : store;
        await using var secondHost = await StartCalendar(reopened, access, ct);
        using var httpAgain = ConnectCalendar(secondHost, "operator-fixture");
        var again = new BifrostClient(httpAgain);
        await Assert.That((await again.DiscoverSchedulesAsync(get, ct))!.Items.Single()).IsEqualTo(paused);
        var jittered = CadenceDefinition.Every(TimeSpan.FromSeconds(2), 0.2, TimeSpan.FromSeconds(1));
        await reopened.ReplaceAsync(new(1, paused.Revision), alpha with { Definition = alpha.Definition with { Generation = 2, Cadence = jittered } }, ct);
        var updated = (await again.DiscoverSchedulesAsync(get, ct))!.Items.Single();
        await Assert.That(updated.State).IsEqualTo("Paused");
        await Assert.That(updated.LastFiredAt).IsEqualTo(secondAt);
        await Assert.That(updated.Cadence).IsEqualTo(new ScheduleCadenceV1("Interval", "UTC", Interval: "00:00:02",
            JitterFraction: "0.2", MinimumSpacing: "00:00:01"));
        access.Revoked = true;
        await Assert.That(await again.DiscoverSchedulesAsync(query with { Cursor = page.Cursor }, ct)).IsNull();
        await Assert.That(await again.DiscoverSchedulesAsync(get, ct)).IsNull();
        access.Revoked = false;
        await reopened.ChangeLifecycleAsync(alpha.Scope, new(2, updated.Revision), ScheduleControl.Remove, ct);
        await Assert.That((await again.DiscoverSchedulesAsync(get, ct))!.Items).IsEmpty();
        await Assert.That((await again.DiscoverSchedulesAsync(query, ct))!.Items.Select(d => d.Name).SequenceEqual(["gamma", "zulu"])).IsTrue();
        await reopened.CreateAsync(alpha with { Definition = alpha.Definition with { Generation = 3 } }, ct);
        var replacement = (await again.DiscoverSchedulesAsync(get, ct))!.Items.Single();
        await Assert.That(replacement.LastFiredAt).IsNull();
        await Assert.That(replacement.IsRunning).IsTrue();
        const string payload = "{\"minutes\":15}";
        var custom = Calendar("custom", CadenceDefinition.Custom("office", 2, payload, TimeSpan.FromMinutes(5)));
        await store.CreateAsync(custom, ct);
        var registered = (await client.DiscoverSchedulesAsync(query with { Name = "custom" }, ct))!.Items.Single();
        await Assert.That(registered.Cadence).IsEqualTo(new ScheduleCadenceV1("Custom", "UTC", MinimumSpacing: "00:05:00",
            RegistrationId: "office", RegistrationVersion: 2, PayloadJson: payload));
        var customDue = registered.NextFireAt!.Value;
        var wakeForCustom = (await worker.ReadDueAsync(service, customDue, 100, ct)).Single(w => w.Scope == custom.Scope);
        callback.Failing = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => worker.ReconcileAsync(wakeForCustom, customDue, ct).AsTask());
        var faulted = (await client.GetScheduleAsync(service, tenant, "custom", ct))!;
        await Assert.That(faulted.State).IsEqualTo("Faulted");
        await Assert.That(faulted.IsRunning).IsFalse();
        await Assert.That(faulted.NextFireAt).IsEqualTo(customDue);
        await Assert.That((await client.GetScheduleAsync(service, tenant, "alpha", ct))!.IsRunning).IsTrue();
        if (durable)
        {
            var healthyBindings = new ServiceCollection();
            healthyBindings.AddBifrostScheduleCadence(_ => new DiscoveryCadence());
            using var peerServices = healthyBindings.BuildServiceProvider();
            var peer = new PostgresWorkflowScheduleJournal(db, null, null, null, limits,
                peerServices.GetRequiredService<WorkflowScheduleCadences>());
            await using var peerHost = await StartCalendar(peer, access, ct);
            using var peerHttp = ConnectCalendar(peerHost, "operator-fixture");
            var peerClient = new BifrostClient(peerHttp);
            await Assert.That((await peerClient.GetScheduleAsync(service, tenant, "custom", ct))!.IsRunning).IsTrue();
            await peer.ReconcileAsync(wakeForCustom, customDue, ct);
        }
        else
        {
            callback.Failing = false;
            await worker.ReconcileAsync(wakeForCustom, customDue, ct);
        }

        await Assert.That((await client.GetScheduleAsync(service, tenant, "custom", ct))!.IsRunning).IsTrue();
    }

    private sealed class DiscoveryCadence : IWorkflowScheduleCadence
    {
        public VersionedKey Key { get; } = new("office", 2);

        public bool Failing { get; set; }

        public void Validate(System.Text.Json.JsonElement payload, TimeSpan minimumSpacing) =>
            ArgumentOutOfRangeException.ThrowIfLessThan(TimeSpan.FromMinutes(payload.GetProperty("minutes").GetInt32()), minimumSpacing);

        public DateTimeOffset? Next(System.Text.Json.JsonElement payload, DateTimeOffset exclusiveAfter) =>
            this.Failing ? throw new InvalidOperationException("Calendar callback failed.") : exclusiveAfter.AddMinutes(payload.GetProperty("minutes").GetInt32());
    }

    private sealed class DiscoveryAccess(string service) : IScheduleOperatorAccess
    {
        public bool Revoked { get; set; }

        public ValueTask<bool> AllowsListingAsync(JobHttpPrincipal actor, string selected, string tenant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(!this.Revoked && selected == service && actor.TenantId == tenant);

        public ValueTask<bool> AllowsAsync(JobHttpPrincipal actor, ScheduleScope scope, ScheduleOperatorRequestV1 command, CancellationToken cancellationToken) =>
            ValueTask.FromResult(!this.Revoked && scope.Service == service && actor.TenantId == scope.Tenant &&
                !scope.Key.StartsWith("beta-secret", StringComparison.Ordinal) && command.Action == ScheduleOperatorActionV1.State);

        public ValueTask<WorkflowSchedule?> FindDefinitionAsync(ScheduleScope scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult<WorkflowSchedule?>(null);
    }
}
