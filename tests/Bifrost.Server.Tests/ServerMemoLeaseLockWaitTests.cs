// =============================================================================
// <copyright file="ServerMemoLeaseLockWaitTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Durable.Hosting;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server.Tests;

/// <summary>
/// The lease cases of the server memo write, for a carrier lease and for a kernel lease (defect B-14, requirement
/// DR-17, invariant U-10).
/// </summary>
/// <remarks>
/// A real server runs one step of a real workflow, so the lease is the row that the server wrote: an intent row
/// for a carrier lease, or the run row with its slot row for a kernel lease. Each case calls the public
/// <see cref="ServerStepStore.WriteFencedMemoAsync"/> with the lease token of that step, on a store that connects
/// as a workload role, and checks the returned status, the memo rows and the lease row. The control cases run the
/// SQL text from before the fix through the same lock-wait case, and that text must insert after the lease
/// expired. A case fails, and never skips, when the database is missing.
/// </remarks>
public sealed class ServerMemoLeaseLockWaitTests
{
    private const string FixedStatement = "WITH carrier_lease AS MATERIALIZED (";
    private const string StatementFromBeforeTheFix = "WITH active_lease AS (";
    private const string EffectLockStatement = "WITH locked AS MATERIALIZED (";
    private const string EffectLockStatementFromBeforeTheFix = "AND lease_expires_at > clock_timestamp()";
    private const string Tenant = "tenant-lease";
    private const string Scope = "lease-run-1";
    private const string WorkflowName = "memo-lease-flow";

    private static readonly AsyncLocal<object?> Marker = new();

    private static double StaleResultsThreshold()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        string path = Path.Combine(directory?.FullName ?? throw new InvalidOperationException("The repository root was not found."), "docs", "operations", "portable-alerts.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var rule = document.RootElement.GetProperty("rules").EnumerateArray()
            .Single(static item => item.GetProperty("name").GetString() == "StaleResults");
        return rule.GetProperty("instrument").GetString() == "bifrost.workflow.stale_results"
            ? rule.GetProperty("threshold").GetDouble()
            : throw new InvalidOperationException("The StaleResults rule reads another instrument.");
    }

    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(4);
    private static readonly TimeSpan LongLease = TimeSpan.FromMinutes(5);

    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AMemoWriteWhoseLeaseExpiresDuringTheLockWaitReturnsStaleLeaseAndInsertsNothing(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, Lease);
        StoredRows before = await bench.ReadRowsAsync();

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            carrierLease ? "server memo, carrier lease" : "server memo, kernel lease",
            FixedStatement,
            async token => (await bench.Store.WriteFencedMemoAsync(bench.Request("during-the-wait"), token)).Status));

        await AssertBlockedUntilTheExpiryPassedAsync(result, FixedStatement, before);
        await Assert.That(StaleWriteViolations(result.RequireOutcome(), before, await bench.ReadRowsAsync())).IsEmpty();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TheMemoSqlFromBeforeTheFixInsertsAfterTheExpiryInTheSameCase(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, Lease);
        StoredRows before = await bench.ReadRowsAsync();

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            carrierLease ? "server memo, carrier lease, SQL from before the fix" : "server memo, kernel lease, SQL from before the fix",
            StatementFromBeforeTheFix,
            token => bench.RunSqlFromBeforeTheFixAsync(bench.Request("during-the-wait"), token)));

        await AssertBlockedUntilTheExpiryPassedAsync(result, StatementFromBeforeTheFix, before);
        StoredRows after = await bench.ReadRowsAsync();
        IReadOnlyList<string> violations = StaleWriteViolations(result.RequireOutcome(), before, after);
        await Assert.That(violations.Count).IsEqualTo(2).Because("the old text passes each earlier check and then fails the case: " + string.Join(" ", violations));
        await Assert.That(result.RequireOutcome()).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(after.Memos.Count).IsEqualTo(before.Memos.Count + 1);
        await Assert.That(after.Memos).Contains("during-the-wait={\"ok\": true}");
        await Assert.That(after.Lease).IsEqualTo(before.Lease);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task OnlyTheLiveFetchHostCanUseTheSignedCallbackLease(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, LongLease);
        string digest = new('a', 64);
        var job = new HandlerJobContractV1
        {
            JobName = "echo", JobVersion = 1, RequestSchemaId = "in", RequestSchemaDigest = digest,
            ResultSchemaId = "out", ResultSchemaDigest = digest,
        };
        var binding = new FetchHandlerBinding { Address = new Uri("https://worker.internal"), Tenant = bench.Claims.Tenant, DeploymentName = "test", Jobs = [job], Callbacks = true };
        var signed = bench.Codec.Mint(bench.Claims with { FetchAttempt = binding.Digest + "." + Guid.NewGuid().ToString("N") });
        var memo = bench.Request("fetch") with { LeaseToken = signed };
        var replacement = bench.NewStore();
        await using (bench.Store.TrackFetch(signed, binding))
        {
            await Assert.That(bench.Store.AdmitsCallback(binding.Query, true, memo.Tenant, signed)).IsTrue();
            await Assert.That(bench.Store.AdmitsCallback(binding.Query, true, "another", signed)).IsFalse();
            await Assert.That(bench.Store.AdmitsCallback(null, false, memo.Tenant, signed)).IsFalse();
            await Assert.That(bench.Store.AdmitsCallback(null, false, memo.Tenant, bench.Request("ordinary").LeaseToken)).IsTrue();
            await Assert.That((await replacement.WriteFencedMemoAsync(memo)).Status).IsEqualTo(LeaseFenceStatus.Forbidden);
            await Assert.That((await bench.Store.WriteFencedMemoAsync(memo)).Status).IsEqualTo(LeaseFenceStatus.Applied);
        }

        await Assert.That((await bench.Store.WriteFencedMemoAsync(memo)).Status).IsEqualTo(LeaseFenceStatus.Forbidden);
        await Assert.That((await bench.Store.WriteFencedMemoAsync(bench.Request("ordinary"))).Status).IsEqualTo(LeaseFenceStatus.Applied);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AMemoWriteUnderALiveLeaseInsertsOneMemoAndReplaysIt(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, LongLease);
        StoredRows before = await bench.ReadRowsAsync();

        var first = await bench.Store.WriteFencedMemoAsync(bench.Request("live"));
        var replay = await bench.Store.WriteFencedMemoAsync(bench.Request("live", """{"ok":false}"""));

        StoredRows after = await bench.ReadRowsAsync();
        await Assert.That(first.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(first.StoredValue!.Value.GetProperty("ok").GetBoolean()).IsTrue();
        await Assert.That(replay.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(replay.StoredValue!.Value.GetProperty("ok").GetBoolean()).IsTrue().Because("the first memo of a key wins");
        await Assert.That(after.Memos.Count).IsEqualTo(before.Memos.Count + 1);
        await Assert.That(after.Lease).IsEqualTo(before.Lease);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AMemoWriteUnderALeaseThatIsExpiredAtEntryReturnsStaleLeaseAndInsertsNothing(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, LongLease);
        await bench.ExpireLeaseAsync();
        StoredRows before = await bench.ReadRowsAsync();

        var written = await bench.Store.WriteFencedMemoAsync(bench.Request("expired"));

        await Assert.That(StaleWriteViolations(written.Status, before, await bench.ReadRowsAsync())).IsEmpty();
    }

    /// <summary>
    /// The alert rule StaleResults reads <c>bifrost.workflow.stale_results</c>. A write under a live lease adds nothing, and
    /// each write under an expired lease adds one, so that more than the threshold of the rule in
    /// <c>docs/operations/portable-alerts.json</c> raises it. Only the measurements of this test count: the listener
    /// takes a measurement that is recorded in the async flow of the test.
    /// </summary>
    /// <remarks>Broken control, run by hand: with the counter taken out of the stale return of the memo write, the count stays zero and the test fails.</remarks>
    [Test]
    public async Task AStaleMemoWriteCountsOneStaleResultAndAMoreThanTheThresholdRaisesTheAlert()
    {
        double threshold = StaleResultsThreshold();
        long counted = 0;
        var mine = new object();
        Marker.Value = mine;
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Name == "bifrost.workflow.stale_results")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) =>
        {
            if (ReferenceEquals(Marker.Value, mine))
            {
                Interlocked.Add(ref counted, value);
            }
        });
        listener.Start();

        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        var live = await bench.Store.WriteFencedMemoAsync(bench.Request("live"));
        await Assert.That(live.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(Interlocked.Read(ref counted)).IsEqualTo(0L);

        await bench.ExpireLeaseAsync();
        int writes = (int)threshold + 1;
        for (int index = 0; index < writes; index++)
        {
            var stale = await bench.Store.WriteFencedMemoAsync(bench.Request("expired-" + index.ToString(CultureInfo.InvariantCulture)));
            await Assert.That(stale.Status).IsEqualTo(LeaseFenceStatus.StaleLease);
        }

        await Assert.That(Interlocked.Read(ref counted)).IsEqualTo(writes);
        await Assert.That((double)Interlocked.Read(ref counted)).IsGreaterThan(threshold);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AMemoWriteAfterAnotherOwnerTookTheLeaseReturnsStaleLeaseAndInsertsNothing(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, LongLease);
        await bench.ReplaceOwnerAsync();
        StoredRows before = await bench.ReadRowsAsync();

        var written = await bench.Store.WriteFencedMemoAsync(bench.Request("replaced"));

        await Assert.That(StaleWriteViolations(written.Status, before, await bench.ReadRowsAsync())).IsEmpty();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AMemoWriteWithAWrongGenerationWorkOrScopeInsertsNothing(bool carrierLease)
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease, LongLease);
        StoredRows before = await bench.ReadRowsAsync();
        ScopedLeaseTokenClaims[] staleClaims =
        [
            bench.Claims with { Generation = bench.Claims.Generation + 1 },
            bench.Claims with { WorkId = Guid.CreateVersion7() },
            bench.Claims with { InvocationId = Guid.CreateVersion7() },
            bench.Claims with { LeaseId = Guid.CreateVersion7() },
            bench.Claims with { Tenant = Tenant + "-other" },
        ];

        foreach (ScopedLeaseTokenClaims claims in staleClaims)
        {
            ServerMemoWriteRequest request = bench.Request("mismatch") with { Tenant = claims.Tenant, LeaseToken = bench.Codec.Mint(claims) };
            var written = await bench.Store.WriteFencedMemoAsync(request);
            await Assert.That(StaleWriteViolations(written.Status, before, await bench.ReadRowsAsync())).IsEmpty();
        }

        var otherEffectScope = await bench.Store.WriteFencedMemoAsync(bench.Request("mismatch") with { EffectScope = Guid.CreateVersion7().ToString("N") });
        await Assert.That(otherEffectScope.Status).IsEqualTo(LeaseFenceStatus.Forbidden).Because("a token for another effect scope is a wrong scope, not a stale lease");
        StoredRows after = await bench.ReadRowsAsync();
        await Assert.That(after.Memos.SequenceEqual(before.Memos)).IsTrue();
        await Assert.That(after.Lease).IsEqualTo(before.Lease);
    }

    /// <summary>
    /// An effect permit whose carrier lease expires while the store waits for the lease row lock is stale and writes
    /// no review case and no event. The decision of the permit runs under the same lock as its insert.
    /// </summary>
    [Test]
    public async Task AnEffectAuthorizationWhoseLeaseExpiresDuringTheLockWaitReturnsStaleLeaseAndWritesNothing()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, Lease);
        StoredEffects before = await bench.ReadEffectsAsync();

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            "server effect authorization, carrier lease",
            EffectLockStatement,
            async token => (await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("during-the-wait"), token)).Status));

        await AssertEffectBlockedUntilTheExpiryPassedAsync(result, EffectLockStatement, bench);
        await Assert.That(result.RequireOutcome()).IsEqualTo(LeaseFenceStatus.StaleLease);
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(before);
    }

    /// <summary>
    /// Broken control: the lease statement of the effect permit from before the fix checks the expiry in the scan that
    /// finds the row, so after the same lock wait it still accepts the expired lease. The store inserts the permit
    /// after an accepted decision, so this acceptance is a write after expiry.
    /// </summary>
    [Test]
    public async Task TheEffectLeaseSqlFromBeforeTheFixAcceptsAnAuthorizationAfterTheExpiryInTheSameCase()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, Lease);

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            "server effect authorization, carrier lease, SQL from before the fix",
            EffectLockStatementFromBeforeTheFix,
            bench.RunEffectLeaseSqlFromBeforeTheFixAsync));

        await AssertEffectBlockedUntilTheExpiryPassedAsync(result, EffectLockStatementFromBeforeTheFix, bench);
        await Assert.That(result.RequireOutcome()).IsEqualTo(LeaseFenceStatus.Applied)
            .Because("the old text passes each earlier check and then accepts a lease that expired during the wait");
    }

    /// <summary>
    /// An effect observation whose carrier lease expires while the store waits for the lease row lock is stale. The
    /// permit keeps its revision and its missing observation, and no event is appended.
    /// </summary>
    [Test]
    public async Task AnEffectObservationWhoseLeaseExpiresDuringTheLockWaitReturnsStaleLeaseAndWritesNothing()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, Lease);
        var permit = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("observed"));
        await Assert.That(permit.Status).IsEqualTo(LeaseFenceStatus.Applied);
        StoredEffects before = await bench.ReadEffectsAsync();

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            "server effect observation, carrier lease",
            EffectLockStatement,
            async token => (await bench.Store.ObserveEffectAsync(bench.ObserveRequest("observed", permit.Response!.PermitId), token)).Status));

        await AssertEffectBlockedUntilTheExpiryPassedAsync(result, EffectLockStatement, bench);
        await Assert.That(result.RequireOutcome()).IsEqualTo(LeaseFenceStatus.StaleLease);
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(before);
    }

    /// <summary>
    /// Broken control for the observation: the same lease statement from before the fix accepts the lease that expired
    /// during the lock wait, after a permit was granted under the live lease. The store updates the permit after an
    /// accepted decision, so this acceptance is a write after expiry.
    /// </summary>
    [Test]
    public async Task TheEffectLeaseSqlFromBeforeTheFixAcceptsAnObservationAfterTheExpiryInTheSameCase()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, Lease);
        var permit = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("observed"));
        await Assert.That(permit.Status).IsEqualTo(LeaseFenceStatus.Applied);

        LockWaitResult<LeaseFenceStatus> result = await LockWaitHarness.RunAsync(bench.Case(
            "server effect observation, carrier lease, SQL from before the fix",
            EffectLockStatementFromBeforeTheFix,
            bench.RunEffectLeaseSqlFromBeforeTheFixAsync));

        await AssertEffectBlockedUntilTheExpiryPassedAsync(result, EffectLockStatementFromBeforeTheFix, bench);
        await Assert.That(result.RequireOutcome()).IsEqualTo(LeaseFenceStatus.Applied)
            .Because("the old text passes each earlier check and then accepts a lease that expired during the wait");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FetchUsesTheEarlierClockDeadlineThroughHeadersAndTerminalEof(bool stalledEof)
    {
        await using var bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var claims = bench.Claims;
        var stall = new StalledFetch(stalledEof);
        var contract = EchoContract();
        var binding = new FetchHandlerBinding { Address = new Uri("https://private.invalid"), Tenant = Tenant, DeploymentName = "pinned", Jobs = [contract], Callbacks = true };
        using var client = new HttpClient(stall) { Timeout = Timeout.InfiniteTimeSpan };
        using var executor = new HttpStepExecutor(client, false, new ServerHandlerEndpointRegistry(binding.Address),
            bench.Store, bench.Codec, allowDuplexSessions: false)
        {
            FetchHandler = binding, SessionClock = clock, FetchTimeout = TimeSpan.FromMinutes(stalledEof ? 3 : 1),
        };
        string digest = new('d', 64);
        var request = new StepExecutionRequest
        {
            Address = new(Tenant, claims.Scope, claims.Generation, claims.InvocationId),
            WorkId = claims.WorkId, LeaseId = claims.LeaseId, AttemptId = Guid.NewGuid(), EffectId = Guid.NewGuid(),
            ActivationId = "pinned", GraphDigest = digest,
            Executable = new ActivatedJobExecutable(new VersionedKey("echo", 1), "echo", digest, digest, digest, digest),
            OperationKey = "wake", InputSchema = "in", InputUtf8 = "{}"u8.ToArray(), ResultSchema = "out",
            ExecutionDeadline = clock.GetUtcNow().AddMinutes(stalledEof ? 1 : 3),
        };
        var expired = await executor.ExecuteAsync(request with { ExecutionDeadline = clock.GetUtcNow() });
        await Assert.That(expired.Outcome.Reason).IsEqualTo("FetchDeadlineExceeded");
        await Assert.That(stall.Entered.Task.IsCompleted).IsFalse();
        if (stalledEof)
        {
            var permit = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("unknown"));
            await Assert.That(permit.Response!.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);
        }

        var running = executor.ExecuteAsync(request).AsTask();
        await stall.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        clock.Advance(TimeSpan.FromSeconds(59));
        await Assert.That(running.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        var outcome = await running.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(stalledEof ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo(stalledEof ? "UnconfirmedExternalEffectPermit" : "FetchDeadlineExceeded");
    }

    // A separate transaction holds the lease row. The callback has entered
    // the store, but its permit cannot commit before the response ends.
    [Test]
    [Arguments("completed")]
    [Arguments("yield")]
    [Arguments("truncated")]
    [Arguments("unavailable")]
    public async Task FetchWaitsForAnAdmittedPermitBeforeConsultingTheLedger(string ending)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        var claims = bench.Claims;
        var contract = EchoContract();
        var binding = new FetchHandlerBinding { Address = new Uri("https://private.invalid"), Tenant = Tenant, DeploymentName = "pinned", Jobs = [contract], Callbacks = true };
        var relay = new PermitDuringFetch(bench, ending, ct);
        using var client = new HttpClient(relay);
        using var executor = new HttpStepExecutor(client, false, new ServerHandlerEndpointRegistry(binding.Address),
            bench.Store, bench.Codec, allowDuplexSessions: false) { FetchHandler = binding };
        string digest = new('d', 64);
        var request = new StepExecutionRequest
        {
            Address = new(Tenant, claims.Scope, claims.Generation, claims.InvocationId),
            WorkId = claims.WorkId, LeaseId = claims.LeaseId, AttemptId = Guid.NewGuid(), EffectId = Guid.NewGuid(),
            ActivationId = "pinned", GraphDigest = digest,
            Executable = new ActivatedJobExecutable(new VersionedKey("echo", 1), "echo", digest, digest, digest, digest),
            OperationKey = "wake", InputSchema = "in", InputUtf8 = "{}"u8.ToArray(), ResultSchema = "out",
            ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1),
        };
        await using var holderScope = await bench.OpenLeaseHolderAsync(ct);
        var holder = holderScope.Connection;
        await using var tx = await holder.BeginTransactionAsync(ct);
        await bench.LockLeaseAsync(tx, ct);
        var running = executor.ExecuteAsync(request, ct).AsTask();
        var (authorization, write) = await relay.Started.Task.WaitAsync(ct);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(!bench.Store.AdmitsCallback(binding.Query, true, Tenant, authorization.LeaseToken)),
            TimeSpan.FromSeconds(10), ct);
        bool committed = write.IsCompletedSuccessfully;
        bool returned = running.IsCompleted;
        await Assert.That(committed).IsFalse();
        await Assert.That(returned).IsFalse();
        var late = await bench.Store.AuthorizeEffectAsync(authorization with { EffectKey = "late" }, ct);
        await Assert.That(late.Status).IsEqualTo(LeaseFenceStatus.Forbidden);
        await tx.RollbackAsync(ct);
        var permit = (await write.WaitAsync(ct)).Response?.Disposition;
        await Assert.That(permit).IsEqualTo(EffectPermitDispositionV1.Granted);
        var outcome = await running.WaitAsync(ct);
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("UnconfirmedExternalEffectPermit");
        if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is not { } folder)
        {
            return;
        }

        int[][] frames = [[committed ? 1 : 0, returned ? 1 : 0, late.Status == LeaseFenceStatus.Forbidden ? 1 : 0,
            permit == EffectPermitDispositionV1.Granted ? 1 : 0, outcome.Outcome.Kind == AllocationOutcomeKind.ReviewRequired ? 1 : 0]];
        await File.WriteAllTextAsync(Path.Combine(folder, $"callback_{ending}.json"), JsonSerializer.Serialize(frames), ct);
    }

    private sealed class PermitDuringFetch(MemoBench bench, string ending, CancellationToken callbackToken) : HttpMessageHandler
    {
        public TaskCompletionSource<(EffectAuthorizeRequestV1 Request,
            Task<(LeaseFenceStatus Status, EffectAuthorizeResponseV1? Response)> Write)> Started { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var content = request.Content ?? throw new InvalidOperationException("Missing Fetch request body.");
            using var body = JsonDocument.Parse(await content.ReadAsByteArrayAsync(cancellationToken));
            var permit = bench.AuthorizeRequest("racing") with
            {
                LeaseToken = body.RootElement.GetProperty("leaseToken").GetString()!,
                EffectScope = body.RootElement.GetProperty("effectScope").GetString()!,
            };
            this.Started.SetResult((permit, bench.Store.AuthorizeEffectAsync(permit, callbackToken).AsTask()));
            if (ending == "unavailable") return new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
            var frame = ending switch
            {
                "completed" => """{"kind":"completed","outcome":"failed","failureCode":"handler"}""",
                "yield" => """{"kind":"yield","recheckAtUtc":"2027-01-01T00:00:00Z","reason":"later"}""",
                _ => string.Empty,
            };
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(frame + "\n", System.Text.Encoding.UTF8, "application/x-ndjson"),
            };
        }
    }

    private sealed class StalledFetch(bool eof) : HttpMessageHandler
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (!eof)
            {
                this.Entered.TrySetResult();
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
            }

            var body = new StreamContent(new MissingEof(this.Entered));
            body.Headers.ContentType = new MediaTypeHeaderValue("application/x-ndjson");
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = body };
        }
    }

    private sealed class MissingEof(TaskCompletionSource entered) : MemoryStream(
        "{\"kind\":\"completed\",\"outcome\":\"succeeded\",\"resultSchemaId\":\"out\",\"result\":{}}\n"u8.ToArray())
    {
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (this.Position < this.Length) return await base.ReadAsync(buffer, cancellationToken);
            entered.TrySetResult();
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
            return 0;
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SignedFetchCallbacksFenceTheDestinationSendRevisionAndRecordedEvidence(bool carrierLease)
    {
        await using var bench = await MemoBench.StartAsync(carrierLease, LongLease);
        using var client = bench.CallbackClient();
        var contract = EchoContract();
        var binding = new FetchHandlerBinding { Address = new Uri("https://private.invalid"), Tenant = Tenant, DeploymentName = "pinned", Jobs = [contract], Callbacks = true };
        var token = bench.Codec.Mint(bench.Claims with { FetchAttempt = binding.Digest + "." + Guid.NewGuid().ToString("N") });
        await using var live = bench.CallbackStore.TrackFetch(token, binding);
        using var memo = await SendAsync("memos:write", bench.Request("signed-read") with { LeaseToken = token });
        await Assert.That(memo.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var request = bench.AuthorizeRequest("send") with { LeaseToken = token };
        var original = await AuthorizeAsync(request);
        await Assert.That(original.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);
        var aborted = bench.ObserveRequest("send", original.PermitId) with
        {
            LeaseToken = token, Outcome = EffectObservationDispositionV1.Aborted, Observation = new { sent = false },
        };
        await Assert.That((await ObserveAsync(aborted)).RecordedRevision).IsEqualTo(2);
        var second = await AuthorizeAsync(request);
        await Assert.That(second.PermitId).IsNotEqualTo(original.PermitId);
        await Assert.That(second.FenceRevision).IsEqualTo(3);
        using var delayed = await SendAsync("effects:observe", aborted);
        await Assert.That(delayed.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        var observed = bench.ObserveRequest("send", second.PermitId) with { LeaseToken = token };
        using var wrongScope = await SendAsync("effects:observe", observed with { EffectScope = "other" });
        await Assert.That(wrongScope.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        var replies = await Task.WhenAll(ObserveAsync(observed), ObserveAsync(observed));
        await Assert.That(replies.All(r => r.Acknowledged && r.RecordedRevision == 4)).IsTrue();
        var recorded = await bench.ReadEffectsAsync();
        await Assert.That(recorded).IsEqualTo(new StoredEffects(1, 4, "send:4:3"));
        using var contradictory = await SendAsync("effects:observe", observed with { Observation = new { ok = false } });
        await Assert.That(contradictory.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        using var different = await SendAsync("effects:observe", aborted with { PermitId = second.PermitId });
        await Assert.That(different.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        var replay = await AuthorizeAsync(request);
        await Assert.That(replay.Disposition).IsEqualTo(EffectPermitDispositionV1.AlreadyObserved);
        await Assert.That(replay.RecordedObservation).IsNotNull();
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(recorded);

        var another = request with { Resource = "unrelated.account" };
        for (int i = 0; i < 2; i++)
        {
            var conflict = await AuthorizeAsync(another);
            await Assert.That(conflict.Disposition).IsEqualTo(EffectPermitDispositionV1.QuarantinedReviewRequired);
            await Assert.That(conflict.RecordedObservation).IsNull();
        }

        var held = await bench.ReadEffectsAsync();
        await Assert.That(held.Cases).IsEqualTo(2L);
        await Assert.That(held.Events).IsEqualTo(5L);
        await live.CloseAsync();
        using var afterStop = await SendAsync("effects:observe", observed);
        await Assert.That(afterStop.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(held);

        async Task<HttpResponseMessage> SendAsync<T>(string path, T body)
        {
            using var content = JsonContent(body);
            return await client.PostAsync("/bifrost/v1/" + path + binding.Query, content);
        }

        async Task<EffectAuthorizeResponseV1> AuthorizeAsync(EffectAuthorizeRequestV1 input)
        {
            using var reply = await SendAsync("effects:authorize", input);
            reply.EnsureSuccessStatusCode();
            return JsonSerializer.Deserialize<EffectAuthorizeResponseV1>(await reply.Content.ReadAsByteArrayAsync(), WireOptions)!;
        }

        async Task<EffectObserveResponseV1> ObserveAsync(EffectObserveRequestV1 input)
        {
            using var reply = await SendAsync("effects:observe", input);
            reply.EnsureSuccessStatusCode();
            return JsonSerializer.Deserialize<EffectObserveResponseV1>(await reply.Content.ReadAsByteArrayAsync(), WireOptions)!;
        }
    }

    /// <summary>
    /// The host drains while a Fetch attempt is open. The attempt can still record a memo and the result of an effect that
    /// it ran, so the effect does not go to a review. A new effect permit is new work and stays refused.
    /// </summary>
    [Test]
    public async Task ADrainingHostStillRecordsTheMemosAndTheEffectsOfAnOpenFetchAttempt()
    {
        await using var bench = await MemoBench.StartAsync(carrierLease: true, LongLease, drain: true);
        using var client = bench.CallbackClient();
        var binding = new FetchHandlerBinding { Address = new Uri("https://private.invalid"), Tenant = Tenant, DeploymentName = "pinned", Jobs = [EchoContract()], Callbacks = true };
        var token = bench.Codec.Mint(bench.Claims with { FetchAttempt = binding.Digest + "." + Guid.NewGuid().ToString("N") });
        await using var live = bench.CallbackStore.TrackFetch(token, binding);
        using var permitted = await SendAsync("effects:authorize", bench.AuthorizeRequest("send") with { LeaseToken = token });
        permitted.EnsureSuccessStatusCode();
        var permit = JsonSerializer.Deserialize<EffectAuthorizeResponseV1>(await permitted.Content.ReadAsByteArrayAsync(), WireOptions)
            ?? throw new InvalidOperationException("Expected a permit.");
        await Assert.That(permit.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);

        bench.Drain.BeginDrain();
        using var memo = await SendAsync("memos:write", bench.Request("during-drain") with { LeaseToken = token });
        using var observed = await SendAsync("effects:observe", bench.ObserveRequest("send", permit.PermitId) with { LeaseToken = token });
        using var refused = await SendAsync("effects:authorize", bench.AuthorizeRequest("next") with { LeaseToken = token });

        await Assert.That(memo.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(observed.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.ServiceUnavailable);

        async Task<HttpResponseMessage> SendAsync<T>(string path, T body)
        {
            using var content = JsonContent(body);
            return await client.PostAsync("/bifrost/v1/" + path + binding.Query, content);
        }
    }

    /// <summary>
    /// The clock of the host is ahead of the clock that wrote the lease deadline. The attempt has the full budget of its
    /// lease, because it counts that budget from its own start (U-16).
    /// </summary>
    [Test]
    public async Task AFetchAttemptCountsItsBudgetFromItsOwnStartAndNotFromTheStorageDeadline()
    {
        await using var bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var claims = bench.Claims;
        var stall = new StalledFetch(false);
        var binding = new FetchHandlerBinding { Address = new Uri("https://private.invalid"), Tenant = Tenant, DeploymentName = "pinned", Jobs = [EchoContract()], Callbacks = true };
        using var client = new HttpClient(stall) { Timeout = Timeout.InfiniteTimeSpan };
        using var executor = new HttpStepExecutor(client, false, new ServerHandlerEndpointRegistry(binding.Address),
            bench.Store, bench.Codec, allowDuplexSessions: false)
        {
            FetchHandler = binding, SessionClock = clock, FetchTimeout = TimeSpan.FromMinutes(3),
        };
        string digest = new('d', 64);
        var running = executor.ExecuteAsync(new StepExecutionRequest
        {
            Address = new(Tenant, claims.Scope, claims.Generation, claims.InvocationId),
            WorkId = claims.WorkId, LeaseId = claims.LeaseId, AttemptId = Guid.NewGuid(), EffectId = Guid.NewGuid(),
            ActivationId = "pinned", GraphDigest = digest,
            Executable = new ActivatedJobExecutable(new VersionedKey("echo", 1), "echo", digest, digest, digest, digest),
            OperationKey = "wake", InputSchema = "in", InputUtf8 = "{}"u8.ToArray(), ResultSchema = "out",
            ExecutionDeadline = clock.GetUtcNow().AddMinutes(-5), ExecutionBudget = TimeSpan.FromMinutes(1),
        }).AsTask();

        await stall.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        clock.Advance(TimeSpan.FromSeconds(59));
        await Assert.That(running.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        var outcome = await running.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("FetchDeadlineExceeded");
    }

    private static HandlerJobContractV1 EchoContract() => new()
    {
        JobName = "echo", JobVersion = 1, RequestSchemaId = "in", RequestSchemaDigest = new string('a', 64),
        ResultSchemaId = "out", ResultSchemaDigest = new string('b', 64),
    };

    /// <summary>An abort left without matching evidence during recovery cannot authorize a second send.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReopeningAnAbortedPermitRequiresProofForThatSend(bool staleProof)
    {
        await using var bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        var request = bench.AuthorizeRequest("abort");
        var permit = await bench.Store.AuthorizeEffectAsync(request);
        var aborted = await bench.Store.ObserveEffectAsync(bench.ObserveRequest("abort", permit.Response!.PermitId) with
        {
            Outcome = EffectObservationDispositionV1.Aborted,
            Observation = new { sent = false },
        });
        await Assert.That(aborted.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await bench.InvalidateProofAsync(staleProof);
        var before = await bench.ReadEffectsAsync();
        var replay = await bench.Store.AuthorizeEffectAsync(request);
        await Assert.That(replay.Response!.Disposition).IsEqualTo(EffectPermitDispositionV1.QuarantinedReviewRequired);
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(before);
    }

    /// <summary>An effect permit and its observation under a live carrier lease are applied, as the ordinary control.</summary>
    [Test]
    public async Task AnEffectAuthorizationAndObservationUnderALiveLeaseAreApplied()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        StoredEffects before = await bench.ReadEffectsAsync();

        var permit = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("live"));
        var observed = await bench.Store.ObserveEffectAsync(bench.ObserveRequest("live", permit.Response!.PermitId));

        StoredEffects after = await bench.ReadEffectsAsync();
        await Assert.That(permit.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(permit.Response.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);
        await Assert.That(observed.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(after.Cases).IsEqualTo(before.Cases + 1);
        await Assert.That(after.Events).IsEqualTo(before.Events + 2);
    }

    /// <summary>An effect permit under a carrier lease that is expired at entry, or that another owner took, is stale and writes nothing.</summary>
    [Test]
    public async Task AnEffectAuthorizationUnderAnExpiredOrReplacedLeaseReturnsStaleLeaseAndWritesNothing()
    {
        await using MemoBench bench = await MemoBench.StartAsync(carrierLease: true, LongLease);
        await bench.ExpireLeaseAsync();
        StoredEffects before = await bench.ReadEffectsAsync();

        var expired = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("expired"));
        await bench.ReplaceOwnerAsync();
        var replaced = await bench.Store.AuthorizeEffectAsync(bench.AuthorizeRequest("replaced"));

        await Assert.That(expired.Status).IsEqualTo(LeaseFenceStatus.StaleLease);
        await Assert.That(replaced.Status).IsEqualTo(LeaseFenceStatus.StaleLease);
        await Assert.That(await bench.ReadEffectsAsync()).IsEqualTo(before);
    }

    /// <summary>Checks that the effect lease statement was seen blocked on the intent row while the lease was live, and that the holder released after the expiry.</summary>
    private static async Task AssertEffectBlockedUntilTheExpiryPassedAsync(LockWaitResult<LeaseFenceStatus> result, string statement, MemoBench bench)
    {
        StoredRows rows = await bench.ReadRowsAsync();
        await Assert.That(result.BlockedProcessIds.Count).IsEqualTo(1);
        await Assert.That(result.BlockedStatements[0]).Contains(statement);
        await Assert.That(result.BlockedStatements[0]).Contains("FROM bifrost_allocation.intent");
        await Assert.That(result.LeaseExpiry).IsEqualTo(rows.Lease.ExpiresAt!.Value);
        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
    }

    /// <summary>
    /// Checks the facts that come before the verdict: the intended statement was seen blocked by the holder while
    /// the lease was live, and the holder released only after database time had passed the expiry of the lease row.
    /// </summary>
    private static async Task AssertBlockedUntilTheExpiryPassedAsync(LockWaitResult<LeaseFenceStatus> result, string statement, StoredRows before)
    {
        await Assert.That(result.BlockedProcessIds.Count).IsEqualTo(1);
        await Assert.That(result.BlockedStatements[0]).Contains(statement);
        await Assert.That(result.BlockedStatements[0]).Contains("FROM bifrost_allocation.intent");
        await Assert.That(result.LeaseExpiry).IsEqualTo(before.Lease.ExpiresAt!.Value);
        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
    }

    /// <summary>
    /// Returns what is wrong with a memo write that had no live lease. A correct store returns
    /// <see cref="LeaseFenceStatus.StaleLease"/> and leaves the memo rows and the lease row as they were.
    /// </summary>
    private static IReadOnlyList<string> StaleWriteViolations(LeaseFenceStatus status, StoredRows before, StoredRows after)
    {
        List<string> violations = [];
        if (status != LeaseFenceStatus.StaleLease)
        {
            violations.Add($"The write returned {status} and not StaleLease.");
        }

        if (!after.Memos.SequenceEqual(before.Memos) || after.Lease != before.Lease)
        {
            violations.Add($"The stored rows changed from [{string.Join(", ", before.Memos)}] {before.Lease} to [{string.Join(", ", after.Memos)}] {after.Lease}.");
        }

        return violations;
    }

    private static CompiledService BuildCompiledService() =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: WorkflowName + "-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(WorkflowName, 1),
                    "secure.state",
                    "secure-step",
                    [
                        new NodeDefinition(
                            "secure-step",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("secure.run", ["secure.state"], "secure.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service!;

    private static StateEnvelopeV1 MakeEnvelope(JsonElement payload) =>
        new()
        {
            SchemaId = "secure.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static ByteArrayContent JsonContent<T>(T value)
    {
        var content = new ByteArrayContent(JsonSerializer.SerializeToUtf8Bytes(value, WireOptions));
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    /// <summary>
    /// The memo statement of <see cref="ServerStepStore"/> as it was before the fix of B-14. Each lease form checks
    /// the expiry in the scan that finds the row, which is before the row lock, so a lease that expires during the
    /// lock wait still authorizes the insert. It stays here as the deliberately broken implementation.
    /// </summary>
    private static class SqlFromBeforeTheFix
    {
        /// <summary>The lease statement of the effect permit and observation before the fix, with the expiry in the scan.</summary>
        public const string LockActiveLease = """
            SELECT 1
            FROM bifrost_allocation.intent
            WHERE tenant = $1
              AND invocation_id = $2
              AND generation = $3
              AND work_id = $4
              AND lease_id = $5
              AND outcome_kind IS NULL
              AND lease_expires_at > clock_timestamp()
            FOR NO KEY UPDATE
            """;

        public const string FencedWriteMemo = """
            WITH active_lease AS (
                SELECT ok
                FROM (
                    SELECT 1 AS ok
                    FROM bifrost_allocation.intent
                    WHERE tenant = $1
                      AND invocation_id = $2
                      AND generation = $3
                      AND work_id = $4
                      AND lease_id = $5
                      AND outcome_kind IS NULL
                      AND lease_expires_at > clock_timestamp()
                    FOR SHARE
                ) AS carrier_lease
                UNION ALL
                SELECT ok
                FROM (
                    SELECT 1 AS ok
                    FROM bifrost_server.workflow_slot AS s
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = s.tenant
                     AND wr.workflow_name = s.workflow_name
                     AND wr.workflow_version = s.workflow_version
                     AND wr.scope = s.scope
                    WHERE s.tenant = $1
                      AND s.work_id = $4
                      AND s.invocation_id = $2
                      AND wr.active_work_id = s.work_id
                      AND wr.generation = $3
                      AND wr.status = 'Running'
                      AND wr.lease_id = $5
                      AND wr.lease_expires_at > clock_timestamp()
                    FOR SHARE OF wr
                ) AS kernel_lease
            ),
            inserted AS (
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                SELECT $1, $6, $7, $8, $9::jsonb
                FROM active_lease
                ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
                RETURNING payload::text AS payload_text, schema_id
            ),
            existing AS (
                SELECT m.payload::text AS payload_text, m.schema_id
                FROM bifrost_effects.attempt_step_memo AS m
                WHERE m.tenant = $1
                  AND m.effect_scope = $6
                  AND m.step_key = $7
                  AND EXISTS (SELECT 1 FROM active_lease)
            )
            SELECT
                EXISTS (SELECT 1 FROM active_lease),
                COALESCE((SELECT payload_text FROM inserted), (SELECT payload_text FROM existing)),
                CASE
                    WHEN EXISTS (SELECT 1 FROM inserted) THEN (SELECT schema_id FROM inserted)
                    ELSE (SELECT schema_id FROM existing)
                END,
                CASE WHEN (SELECT schema_id FROM existing) = 'bifrost:operation-quota.v1' AND length($6) = 32 THEN EXISTS (
                    SELECT 1 FROM bifrost_effects.attempt_step_memo
                    WHERE tenant = $1 AND effect_scope = '' AND step_key = 'bind:' || $6 || ':' || $7
                ) ELSE false END
            """;
    }

    /// <summary>The effect rows of the tenant: the review cases with their revision and observation, and the event count.</summary>
    private sealed record StoredEffects(long Cases, long Events, string Revisions);

    /// <summary>The lease of the step as the server stored it: its owner and its expiry.</summary>
    private sealed record LeaseRow(Guid? LeaseId, DateTimeOffset? ExpiresAt);

    /// <summary>The rows that a memo write can change or depends on. A case compares them before and after a write.</summary>
    private sealed record StoredRows(IReadOnlyList<string> Memos, LeaseRow Lease);

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await this.App.StopAsync();
            await this.App.DisposeAsync();
        }
    }

    /// <summary>
    /// One private database, a server and a worker, with one step of one run in flight. The step holds a carrier
    /// lease or a kernel lease until the bench is disposed. The store of the bench connects as a workload role.
    /// </summary>
    private sealed class MemoBench : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string databaseName;
        private readonly string ownerConnectionString;
        private readonly bool carrierLease;
        private readonly RunningApp worker;
        private readonly RunningApp server;
        private readonly TaskCompletionSource<bool> releaseStep;
        private readonly LockWaitWorkloadRole role;
        private readonly NpgsqlDataSource workload;
        private readonly string leaseToken;

        private MemoBench(
            string adminConnectionString,
            string databaseName,
            string ownerConnectionString,
            bool carrierLease,
            RunningApp worker,
            RunningApp server,
            TaskCompletionSource<bool> releaseStep,
            LockWaitWorkloadRole role,
            ServerLeaseTokenCodec codec,
            string leaseToken,
            ScopedLeaseTokenClaims claims)
        {
            this.adminConnectionString = adminConnectionString;
            this.databaseName = databaseName;
            this.ownerConnectionString = ownerConnectionString;
            this.carrierLease = carrierLease;
            this.worker = worker;
            this.server = server;
            this.releaseStep = releaseStep;
            this.role = role;
            this.workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(role.ConnectionString);
            this.Codec = codec;
            this.leaseToken = leaseToken;
            this.Claims = claims;
            this.Store = new ServerStepStore(this.workload, codec);
        }

        public ServerStepStore Store { get; }

        public DurableWorkerDrain Drain => this.server.App.Services.GetRequiredService<DurableWorkerDrain>();

        public ServerStepStore CallbackStore => this.server.App.Services.GetRequiredService<ServerStepStore>();

        public HttpClient CallbackClient()
        {
            var options = this.server.App.Services.GetRequiredService<BifrostServerOptions>();
            var signer = new BifrostTransportSigningHandler(new SocketsHttpHandler(), options.HandlerTransportSigningKey);
            return new HttpClient(signer)
            {
                BaseAddress = this.server.BaseUri,
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
        }

        public ServerStepStore NewStore() => new(this.workload, this.Codec);

        public ServerLeaseTokenCodec Codec { get; }

        public ScopedLeaseTokenClaims Claims { get; }

        public ValueTask<WorkflowConnectionScope> OpenLeaseHolderAsync(CancellationToken cancellationToken) =>
            WorkflowConnectionScope.OpenFromConnectionStringAsync(this.ownerConnectionString, cancellationToken);

        public async Task LockLeaseAsync(NpgsqlTransaction tx, CancellationToken cancellationToken)
        {
            var sql = this.carrierLease
                ? "SELECT 1 FROM bifrost_allocation.intent WHERE tenant=$1 AND work_id=$2 FOR UPDATE"
                : "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant=$1 AND scope=$2 FOR UPDATE";
            await using var command = new NpgsqlCommand(sql, tx.Connection, tx);
            this.BindLease(command);
            var locked = await command.ExecuteScalarAsync(cancellationToken);
            await Assert.That(locked is 1).IsTrue();
        }

        private void BindLease(NpgsqlCommand command)
        {
            var parameters = PgParamBuilder.For(command.Parameters).Text(Tenant);
            if (this.carrierLease)
            {
                parameters.Uuid(this.Claims.WorkId);
                return;
            }

            parameters.Text(Scope);
        }

        private string LeaseRowSql => this.carrierLease
            ? $"FROM bifrost_allocation.intent WHERE tenant = '{Tenant}' AND work_id = '{this.Claims.WorkId}'"
            : $"FROM bifrost_server.workflow_run WHERE tenant = '{Tenant}' AND scope = '{Scope}'";

        public static async Task<MemoBench> StartAsync(bool carrierLease, TimeSpan stepLease, bool drain = false)
        {
            string baseConnectionString = LockWaitHarness.RequireConnectionString();
            string databaseName = "memo_lease_" + Guid.NewGuid().ToString("N");
            string admin = new NpgsqlConnectionStringBuilder(baseConnectionString) { Pooling = false }.ConnectionString;
            await ExecuteAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(databaseName));
            string owner = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = databaseName }.ConnectionString;
            byte[] leaseKey = RandomNumberGenerator.GetBytes(32);
            byte[] transportKey = RandomNumberGenerator.GetBytes(32);
            var entered = new TaskCompletionSource<(string LeaseToken, string EffectScope)>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            RunningApp? worker = null;
            RunningApp? server = null;
            LockWaitWorkloadRole? role = null;
            try
            {
                worker = await StartWorkerAsync(transportKey, entered, release);
                server = await StartServerAsync(owner, leaseKey, transportKey, stepLease, drain);
                worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
                server.App.Services.GetRequiredService<ServerWorkflowRuntime>().AdmitThroughAllocatorOnly = carrierLease;
                role = await LockWaitWorkloadRole.CreateAsync(owner, "bifrost_allocation", "bifrost_server", "bifrost_effects");
                await StartRunAsync(server.BaseUri, worker.BaseUri);
                (string token, string effectScope) = await entered.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));

                var codec = new ServerLeaseTokenCodec(leaseKey);
                if (!codec.TryValidate(token, DateTimeOffset.UtcNow, out ScopedLeaseTokenClaims? claims, out _) || claims is null || claims.EffectScope != effectScope)
                {
                    throw new LockWaitHarnessException("The step did not get a valid lease token.");
                }

                return new MemoBench(admin, databaseName, owner, carrierLease, worker, server, release, role, codec, token, claims);
            }
            catch
            {
                release.TrySetResult(true);
                if (role is not null)
                {
                    await role.DisposeAsync();
                }

                if (server is not null)
                {
                    await server.DisposeAsync();
                }

                if (worker is not null)
                {
                    await worker.DisposeAsync();
                }

                await ExecuteAsync(admin, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(databaseName)} WITH (FORCE)");
                throw;
            }
        }

        /// <summary>Builds the lock-wait case of the memo write: the holder locks the lease row and changes nothing.</summary>
        public LockWaitCase<LeaseFenceStatus> Case(string name, string statement, Func<CancellationToken, Task<LeaseFenceStatus>> write) =>
            new()
            {
                Name = name,
                ConnectionString = this.role.ConnectionString,
                HolderSql = $"SELECT 1 {this.LeaseRowSql} FOR UPDATE",
                LeaseExpirySql = $"SELECT lease_expires_at {this.LeaseRowSql}",
                BlockedStatement = statement,
                Release = LockWaitRelease.Rollback,
                Write = write,
            };

        public ServerMemoWriteRequest Request(string stepKey, string valueJson = """{"ok":true}""") =>
            new()
            {
                Tenant = Tenant,
                EffectScope = this.Claims.EffectScope,
                LeaseToken = this.leaseToken,
                StepKey = stepKey,
                Value = JsonDocument.Parse(valueJson).RootElement.Clone(),
            };

        /// <summary>Runs the statement from before the fix, with the parameters that the store binds, as the workload role.</summary>
        public async Task<LeaseFenceStatus> RunSqlFromBeforeTheFixAsync(ServerMemoWriteRequest request, CancellationToken cancellationToken)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload, cancellationToken);
            var connection = connectionScope.Connection;
            await using NpgsqlCommand command = new(SqlFromBeforeTheFix.FencedWriteMemo, connection);
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.Claims.Tenant });
            command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = this.Claims.InvocationId });
            command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = this.Claims.Generation });
            command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = this.Claims.WorkId });
            command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = this.Claims.LeaseId });
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.Claims.EffectScope });
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.StepKey });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = ((JsonElement)request.Value!).GetRawText() });
            await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken) && reader.GetBoolean(0) ? LeaseFenceStatus.Applied : LeaseFenceStatus.StaleLease;
        }

        public EffectAuthorizeRequestV1 AuthorizeRequest(string effectKey) =>
            new()
            {
                ProtocolVersion = "1.0",
                Tenant = Tenant,
                InvocationId = this.Claims.InvocationId.ToString("D"),
                WorkId = this.Claims.WorkId.ToString("D"),
                EffectScope = this.Claims.EffectScope,
                LeaseToken = this.leaseToken,
                EffectKey = effectKey,
                Resource = "lease.effects",
                PayloadDigest = ServerStepStore.ComputePrefixedSha256(JsonDocument.Parse("""{"effect":1}""").RootElement.Clone()),
            };

        public EffectObserveRequestV1 ObserveRequest(string effectKey, string permitId) =>
            new()
            {
                ProtocolVersion = "1.0",
                Tenant = Tenant,
                InvocationId = this.Claims.InvocationId.ToString("D"),
                WorkId = this.Claims.WorkId.ToString("D"),
                EffectScope = this.Claims.EffectScope,
                LeaseToken = this.leaseToken,
                PermitId = permitId,
                EffectKey = effectKey,
                Outcome = EffectObservationDispositionV1.Applied,
                Observation = new { ok = true },
            };

        /// <summary>
        /// Runs the effect lease statement from before the fix, with the parameters that the store binds, as the
        /// workload role, in its own transaction. It returns <see cref="LeaseFenceStatus.Applied"/> when the statement
        /// accepts the lease, which is when the store goes on to write the permit or the observation.
        /// </summary>
        public async Task<LeaseFenceStatus> RunEffectLeaseSqlFromBeforeTheFixAsync(CancellationToken cancellationToken)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload, cancellationToken);
            var connection = connectionScope.Connection;
            await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using NpgsqlCommand command = new(SqlFromBeforeTheFix.LockActiveLease, connection, transaction);
            PgParamBuilder.For(command.Parameters)
                .Text(this.Claims.Tenant)
                .Uuid(this.Claims.InvocationId)
                .BigInt(this.Claims.Generation)
                .Uuid(this.Claims.WorkId)
                .Uuid(this.Claims.LeaseId);
            bool accepted;
            await using (NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                accepted = await reader.ReadAsync(cancellationToken);
            }

            await transaction.RollbackAsync(cancellationToken);
            return accepted ? LeaseFenceStatus.Applied : LeaseFenceStatus.StaleLease;
        }

        public async Task<StoredEffects> ReadEffectsAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload);
            var connection = connectionScope.Connection;
            await using NpgsqlCommand command = new(
                """
                SELECT
                    (SELECT count(*) FROM bifrost_effects.review_case WHERE tenant = $1),
                    (SELECT count(*) FROM bifrost_effects.event WHERE tenant = $1),
                    (SELECT coalesce(string_agg(item_key || ':' || revision || ':' || coalesce(observation::text, '-'), ',' ORDER BY item_key), '')
                     FROM bifrost_effects.review_case WHERE tenant = $1)
                """,
                connection);
            PgParamBuilder.For(command.Parameters).Text(Tenant);
            await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return new StoredEffects(reader.GetInt64(0), reader.GetInt64(1), reader.GetString(2));
        }

        public async Task<StoredRows> ReadRowsAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload);
            var connection = connectionScope.Connection;
            List<string> memos = [];
            await using (NpgsqlCommand memoCommand = new(
                "SELECT step_key || '=' || payload::text FROM bifrost_effects.attempt_step_memo ORDER BY tenant, effect_scope, step_key",
                connection))
            await using (NpgsqlDataReader memoReader = await memoCommand.ExecuteReaderAsync())
            {
                while (await memoReader.ReadAsync())
                {
                    memos.Add(memoReader.GetString(0));
                }
            }

            var sql = this.carrierLease
                ? "SELECT lease_id, lease_expires_at FROM bifrost_allocation.intent WHERE tenant=$1 AND work_id=$2"
                : "SELECT lease_id, lease_expires_at FROM bifrost_server.workflow_run WHERE tenant=$1 AND scope=$2";
            await using NpgsqlCommand leaseCommand = new(sql, connection);
            this.BindLease(leaseCommand);
            await using NpgsqlDataReader leaseReader = await leaseCommand.ExecuteReaderAsync();
            if (!await leaseReader.ReadAsync())
            {
                throw new LockWaitHarnessException("The step has no lease row of the expected form.");
            }

            return new StoredRows(memos, new LeaseRow(
                PgRowReader.Over(leaseReader).GuidOrNull(0),
                PgRowReader.Over(leaseReader).DateTimeOffsetOrNull(1)));
        }

        public Task InvalidateProofAsync(bool staleProof) => ExecuteAsync(
            this.ownerConnectionString,
            $"UPDATE bifrost_effects.review_case SET proof_revision = {(staleProof ? "revision" : "NULL")} WHERE tenant = '{Tenant}' AND item_key = 'abort'");

        /// <summary>Moves the expiry of the lease into the past, as when the owner stopped renewing it.</summary>
        public Task ExpireLeaseAsync() => ExecuteAsync(
            this.ownerConnectionString,
            this.carrierLease
                ? $"UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = '{Tenant}' AND work_id = '{this.Claims.WorkId}'"
                : $"UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = '{Tenant}' AND scope = '{Scope}'");

        /// <summary>Gives the lease row a new owner with a live lease, as a takeover does.</summary>
        public Task ReplaceOwnerAsync() => ExecuteAsync(
            this.ownerConnectionString,
            this.carrierLease
                ? $"UPDATE bifrost_allocation.intent SET lease_id = gen_random_uuid(), lease_expires_at = clock_timestamp() + interval '5 minutes' WHERE tenant = '{Tenant}' AND work_id = '{this.Claims.WorkId}'"
                : $"UPDATE bifrost_server.workflow_run SET lease_id = gen_random_uuid(), lease_expires_at = clock_timestamp() + interval '5 minutes' WHERE tenant = '{Tenant}' AND scope = '{Scope}'");

        public async ValueTask DisposeAsync()
        {
            this.releaseStep.TrySetResult(true);
            await this.workload.DisposeAsync();
            await this.server.DisposeAsync();
            await this.worker.DisposeAsync();
            await this.role.DisposeAsync();
            WorkflowConnectionScope.ClearPool(this.ownerConnectionString);

            await ExecuteAsync(this.adminConnectionString, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.databaseName)} WITH (FORCE)");
        }

        private static async Task<RunningApp> StartWorkerAsync(
            byte[] transportKey,
            TaskCompletionSource<(string LeaseToken, string EffectScope)> entered,
            TaskCompletionSource<bool> release)
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
            builder.Services.AddBifrostHandlerSdk(
                options =>
                {
                    options.DeploymentName = "memo-lease-dep";
                    options.TransportSigningKey = transportKey;
                },
                registry => registry
                    .AddPortableServiceJson(BuildCompiledService().PortableJson)
                    .AddWorkflowEvaluator(WorkflowName, 1, "secure.state", 1, (item, _) => ValueTask.FromResult(
                        item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart
                            ? new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState!,
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "memo-lease-step",
                                        JobVersion = 1,
                                        Request = new { v = 1 },
                                        RequestSchemaId = "secure.req",
                                        OperationKey = "op-memo-lease",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                    },
                                },
                            }
                            : new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false }))
                    .AddJobHandler<JsonElement, JsonElement>("memo-lease-step", 1, async (context, input, cancellationToken) =>
                    {
                        entered.TrySetResult((context.LeaseToken, context.EffectScope));
                        await release.Task.WaitAsync(cancellationToken);
                        context.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = context.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeEnvelope(JsonSerializer.SerializeToElement(new { v = 2 }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return input;
                    }));
            var app = builder.Build();
            app.MapBifrostHandlerSdk();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }

        private static async Task<RunningApp> StartServerAsync(string connectionString, byte[] leaseKey, byte[] transportKey, TimeSpan stepLease, bool drain)
        {
            var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
            builder.Services
                .AddAuthentication("TestBearer")
                .AddScheme<AuthenticationSchemeOptions, TenantBearerHandler>("TestBearer", _ => { });
            builder.Services.AddAuthorization();
            builder.Services.AddBifrostServer(connectionString, options =>
            {
                options.DefaultPoolCapacity = 16;
                options.AttachPollInterval = TimeSpan.FromMilliseconds(15);
                options.LeaseSigningKey = leaseKey;
                options.HandlerTransportSigningKey = transportKey;
                options.RequireAuthenticatedCalls = true;
                options.AllowTenantHeaderFallback = false;
                options.TenantClaimType = "bifrost:tenant";
                options.StepLeaseDuration = stepLease;
                options.EnableBackgroundRecovery = false;
            });
            if (drain)
            {
                builder.Services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(30));
            }

            var app = builder.Build();
            app.UseAuthentication();
            app.UseAuthorization();
            app.MapBifrostServer();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }

        private static async Task StartRunAsync(Uri serverBaseUri, Uri workerBaseUri)
        {
            using var client = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
            {
                BaseAddress = serverBaseUri,
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", Tenant);
            using var registered = await client.PostAsync(
                "/bifrost/v1/deployments",
                JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = "memo-lease-dep", BaseUri = workerBaseUri }));
            using var started = await client.PostAsync(
                "/bifrost/v1/workflows:start",
                JsonContent(new ServerWorkflowStartRequest
                {
                    WorkflowName = WorkflowName,
                    WorkflowVersion = 1,
                    Scope = Scope,
                    DeploymentId = "memo-lease-dep",
                    InitialState = MakeEnvelope(JsonSerializer.SerializeToElement(new { v = 0 }, WireOptions)),
                }));
            if (registered.StatusCode != HttpStatusCode.Created || started.StatusCode != HttpStatusCode.Created)
            {
                throw new LockWaitHarnessException($"The server did not start the run: deployment {registered.StatusCode}, start {started.StatusCode}.");
            }
        }

        private static async Task ExecuteAsync(string connectionString, string sql)
        {
            await using var connectionLeaseScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
            var connection = connectionLeaseScope.Connection;
            await using NpgsqlCommand command = new(sql, connection);
            await command.ExecuteNonQueryAsync();
        }
    }

    /// <summary>Authenticates a bearer token as the tenant that the token names.</summary>
    private sealed class TenantBearerHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string raw = this.Request.Headers.Authorization.ToString();
            if (!raw.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var identity = new ClaimsIdentity(
                [new Claim(ClaimTypes.Name, "lease-case"), new Claim("bifrost:tenant", raw["Bearer ".Length..].Trim())],
                "TestBearer");
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), "TestBearer")));
        }
    }
}
