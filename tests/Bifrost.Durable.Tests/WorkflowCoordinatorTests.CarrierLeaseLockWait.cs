// =============================================================================
// <copyright file="WorkflowCoordinatorTests.CarrierLeaseLockWait.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// The lease cases of the direct step retry: the lease rotation for an immediate retry and the parking for a
    /// delayed retry, on a carrier row and on a step's own row (defect B-12, requirement DR-17, invariant U-10).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A real host runs a two-step workflow as a workload role, on installed migrations. Since task 4.1 the run takes
    /// the carrier route of the kernel: its pool has an admission window, so it needs a carrier (DR-8). The first step
    /// runs on the allocator row that the carried start wrote. The second step is carried: <c>hand_off_v2</c> gives it
    /// the row of the first step, the carrier. A step fails once, so the host rotates the lease
    /// (<c>rotate_carrier_v1</c>) or parks the row (<c>park_carrier_v1</c>). Each case starts at the public entry
    /// point, which is the start of a run, checks that the run took the kernel route, and checks the stored rows and
    /// the result of the run. The attempt counter of the stored rows is the attempt of the kernel run: it counts a
    /// rotation and a park, and a stale write must leave it alone.
    /// </para>
    /// <para>
    /// The stale-write cases also run on the document path, which ships until task 4.4 deletes it: a plain pool and a
    /// host whose kernel admits no graph, so <see cref="DirectStepExecutionService"/> runs the first step on its own row and
    /// carries the second on that row. These cases block its own-row and carrier rotation and park statements, and the
    /// attempt counter is the carrier cursor of the document path. The ledger name of each case names the statement.
    /// </para>
    /// <para>
    /// The host continues after a stale write: the next owner claims the expired row and runs the step again. A
    /// follower session waits for the row behind the write, so the case reads the rows before the next owner. The
    /// pool of the host has one place, so the next owner cannot start while the first attempt is in flight. The
    /// two control cases run the SQL text from before the fix through the same lock-wait case, and that text must
    /// write after the lease expired. A case fails, and never skips, when the database is missing.
    /// </para>
    /// <para>
    /// The fast path leaves <c>supervisor_waiting</c> of an allocator row null. Before the fix of B-17 the check
    /// <c>intent_check4</c> refused each parking of that row with SQLSTATE 23514, also under a live lease. The
    /// parking now writes the column to false itself, and the live parking case runs on both forms of the row:
    /// with the column null, as the fast path writes it, and with the column false, as the classic admission path
    /// writes it. The bench writes the form before the case. The stale cases also run on the row with the column null.
    /// </para>
    /// </remarks>
    public sealed class CarrierLeaseLockWaitTests
    {
        private const string RotateStart = "SELECT o_code, o_lease_expires_at, o_attempt FROM bifrost_server.rotate_carrier_v1(";
        private const string ParkStart = "SELECT o_code, o_parked_at, o_due_at FROM bifrost_server.park_carrier_v1(";
        private const string StartFromBeforeTheFix = "UPDATE bifrost_allocation.intent AS i";
        private const string CarrierRotate = "fast_lease_id = CASE WHEN";
        private const string CarrierParkFromBeforeTheFix = "supervisor_retry_at = clock_timestamp() + $3";
        private const string KernelRotate = "bifrost_server.rotate_carrier_v1(";
        private const string KernelPark = "bifrost_server.park_carrier_v1(";
        private const string CarrierStart = "WITH locked_carrier AS MATERIALIZED (";
        private const string DirectStart = "WITH locked AS MATERIALIZED (";
        private const string CarrierPark = "supervisor_retry_at = live_carrier.now + $3";
        private const string DirectRotate = "rotated AS MATERIALIZED";
        private const string DirectPark = "parked AS MATERIALIZED";
        private const string ReplacementLeaseExpiry = "2099-01-01T00:00:00+00";

        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(6);
        private static readonly TimeSpan LongLease = TimeSpan.FromMinutes(5);
        private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

        /// <summary>
        /// A write whose lease ends while it waits for the row lock writes nothing. The cases with <paramref name="document"/>
        /// true run the same case on the document path, which still ships until task 4.4 deletes it: the own-row rotation and
        /// park and the carrier rotation and park of <see cref="DirectStepExecutionService"/>.
        /// </summary>
        [Test]
        [Arguments(true, false, false, false)]
        [Arguments(true, true, false, false)]
        [Arguments(true, true, true, false)]
        [Arguments(false, false, false, false)]
        [Arguments(false, true, false, false)]
        [Arguments(false, true, true, false)]
        [Arguments(true, false, false, true)]
        [Arguments(true, true, false, true)]
        [Arguments(false, false, false, true)]
        [Arguments(false, true, false, true)]
        public async Task AWriteWhoseLeaseExpiresDuringTheLockWaitIsStaleAndTheNextOwnerRetriesTheStep(bool carried, bool park, bool parkable, bool document)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, Lease, parkable, document);
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(bench.Case(Name(carried, park, document), Statement(carried, park, document), follower, bench.FailAndWaitBehindTheWriteAsync(follower)));

            StoredRows before = bench.LockedRows;
            await AssertBlockedAsync(result, Start(carried, park, document), before);
            await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
            await Assert.That(StaleWriteViolations(before, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty();
            await follower.DisposeAsync();
            await bench.AssertTheNextOwnerRetriesOnceAndTheRunSucceedsAsync();
        }

        [Test]
        [Arguments(false)]
        [Arguments(true)]
        public async Task TheCarrierSqlFromBeforeTheFixWritesAfterTheExpiryInTheSameCase(bool park)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried: true, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, Lease, parkable: park);
            await using LockWaitFollower follower = bench.Follower();
            Guid rotatedLease = Guid.CreateVersion7();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(bench.Case(
                Name(carried: true, park, document: true) + ", SQL from before the fix",
                park ? CarrierParkFromBeforeTheFix : CarrierRotate,
                follower,
                async token =>
                {
                    await bench.RunSqlFromBeforeTheFixAsync(park, bench.LockedRows, rotatedLease, token);
                    await follower.Rows.WaitAsync(token);
                    return bench.Attempts;
                }));

            StoredRows before = bench.LockedRows;
            await AssertBlockedAsync(result, StartFromBeforeTheFix, before);
            await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
            StoredRows after = await bench.ReadRowsAsync();
            IReadOnlyList<string> violations = StaleWriteViolations(before, after, result.RequireOutcome());
            await Assert.That(violations.Count).IsEqualTo(1).Because("the old text passes each earlier check and then fails the case: " + string.Join(" ", violations));
            if (park)
            {
                await Assert.That(after.LeaseId).IsNull().Because("the old text cleared the lease after it had expired");
                await Assert.That(after.SupervisorRetryAt).IsNotNull().Because("the old text scheduled the retry after the lease had expired");
                await Assert.That(after.ExternalRecheckAt).IsNotNull();
            }
            else
            {
                await Assert.That(after.LeaseId).IsEqualTo(rotatedLease).Because("the old text installed the new lease after the old one had expired");
                await Assert.That(after.LeaseExpiresAt!.Value).IsGreaterThan(before.LeaseExpiresAt!.Value);
            }
        }

        [Test]
        [Arguments(true)]
        [Arguments(false)]
        public async Task ARotationUnderALiveLeaseRunsTheNextAttemptUnderANewLease(bool carried)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, TimeSpan.Zero, LongLease);
            StoredRows before = await bench.ReadRowsAsync();
            bench.HoldTheSecondAttempt();

            bench.FailTheFirstAttempt();
            await bench.SecondAttemptAsync();

            StoredRows rotated = await bench.ReadRowsAsync();
            await Assert.That(rotated.LeaseId).IsNotNull();
            await Assert.That(rotated.LeaseId).IsNotEqualTo(before.LeaseId);
            await Assert.That(rotated.LeaseExpiresAt!.Value).IsGreaterThan(before.LeaseExpiresAt!.Value);
            await Assert.That(rotated.SupervisorRetryAt).IsNull();
            await Assert.That(rotated.ExternalRecheckAt).IsNull();
            await Assert.That(rotated.Generation).IsEqualTo(before.Generation);
            await Assert.That(rotated.PoolActive).IsEqualTo(before.PoolActive);
            await Assert.That(rotated.CursorAttempt).IsEqualTo((before.CursorAttempt ?? 0) + 1).Because("the run counts the attempt");
            await Assert.That(rotated.AttemptEvents).IsEqualTo(before.AttemptEvents).Because("a claim by another owner would add journal rows");
            await Assert.That(rotated.FastClaim).IsEqualTo(before.FastClaim);
            await Assert.That(rotated.FastLeaseId).IsEqualTo(before.FastClaim && before.FastLeaseId is not null ? rotated.LeaseId : before.FastLeaseId);
            if (!carried)
            {
                await Assert.That(rotated.FastClaim).IsFalse();
            }

            bench.FinishTheSecondAttempt();
            await bench.AssertTheRunSucceedsAfterTwoAttemptsAsync();
        }

        /// <summary>
        /// A delayed retry under a live lease parks the row and runs when it is due. The cases with
        /// <paramref name="parkable"/> false run on the row as the fast path wrote it, with <c>supervisor_waiting</c>
        /// null (defect B-17): before the fix the check <c>intent_check4</c> refused that parking with SQLSTATE 23514,
        /// the host kept the lease, and the retry ran only after the lease expired.
        /// </summary>
        [Test]
        [Arguments(true, true)]
        [Arguments(false, true)]
        [Arguments(true, false)]
        [Arguments(false, false)]
        public async Task AParkingUnderALiveLeaseSchedulesTheRetryAndRunsItWhenItIsDue(bool carried, bool parkable)
        {
            TimeSpan delay = TestTiming.Deadline(RetryDelay);
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, delay, LongLease, parkable);
            await Assert.That(await bench.ReadSupervisorWaitingAsync()).IsEqualTo(parkable ? false : (bool?)null)
                .Because("the case without the classic admission value runs on the row as the fast path wrote it");
            StoredRows before = await bench.ReadRowsAsync();
            DateTimeOffset failedAfter = await bench.DatabaseTimeAsync();

            bench.FailTheFirstAttempt();
            StoredRows parked = await bench.WaitForRowsAsync(rows => rows.LeaseId is null, "the parked row");
            await Assert.That(await bench.ReadSupervisorWaitingAsync()).IsFalse().Because("a parked retry is not a supervised wait");

            DateTimeOffset seenAt = await bench.DatabaseTimeAsync();
            await Assert.That(parked.LeaseExpiresAt).IsNull();
            await Assert.That(parked.SupervisorRetryAt).IsNotNull();
            await Assert.That(parked.ExternalRecheckAt).IsEqualTo(parked.SupervisorRetryAt).Because("both marks derive from one clock sample");
            await Assert.That(parked.SupervisorRetryAt!.Value - delay).IsGreaterThanOrEqualTo(failedAfter);
            await Assert.That(parked.SupervisorRetryAt!.Value - delay).IsLessThanOrEqualTo(seenAt);
            await Assert.That(parked.Generation).IsEqualTo(before.Generation);
            if (carried)
            {
                await Assert.That(parked.AttemptEvents).IsEqualTo(before.AttemptEvents);
                await Assert.That(parked.CursorAttempt).IsEqualTo((before.CursorAttempt ?? 0) + 1).Because("the run counts the attempt at the park, so it survives a restart");
                await Assert.That(parked.FastClaim).IsEqualTo(before.FastClaim);
            }
            else
            {
                await Assert.That(parked.FastClaim).IsFalse();
            }

            await bench.SecondAttemptAsync();
            await Assert.That(await bench.DatabaseTimeAsync()).IsGreaterThanOrEqualTo(parked.SupervisorRetryAt!.Value).Because("the retry does not start before it is due");
            await bench.AssertTheRunSucceedsAfterTwoAttemptsAsync();
        }

        /// <summary>
        /// The document pump can reserve the last slot for a poll just as the carrier timer fires. It releases an
        /// unused slot without sending another wake. The next ordinary sweep must still find the parked retry.
        /// </summary>
        [Test]
        public async Task AParkedRetryKeepsItsWakeWhenTheOnlyLocalSlotIsBusy()
        {
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            var ct = timeout.Token;
            await using var bench = await CarrierBench.StartAsync(carried: true, TimeSpan.FromMinutes(1), LongLease);
            bench.FailTheFirstAttempt();
            await bench.WaitForRowsAsync(rows => rows.LeaseId is null && rows.SupervisorRetryAt is not null, "the parked row");
            var service = bench.Kernel;
            await service.WaitForIdleAsync(ct);
            await Assert.That(service.TryGetPoolKernel(bench.Prefix, out var pool) && pool.NeedsCarrier).IsTrue();
            var slots = pool!.SlotTracker;
            await Assert.That(slots.MaxInFlight).IsEqualTo(1);
            while (slots.TryReserve(1) == 0)
            {
                await slots.WaitForReleaseAsync(TimeSpan.FromSeconds(1), ct);
            }

            try
            {
                pool.CompleteCarrierHintObservation(pool.ReadCarrierHintSequence(), moreWork: false);
                await bench.MakeRetryDueAsync();
                await service.SweepPoolAsync(bench.Prefix, reclaimExpired: true, ct, checkTimedHorizon: true);
                await service.WaitForIdleAsync(ct);
                await Assert.That(pool.CarrierHint).IsTrue().Because("a full pool has not yet inspected the due retry");
            }
            finally
            {
                slots.Release(1);
            }

            await service.SweepPoolAsync(bench.Prefix, reclaimExpired: true, ct);
            await bench.AssertTheRunSucceedsAfterTwoAttemptsAsync();
        }

        [Test]
        [MethodDataSource(nameof(RouteCases))]
        public async Task AWriteUnderALeaseThatIsExpiredAtEntryIsStaleAndTheNextOwnerRetriesTheStep(bool carried, bool park, bool document)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, Lease, document: document);
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park, document) + ", expired at entry", Statement(carried, park, document), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with { StartAfterExpiry = true });

            StoredRows before = bench.LockedRows;
            await AssertBlockedAsync(result, Start(carried, park, document), before);
            await Assert.That(result.BlockObservedAt).IsGreaterThan(result.LeaseExpiry).Because("the write started after the lease had expired");
            await Assert.That(StaleWriteViolations(before, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty();
            await follower.DisposeAsync();
            await bench.AssertTheNextOwnerRetriesOnceAndTheRunSucceedsAsync();
        }

        [Test]
        [MethodDataSource(nameof(RouteCases))]
        public async Task AWriteAfterAnotherOwnerTookTheRowIsStaleAndLeavesTheNewLeaseIntact(bool carried, bool park, bool document)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, Lease, document: document);
            await using LockWaitFollower follower = bench.Follower();
            Guid replacement = Guid.CreateVersion7();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park, document) + ", replaced owner", Statement(carried, park, document), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with
                {
                    HolderSqlBeforeRelease = bench.UpdateRowSql($"lease_id = '{replacement}', lease_expires_at = '{ReplacementLeaseExpiry}'"),
                    Release = LockWaitRelease.Commit,
                });

            StoredRows before = bench.LockedRows;
            await AssertBlockedAsync(result, Start(carried, park, document), before);
            StoredRows taken = before with { LeaseId = replacement, LeaseExpiresAt = DateTimeOffset.Parse(ReplacementLeaseExpiry, CultureInfo.InvariantCulture) };
            await Assert.That(StaleWriteViolations(taken, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty();
        }

        [Test]
        [MethodDataSource(nameof(RouteCases))]
        public async Task AWriteOnARowOfAnotherGenerationIsStaleAndChangesNothing(bool carried, bool park, bool document)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, Lease, document: document);
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park, document) + ", wrong generation", Statement(carried, park, document), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with
                {
                    HolderSqlBeforeRelease = bench.UpdateRowSql($"generation = generation + 1, lease_expires_at = '{ReplacementLeaseExpiry}'"),
                    Release = LockWaitRelease.Commit,
                });

            StoredRows before = bench.LockedRows;
            await AssertBlockedAsync(result, Start(carried, park, document), before);
            StoredRows moved = before with { Generation = before.Generation + 1, LeaseExpiresAt = DateTimeOffset.Parse(ReplacementLeaseExpiry, CultureInfo.InvariantCulture) };
            await Assert.That(StaleWriteViolations(moved, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty()
                .Because("the lease is live and has the same owner, so only the generation rejects the write");
        }

        /// <summary>
        /// The cases of the stale-write tests: (carried, park, document). Each pair of a step and a write runs on the kernel
        /// route and on the document path.
        /// </summary>
        public static IEnumerable<Func<(bool Carried, bool Park, bool Document)>> RouteCases()
        {
            foreach (bool document in new[] { false, true })
            {
                foreach (bool carried in new[] { true, false })
                {
                    foreach (bool park in new[] { false, true })
                    {
                        yield return () => (carried, park, document);
                    }
                }
            }
        }

        /// <summary>
        /// The ledger name of a case. It names the statement that the case blocks: on the document path the carrier or
        /// own-row statement of <see cref="DirectStepExecutionService"/>, and on the kernel route <c>rotate_carrier_v1</c> or
        /// <c>park_carrier_v1</c> for the first (carried start) step or the carried second step.
        /// </summary>
        private static string Name(bool carried, bool park, bool document) => document
            ? (carried ? "carrier " : "direct ") + (park ? "park" : "rotate")
            : (park ? "kernel park_carrier_v1, " : "kernel rotate_carrier_v1, ") + (carried ? "carried step" : "first step");

        private static string Statement(bool carried, bool park, bool document) => (document, carried, park) switch
        {
            (false, _, false) => KernelRotate,
            (false, _, true) => KernelPark,
            (true, true, false) => CarrierRotate,
            (true, true, true) => CarrierPark,
            (true, false, false) => DirectRotate,
            (true, false, true) => DirectPark,
        };

        private static string Start(bool carried, bool park, bool document) => document
            ? (carried ? CarrierStart : DirectStart)
            : (park ? ParkStart : RotateStart);

        /// <summary>
        /// Checks the facts that come before the verdict: exactly the intended statement was seen blocked by the
        /// holder, on the lease that the case read before, and the holder released only after database time had
        /// passed the expiry.
        /// </summary>
        private static async Task AssertBlockedAsync(LockWaitResult<int> result, string statementStart, StoredRows before)
        {
            await Assert.That(result.BlockedProcessIds.Count).IsEqualTo(1);
            await Assert.That(result.BlockedStatements[0].TrimStart()).StartsWith(statementStart);
            await Assert.That(result.LeaseExpiry).IsEqualTo(before.LeaseExpiresAt!.Value);
            await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
        }

        /// <summary>
        /// Returns what is wrong after a rotation or a parking that had no live lease. A correct write changes no
        /// row and starts no attempt, so the list is empty.
        /// </summary>
        private static IReadOnlyList<string> StaleWriteViolations(StoredRows expected, StoredRows after, int attempts)
        {
            List<string> violations = [];
            if (after != expected)
            {
                violations.Add($"The stored rows are {after} and not {expected}.");
            }

            if (attempts != 1)
            {
                violations.Add($"The step ran {attempts} times before the next owner took the row.");
            }

            return violations;
        }

        /// <summary>
        /// The carrier statements of <see cref="DirectStepExecutionService"/> as they were before the fix of B-12.
        /// Each checks the lease in the same scan that finds the row, which is before the row lock, so a lease that
        /// expires during the lock wait still authorizes the write. They stay here as the deliberately broken
        /// implementation.
        /// </summary>
        private static class SqlFromBeforeTheFix
        {
            public const string RotateCarrier = """
                UPDATE bifrost_allocation.intent AS i
                SET lease_id = $3,
                    fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN $3 ELSE i.fast_lease_id END,
                    lease_expires_at = clock_timestamp() + $4
                WHERE i.tenant = $1
                  AND i.work_id = $2
                  AND i.generation = $5
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = $6
                  AND i.lease_expires_at > clock_timestamp()
                RETURNING i.lease_expires_at
                """;

            public const string ParkCarrier = """
                UPDATE bifrost_allocation.intent AS i
                SET lease_id = NULL,
                    lease_expires_at = NULL,
                    external_recheck_at = clock_timestamp() + $3,
                    supervisor_retry_at = clock_timestamp() + $3
                WHERE i.tenant = $1
                  AND i.work_id = $2
                  AND i.generation = $4
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = $5
                  AND i.lease_expires_at > clock_timestamp()
                """;
        }

        /// <summary>
        /// The rows that a rotation or a parking can change: the generation, the lease and the retry marks of the
        /// allocator row, its attempt journal, the attempt counter of the carrier cursor, the open work row of a
        /// parked retry, and the active count of the pool.
        /// </summary>
        private sealed record StoredRows(
            long Generation,
            Guid? LeaseId,
            DateTimeOffset? LeaseExpiresAt,
            DateTimeOffset? ExternalRecheckAt,
            DateTimeOffset? SupervisorRetryAt,
            bool FastClaim,
            Guid? FastLeaseId,
            long AttemptEvents,
            long? CursorAttempt,
            long OpenWorkRows,
            int PoolActive);

        /// <summary>
        /// One private database with the installed migrations and a host that connects as a workload role. The host
        /// runs one run of a two-step workflow until the first attempt of the chosen step is in its handler.
        /// </summary>
        private sealed class CarrierBench : IAsyncDisposable
        {
            private readonly string adminConnectionString;
            private readonly string databaseName;
            private readonly string ownerConnectionString;
            private readonly LockWaitWorkloadRole role;
            private readonly IHost host;
            private readonly int failingInput;
            private readonly TimeSpan retryDelay;
            private readonly TimeSpan lease;
            private readonly bool document;
            private readonly TaskCompletionSource fail = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource retried = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource finish = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private StoredRows? lockedRows;
            private bool holdSecondAttempt;
            private int attempts;
            private WorkflowRun<int>? run;

            private CarrierBench(
                string adminConnectionString,
                string databaseName,
                string ownerConnectionString,
                LockWaitWorkloadRole role,
                string tenant,
                string prefix,
                bool carried,
                TimeSpan retryDelay,
                TimeSpan lease,
                bool document)
            {
                this.adminConnectionString = adminConnectionString;
                this.databaseName = databaseName;
                this.ownerConnectionString = ownerConnectionString;
                this.role = role;
                this.Tenant = tenant;
                this.Prefix = prefix;
                this.failingInput = carried ? 15 : 5;
                this.retryDelay = retryDelay;
                this.lease = lease;
                this.document = document;
                this.host = BuildHost(role.ConnectionString, tenant, prefix, retryDelay, lease, document, this.HandleAsync);
            }

            public string Tenant { get; }

            public string Prefix { get; }

            public Guid WorkId { get; private set; }

            public StoredRows LockedRows => this.lockedRows ?? throw new LockWaitHarnessException("The holder has no row snapshot.");

            public int Attempts => Volatile.Read(ref this.attempts);

            public EmbeddedWorkflowKernelService Kernel => this.host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();

            public Task MakeRetryDueAsync() => ExecuteOnAsync(
                this.ownerConnectionString,
                this.UpdateRowSql("supervisor_retry_at = statement_timestamp(), external_recheck_at = statement_timestamp()"));

            private string RowSql => $"FROM bifrost_allocation.intent WHERE tenant = '{this.Tenant}' AND work_id = '{this.WorkId}'";

            /// <summary>Starts the host and one run, and waits until the first attempt of the chosen step is in its handler.</summary>
            /// <param name="carried">True to fail the second step, which runs on the carrier row. False to fail the first step, on its own row.</param>
            /// <param name="retryDelay">The delay of the retry. Zero makes the host rotate the lease. A delay makes it park the row.</param>
            /// <param name="lease">The duration of the step lease.</param>
            /// <param name="parkable">True to set <c>supervisor_waiting</c> of the row to false, as the classic admission path writes it. False to set it to null, as the fast path writes it (defect B-17).</param>
            /// <param name="document">True to keep the run on the document path, as before task 4.1: a plain pool and a host whose kernel admits no graph (<see cref="EmbeddedWorkflowKernelService.DocumentPathOnly"/>), so <see cref="DirectStepExecutionService"/> runs the steps, the first on its own row and the second on that row as the carrier.</param>
            public static async Task<CarrierBench> StartAsync(bool carried, TimeSpan retryDelay, TimeSpan lease, bool parkable = false, bool document = false)
            {
                string baseConnectionString = LockWaitHarness.RequireConnectionString();
                string databaseName = "carrier_lease_" + Guid.NewGuid().ToString("N");
                string admin = new NpgsqlConnectionStringBuilder(baseConnectionString) { Pooling = false }.ConnectionString;
                await ExecuteOnAsync(admin, $"CREATE DATABASE \"{databaseName}\"");
                string owner = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = databaseName }.ConnectionString;
                CarrierBench? bench = null;
                LockWaitWorkloadRole? role = null;
                try
                {
                    string tenant = "t" + Guid.NewGuid().ToString("N");
                    string prefix = "p" + Guid.NewGuid().ToString("N");
                    using (IHost installer = BuildHost(owner, tenant, prefix, retryDelay, lease, document, static (_, _, _, _) => ValueTask.FromResult(0)))
                    {
                        await installer.Services.MigrateBifrostWorkflowStorageAsync();
                        await installer.Services.MigrateBifrostWorkflowEffectsAsync();
                    }

                    role = await LockWaitWorkloadRole.CreateAsync(owner, await SchemasAsync(owner));
                    bench = new CarrierBench(admin, databaseName, owner, role, tenant, prefix, carried, retryDelay, lease, document);
                    await bench.host.StartAsync();
                    bench.host.Services.GetRequiredService<EmbeddedWorkflowKernelService>().DocumentPathOnly = document;
                    await bench.StartRunAsync();
                    await ExecuteOnAsync(owner, bench.UpdateRowSql(parkable ? "supervisor_waiting = false" : "supervisor_waiting = NULL"));

                    return bench;
                }
                catch
                {
                    if (bench is not null)
                    {
                        await bench.DisposeAsync();
                    }
                    else
                    {
                        if (role is not null)
                        {
                            await role.DisposeAsync();
                        }

                        await ExecuteOnAsync(admin, $"DROP DATABASE IF EXISTS \"{databaseName}\" WITH (FORCE)");
                    }

                    throw;
                }
            }

            /// <summary>Lets the first attempt of the step fail, so the host rotates the lease or parks the row.</summary>
            public void FailTheFirstAttempt() => this.fail.TrySetResult();

            /// <summary>Makes the second attempt wait in its handler, so a case can read the rows while it runs.</summary>
            public void HoldTheSecondAttempt() => this.holdSecondAttempt = true;

            public void FinishTheSecondAttempt() => this.finish.TrySetResult();

            /// <summary>Waits until the second attempt of the step is in its handler.</summary>
            public Task SecondAttemptAsync() => this.retried.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(60)));

            /// <summary>
            /// Returns the write of a host case: the first attempt fails, the host starts its write, and the case
            /// waits until the follower holds the row, which is after the transaction of the write ended.
            /// </summary>
            public Func<CancellationToken, Task<int>> FailAndWaitBehindTheWriteAsync(LockWaitFollower follower) =>
                async cancellationToken =>
                {
                    this.FailTheFirstAttempt();
                    await follower.Rows.WaitAsync(cancellationToken);
                    return this.Attempts;
                };

            /// <summary>Builds the lock-wait case: the holder locks the allocator row of the step and changes nothing.</summary>
            public LockWaitCase<int> Case(string name, string statement, LockWaitFollower follower, Func<CancellationToken, Task<int>> write) =>
                new()
                {
                    Name = name,
                    ConnectionString = this.role.ConnectionString,
                    HolderSql = $"SELECT 1 {this.RowSql} FOR UPDATE",
                    LeaseExpirySql = $"SELECT lease_expires_at {this.RowSql}",
                    BlockedStatement = statement,
                    Follower = follower,
                    Release = LockWaitRelease.Rollback,
                    Write = async token =>
                    {
                        this.lockedRows = await this.ReadRowsAsync();
                        return await write(token);
                    },
                };

            /// <summary>Makes the session that waits behind the write and keeps the row from the next owner.</summary>
            public LockWaitFollower Follower() => new($"SELECT lease_id {this.RowSql} FOR UPDATE");

            public string UpdateRowSql(string assignments) =>
                $"UPDATE bifrost_allocation.intent SET {assignments} WHERE tenant = '{this.Tenant}' AND work_id = '{this.WorkId}'";

            /// <summary>
            /// Runs a carrier statement from before the fix as the workload role, with the parameters that the host
            /// binds for the lease that the step holds.
            /// </summary>
            public async Task RunSqlFromBeforeTheFixAsync(bool park, StoredRows held, Guid rotatedLease, CancellationToken cancellationToken)
            {
                await using NpgsqlConnection connection = new(this.role.ConnectionString);
                await connection.OpenAsync(cancellationToken);
                await using NpgsqlCommand command = new(park ? SqlFromBeforeTheFix.ParkCarrier : SqlFromBeforeTheFix.RotateCarrier, connection);
                command.Parameters.AddWithValue(this.Tenant);
                command.Parameters.AddWithValue(this.WorkId);
                if (park)
                {
                    command.Parameters.AddWithValue(this.retryDelay);
                }
                else
                {
                    command.Parameters.AddWithValue(rotatedLease);
                    command.Parameters.AddWithValue(this.lease);
                }

                command.Parameters.AddWithValue(held.Generation);
                command.Parameters.AddWithValue(held.LeaseId!.Value);
                await command.ExecuteNonQueryAsync(cancellationToken);
            }

            /// <summary>Describes each allocator row of the tenant, for a failure message.</summary>
            public async Task<string> DescribeAllocatorRowsAsync()
            {
                await using NpgsqlConnection connection = new(this.role.ConnectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new(
                    "SELECT string_agg(format('work %s lease %s outcome %s retry %s recheck %s fast %s pool %s', work_id, lease_id, outcome_kind, supervisor_retry_at, external_recheck_at, fast_claim, pool), '; ' ORDER BY work_id) " +
                    "FROM bifrost_allocation.intent WHERE tenant = $1",
                    connection);
                command.Parameters.AddWithValue(this.Tenant);
                return "Allocator rows: " + (await command.ExecuteScalarAsync() as string ?? "none") + ".";
            }

            public async Task<DateTimeOffset> DatabaseTimeAsync() =>
                await LockWaitHarness.DatabaseTimeAsync(this.role.ConnectionString);

            /// <summary>Reads <c>supervisor_waiting</c> of the allocator row of the case: null, true or false.</summary>
            public async Task<bool?> ReadSupervisorWaitingAsync()
            {
                await using NpgsqlConnection connection = new(this.role.ConnectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new("SELECT supervisor_waiting " + this.RowSql, connection);
                return await command.ExecuteScalarAsync() as bool?;
            }

            /// <summary>Reads the rows until they are in the wanted state. The deadline only stops a hang.</summary>
            public async Task<StoredRows> WaitForRowsAsync(Func<StoredRows, bool> wanted, string what)
            {
                using CancellationTokenSource deadline = new(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
                while (true)
                {
                    StoredRows rows = await this.ReadRowsAsync();
                    if (wanted(rows))
                    {
                        return rows;
                    }

                    if (deadline.IsCancellationRequested)
                    {
                        throw new LockWaitHarnessException(
                            $"The case did not see {what}. The rows are {rows}. The step ran {this.Attempts} times. {await this.DescribeAllocatorRowsAsync()}");
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(10));
                }
            }

            public async Task<StoredRows> ReadRowsAsync()
            {
                await using NpgsqlConnection connection = new(this.role.ConnectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new(
                    $"""
                    SELECT i.generation, i.lease_id, i.lease_expires_at, i.external_recheck_at, i.supervisor_retry_at, i.fast_claim, i.fast_lease_id,
                           (SELECT count(*) FROM bifrost_allocation.attempt_event AS a WHERE a.tenant = i.tenant AND a.work_id = i.work_id),
                           {(this.document
                               ? $"(SELECT max(c.sequence) FROM bifrost_allocation.coordinator_record AS c WHERE c.service_schema = '{this.Prefix}doc' AND c.record_kind = 'carrier'),"
                               : "(SELECT max(wr.attempt)::bigint FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = i.tenant),")}
                           (SELECT count(*) FROM bifrost_allocation.open_work AS o WHERE o.tenant = i.tenant AND o.work_id = i.work_id),
                           (SELECT coalesce(max(p.active_count), -1) FROM bifrost_allocation.pool AS p WHERE p.pool = i.pool)
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = '{this.Tenant}' AND i.work_id = '{this.WorkId}'
                    """,
                    connection);
                await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
                if (!await reader.ReadAsync())
                {
                    throw new LockWaitHarnessException("The step has no allocator row.");
                }

                return new StoredRows(
                    reader.GetInt64(0),
                    await reader.IsDBNullAsync(1) ? null : reader.GetGuid(1),
                    await reader.IsDBNullAsync(2) ? null : reader.GetFieldValue<DateTimeOffset>(2),
                    await reader.IsDBNullAsync(3) ? null : reader.GetFieldValue<DateTimeOffset>(3),
                    await reader.IsDBNullAsync(4) ? null : reader.GetFieldValue<DateTimeOffset>(4),
                    reader.GetBoolean(5),
                    await reader.IsDBNullAsync(6) ? null : reader.GetGuid(6),
                    reader.GetInt64(7),
                    await reader.IsDBNullAsync(8) ? null : reader.GetInt64(8),
                    reader.GetInt64(9),
                    reader.GetInt32(10));
            }

            /// <summary>
            /// Waits for the second attempt, which the next owner starts after it claimed the expired row, and for
            /// the run to succeed. The stale write did not become a failure of the run, and the step ran twice.
            /// </summary>
            public async Task AssertTheNextOwnerRetriesOnceAndTheRunSucceedsAsync()
            {
                await this.SecondAttemptAsync();
                await this.AssertTheRunSucceedsAfterTwoAttemptsAsync();
            }

            public async Task AssertTheRunSucceedsAfterTwoAttemptsAsync()
            {
                WorkflowCompletion<int> completion = await this.run!.WaitForCompletionAsync().AsTask().WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
                await Assert.That(completion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(25));
                await Assert.That(this.Attempts).IsEqualTo(2);
            }

            public async ValueTask DisposeAsync()
            {
                this.fail.TrySetResult();
                this.finish.TrySetResult();
                try
                {
                    await this.host.StopAsync();
                }
                finally
                {
                    this.host.Dispose();
                    await this.role.DisposeAsync();
                    using (NpgsqlConnection pooled = new(this.ownerConnectionString))
                    {
                        NpgsqlConnection.ClearPool(pooled);
                    }

                    await ExecuteOnAsync(this.adminConnectionString, $"DROP DATABASE IF EXISTS \"{this.databaseName}\" WITH (FORCE)");
                }
            }

            private static IHost BuildHost(
                string connectionString,
                string tenant,
                string prefix,
                TimeSpan retryDelay,
                TimeSpan lease,
                bool document,
                Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> handler)
            {
                CompiledService service = CompileTwoStepRetryWorkflow(retryDelay);
                WorkflowDeployment deployment = Deployment(service);
                var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
                var routes = new DurableDispatchRoutes(
                    [service.Dispatcher],
                    [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, document
                        ? new() { Pool = 2, PerTenant = 2 }
                        : new() { Pool = 2, PerTenant = 2, MaximumAdmissionWindow = TimeSpan.FromHours(1) }))]);
                return Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
                {
                    options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new KernelTestAllowAllStartPolicy());
                    options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                    options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                    options.Services.AddSingleton<IWorkerEffectPlan>(new FixtureRerunEffectPlan());
                    options.Services.AddBifrostJournalWorkerEffectReconciliation();
                    options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                    options.Services.AddBifrostWorkflowEffects(
                        [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);
                    options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                        .UsePostgres(options, connectionString, schemas)
                        .AddAllRoles<RunGrants>(
                            deployment,
                            routes,
                            NewSupervisorLimits() with { HeartbeatLease = lease },
                            new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 1, ScanBatch = 16 })
                        .Bind(HostJob(service), handler);
                }).Build();
            }

            /// <summary>
            /// Compiles two dispatches in sequence with one retry each. A retry with no delay rotates the lease, and a
            /// retry with a delay parks the row. The workflow with a delay ends with a pure step that has a retry
            /// policy. Since task 4.1 the kernel admits such a step, so that run also takes the kernel route.
            /// </summary>
            private static CompiledService CompileTwoStepRetryWorkflow(TimeSpan retryDelay)
            {
                bool delayed = retryDelay > TimeSpan.Zero;
                var definition = Service.Create("durable-proof");
                var number = new Schema<int>(Schema);
                var job = definition.Job("execute", 1, number, number).In(definition.Pool("logical"));
                job.Recovery(JobRecovery.Idempotent);
                job.Handler("durable.execute");
                var workflow = definition.Workflow("flow", 1, number)
                    .Dispatch(
                        "first",
                        job,
                        dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"),
                        policy => policy.Retry(2, retryDelay))
                    .Dispatch(
                        "second",
                        job,
                        dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, delayed ? "close" : "done"),
                        policy => policy.Retry(2, retryDelay));
                if (delayed)
                {
                    workflow.Step("close", "durable.request", Project, "done", policy => policy.Retry(2, TimeSpan.Zero));
                }

                workflow.End("done");
                var compiled = ServiceCompiler.Compile(definition.Build());
                return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
            }

            private static async Task<string[]> SchemasAsync(string ownerConnectionString)
            {
                await using NpgsqlConnection connection = new(ownerConnectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new(
                    "SELECT nspname FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname NOT IN ('information_schema', 'public') ORDER BY nspname",
                    connection);
                List<string> schemas = [];
                await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    schemas.Add(reader.GetString(0));
                }

                return [.. schemas];
            }

            private static async Task ExecuteOnAsync(string connectionString, string sql)
            {
                await using NpgsqlConnection connection = new(connectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new(sql, connection);
                await command.ExecuteNonQueryAsync();
            }

            private async Task StartRunAsync()
            {
                TimeSpan deadline = TestTiming.Deadline(TimeSpan.FromSeconds(60));
                await using AsyncServiceScope scope = this.host.Services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                CompiledService service = CompileTwoStepRetryWorkflow(this.retryDelay);
                var started = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 5, "lease-case").AsTask().WaitAsync(deadline);
                this.run = started.Run;
                await this.entered.Task.WaitAsync(deadline);
                await using NpgsqlConnection connection = new(this.role.ConnectionString);
                await connection.OpenAsync();
                await using NpgsqlCommand command = new(
                    "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NULL AND lease_id IS NOT NULL",
                    connection);
                command.Parameters.AddWithValue(this.Tenant);
                await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
                if (!await reader.ReadAsync())
                {
                    throw new LockWaitHarnessException("The step in flight has no leased allocator row.");
                }

                this.WorkId = reader.GetGuid(0);
                if (await reader.ReadAsync())
                {
                    throw new LockWaitHarnessException("The run has more than one leased allocator row.");
                }

                await reader.DisposeAsync();
                await this.AssertTheRouteAsync(connection);
            }

            /// <summary>
            /// Checks the route of the run. The kernel route (task 4.1): the run is a kernel run, the allocator row of the step
            /// carries the kernel payload, and the document path stored no carrier cursor. The document path: no kernel run,
            /// and the allocator row carries no kernel payload.
            /// </summary>
            private async Task AssertTheRouteAsync(NpgsqlConnection connection)
            {
                await using NpgsqlCommand command = new(
                    $"""
                    SELECT (SELECT count(*) FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1),
                           (SELECT i.payload LIKE '{Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayloadPrefix}%' FROM bifrost_allocation.intent AS i WHERE i.tenant = $1 AND i.work_id = $2),
                           (SELECT count(*) FROM bifrost_allocation.coordinator_record AS c WHERE c.service_schema = '{this.Prefix}doc' AND c.record_kind = 'carrier')
                    """,
                    connection);
                command.Parameters.AddWithValue(this.Tenant);
                command.Parameters.AddWithValue(this.WorkId);
                await using NpgsqlDataReader route = await command.ExecuteReaderAsync();
                if (this.document)
                {
                    if (!await route.ReadAsync() || route.GetInt64(0) != 0 || await route.IsDBNullAsync(1) || route.GetBoolean(1))
                    {
                        throw new LockWaitHarnessException("The run did not take the document path.");
                    }

                    return;
                }

                if (!await route.ReadAsync() || route.GetInt64(0) != 1 || await route.IsDBNullAsync(1) || !route.GetBoolean(1) || route.GetInt64(2) != 0)
                {
                    throw new LockWaitHarnessException(
                        $"The run did not take the carrier route of the kernel: {route.GetInt64(0)} kernel runs, kernel payload {(await route.IsDBNullAsync(1) ? "none" : route.GetBoolean(1))}, {route.GetInt64(2)} document records.");
                }
            }

            private async ValueTask<int> HandleAsync(IServiceProvider services, int input, JobAttemptContext attempt, CancellationToken cancellationToken)
            {
                if (input != this.failingInput)
                {
                    return input + 10;
                }

                if (Interlocked.Increment(ref this.attempts) == 1)
                {
                    this.entered.TrySetResult();
                    await this.fail.Task.WaitAsync(cancellationToken);
                    throw new InvalidOperationException("The first attempt fails.");
                }

                this.retried.TrySetResult();
                if (this.holdSecondAttempt)
                {
                    await this.finish.Task.WaitAsync(cancellationToken);
                }

                return input + 10;
            }
        }
    }

    /// <summary>
    /// Task 3.10: forced interleavings of the embedded work stop and a kernel write on one run (defect B-11, DR-7).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A holder session takes a row lock. The first write is seen blocked by the holder, then the second write is seen
    /// blocked by another session, both through <c>pg_blocking_pids</c>, and only then does the holder roll back. The stop
    /// (<c>EmbeddedWorkflowKernelStore.StopKernelWorkAsync</c>) locks the generation row before the run row, as every
    /// kernel write does, so no case ends in a deadlock (SQLSTATE 40P01). The cases are a stop with a signal that is
    /// stored in wait mode and a stop with a cross-pool step. The stop reads a snapshot with no lock first (DR-8 (e)), so a
    /// stop of a run that waits at an approval with no active work answers <c>Conflict</c> and takes no lock at all.
    /// </para>
    /// <para>
    /// The control runs the stop with the order from before the fix (the run row, then the generation row) in the
    /// interleaving with the signal, and PostgreSQL then ends one write with 40P01. The run is an embedded run: it has a
    /// service schema, so its generation scope is its own scope. Each case uses a private database.
    /// </para>
    /// </remarks>
    public sealed class KernelStopLockOrderLockWaitTests
    {
        private const string StopRunLock = "commit_transition_v1";

        private const string Fixture = """
            CREATE SCHEMA kt;
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ('p1', 100, 100, 'fifo:1'), ('p2', 100, 100, 'fifo:1');

            CREATE FUNCTION kt.u(n integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS
            $$ SELECT ('00000000-0000-0000-0000-' || lpad(n::text, 12, '0'))::uuid $$;

            SELECT bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['a'], ARRAY[kt.u(100)],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                ARRAY[kt.u(101)], ARRAY[kt.u(102)], ARRAY[kt.u(103)],
                'p1', 100, 100, 64, 64, interval '1 hour', 1, false, 'svc', NULL, 'fifo:1', true, true);
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('t', 'a', 1) ON CONFLICT DO NOTHING;
            """;

        private const string StoreSignal = """
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.apply_wait_inputs_v1('svc', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['a'],
                ARRAY[1]::bigint[], ARRAY[NULL::integer], ARRAY[2::smallint], ARRAY[NULL::uuid], ARRAY['sig-1'], ARRAY['go'],
                p_input_payload => ARRAY['{}'], p_input_sha => ARRAY['sha'], p_store => ARRAY[true], p_wait => true)
            """;

        private const string CrossPool = """
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.hand_off_cross_pool_v1(
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['a'], ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)],
                ARRAY[kt.u(103)], ARRAY['second'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY['eff'], ARRAY[''], ARRAY['p1'], ARRAY['p2'],
                ARRAY[true], ARRAY[kt.u(112)], ARRAY[kt.u(113)], ARRAY[kt.u(111)], ARRAY[100], ARRAY[100], ARRAY[64], ARRAY[64],
                interval '1 minute', true, false)
            """;

        private const string EnterApproval = """
            SELECT o_code FROM bifrost_server.register_wait_v1('svc', 't', 'flow', 1, 'a', 1, 1, kt.u(102), kt.u(103),
                5::smallint, kt.u(105), 'approve', '{"s":2}', '{}', '', 'p1')
            """;

        private const string DecideWithReservedSlot = """
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.apply_wait_inputs_v1('svc', 'p1', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['a'],
                ARRAY[1]::bigint[], ARRAY[2], ARRAY[1::smallint], ARRAY[kt.u(105)], ARRAY[kt.u(500)::text], ARRAY['Approved'],
                p_actor => ARRAY['amy'], p_next_status => ARRAY['Running'], p_next_node => ARRAY['after'],
                p_next_effect_scope => ARRAY['eff'], p_state => ARRAY['{"s":3}'], p_loops => ARRAY['{}'], p_staged => ARRAY['{}'],
                p_next_invocation => ARRAY[kt.u(121)], p_next_work => ARRAY[kt.u(122)], p_next_lease => ARRAY[kt.u(123)],
                p_reserved => ARRAY[true], p_next_pool => ARRAY['p1'], p_workflow_capacity => 100, p_tenant_capacity => 100,
                p_pool_limit => 64, p_tenant_limit => 64, p_lease => interval '1 minute', p_wait => true)
            """;

        private const string StopFromBeforeTheFix = """
            SELECT 1 FROM bifrost_server.workflow_run /* stop from before the fix */
            WHERE tenant = 't' AND workflow_name = 'flow' AND workflow_version = 1 AND scope = 'a' FOR NO KEY UPDATE
            """;

        /// <summary>Runs one forced interleaving of the embedded stop and a kernel write.</summary>
        /// <param name="interleaving">The case.</param>
        /// <returns>A task that completes when the test ends.</returns>
        [Test]
        [Arguments("stop with a signal")]
        [Arguments("stop with a signal, stop from before the fix")]
        [Arguments("stop with a cross-pool step")]
        [Arguments("stop with a reserved-slot apply")]
        public async Task EmbeddedStopAndKernelWriteMeetInOneLockOrder(string interleaving)
        {
            await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
            using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            await InstallAsync(db.ConnectionString, deadline.Token);
            if (interleaving.EndsWith("apply", StringComparison.Ordinal))
            {
                await Assert.That(await TextAsync(db.ConnectionString, EnterApproval, deadline.Token)).IsEqualTo("1");
            }

            var catalog = StopCatalog();
            var job = new VersionedKey("job", 1);
            var intent = new DispatchIntent(
                new WorkflowRunIdentity("t", "a", 1, new VersionedKey("flow", 1), "digest") { ActivationId = "dep" },
                "first",
                Guid.CreateVersion7(),
                Guid.CreateVersion7(),
                job,
                "in.v1",
                Schema,
                "op",
                DateTimeOffset.UtcNow.AddMinutes(5),
                System.Collections.Immutable.ImmutableArray.Create("{}"u8.ToArray()));

            async Task<string> Stop(CancellationToken token)
            {
                await using var source = NpgsqlDataSource.Create(db.ConnectionString);
                var stopped = await EmbeddedWorkflowKernelStore.StopKernelWorkAsync(
                    source, "svc", "t", "flow", 1, "a", U(102), Guid.CreateVersion7(), 0, "amy", "stop", intent, catalog, null, null, () => DateTimeOffset.UtcNow,
                    async (commit, commitToken) =>
                    {
                        await using var connection = await source.OpenConnectionAsync(commitToken);
                        await using var transaction = await connection.BeginTransactionAsync(commitToken);
                        var committed = await EmbeddedWorkflowKernelStore.CommitKernelWorkStopAsync(transaction, commit, commitToken);
                        await transaction.CommitAsync(commitToken);
                        return committed;
                    },
                    token);
                return stopped.Status.ToString();
            }

            async Task<string> OldStop(CancellationToken token)
            {
                await using var connection = new NpgsqlConnection(db.ConnectionString);
                await connection.OpenAsync(token);
                await using var transaction = await connection.BeginTransactionAsync(token);
                await using (var lockRun = new NpgsqlCommand(StopFromBeforeTheFix, connection, transaction))
                {
                    await lockRun.ExecuteNonQueryAsync(token);
                }

                await using (var raise = new NpgsqlCommand("UPDATE bifrost_allocation.generation SET generation = 2 WHERE tenant = 't' AND scope = 'a'", connection, transaction))
                {
                    await raise.ExecuteNonQueryAsync(token);
                }

                await transaction.RollbackAsync(token);
                return "raised";
            }

            Task<string> Sql(string sql, CancellationToken token) => TextAsync(db.ConnectionString, sql, token);
            const string runLock = "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'a' FOR NO KEY UPDATE";
            LockInterleavingCase Case(string holder, Func<CancellationToken, Task<string>> first, string firstStatement, Func<CancellationToken, Task<string>> second, string? secondStatement) => new()
            {
                Name = "embedded " + interleaving,
                ConnectionString = db.ConnectionString,
                HolderSql = holder,
                First = first,
                FirstStatement = firstStatement,
                Second = second,
                SecondStatement = secondStatement,
            };

            LockInterleavingCase forced = interleaving switch
            {
                "stop with a signal" => Case(runLock, Stop, StopRunLock, token => Sql(StoreSignal, token), "apply_wait_inputs_v1"),
                "stop with a signal, stop from before the fix" => Case(runLock, OldStop, "stop from before the fix", token => Sql(StoreSignal, token), "apply_wait_inputs_v1"),
                "stop with a cross-pool step" => Case(
                    "SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'p2' FOR NO KEY UPDATE", token => Sql(CrossPool, token), "hand_off_cross_pool_v1", Stop, StopRunLock),
                "stop with a reserved-slot apply" => Case(
                    "SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'p1' FOR NO KEY UPDATE", token => Sql(DecideWithReservedSlot, token), "apply_wait_inputs_v1", Stop, null),
                _ => throw new ArgumentOutOfRangeException(nameof(interleaving), interleaving, null),
            };

            LockInterleavingResult result = await LockWaitHarness.InterleaveAsync(forced, deadline.Token);
            if (interleaving.EndsWith("from before the fix", StringComparison.Ordinal))
            {
                await Assert.That(result.Deadlocked).IsTrue().Because("a stop that locks the run row before the generation row makes a cycle with the signal: " + result);
                return;
            }

            await Assert.That(result.Deadlocked).IsFalse().Because(result.ToString());
            if (forced.SecondStatement is not null)
            {
                await Assert.That(result.SecondBlockedBy).Contains(result.FirstProcessId).Because("the second write waits in line behind the first: " + result);
            }

            string facts = await TextAsync(
                db.ConnectionString,
                "SELECT status || '/' || generation || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'a'",
                deadline.Token);
            switch (interleaving)
            {
                case "stop with a signal":
                    await Assert.That(result.First).IsEqualTo(nameof(RemoteJobWorkStopStatus.Recorded)).Because(result.ToString());
                    await Assert.That(result.Second).IsEqualTo("0:12").Because("the stop ended the run before the signal took the row: " + result);
                    await Assert.That(facts).IsEqualTo("Cancelled/1/2");
                    break;
                case "stop with a cross-pool step":
                    await Assert.That(result.First).IsEqualTo("0:1").Because(result.ToString());
                    await Assert.That(result.Second).IsEqualTo(nameof(RemoteJobWorkStopStatus.Conflict)).Because("the step moved the run to other work: " + result);
                    await Assert.That(facts).IsEqualTo("Running/1/2");
                    break;
                default:
                    await Assert.That(result.First).IsEqualTo("0:1").Because(result.ToString());
                    await Assert.That(result.Second).IsEqualTo(nameof(RemoteJobWorkStopStatus.Conflict)).Because("the run still waits for approval during the blocked decision: " + result);
                    await Assert.That(await Stop(deadline.Token)).IsEqualTo(nameof(RemoteJobWorkStopStatus.Conflict)).Because("the decision gave the run new work");
                    await Assert.That(facts).IsEqualTo("Running/1/3");
                    break;
            }
        }

        /// <summary>
        /// The binding clause for a work stop (DR-8 (e)). The stop plans the <c>Cancelled</c> continuation of the stopped step,
        /// which runs <c>durable.cancel</c> and the request of the next dispatch, while no session of the stop holds a
        /// transaction with a lock on a run. It then commits the stop and the continuation in one kernel call.
        /// </summary>
        /// <remarks>
        /// Broken control: the same plan made in a transaction that holds the run row, as the old stop route did, is seen
        /// as <c>durable.cancel (open)</c>.
        /// </remarks>
        /// <param name="plansUnderTheLock">True for the broken control.</param>
        /// <returns>A task that completes when the test ends.</returns>
        [Test]
        [Arguments(false)]
        [Arguments(true)]
        public async Task AWorkStopPlansItsContinuationWhileNoKernelRowIsLocked(bool plansUnderTheLock)
        {
            await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
            using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            var token = deadline.Token;
            await InstallAsync(db.ConnectionString, token);
            string application = "kstop-" + Guid.NewGuid().ToString("N")[..12];
            await using var observer = NpgsqlDataSource.Create(db.ConnectionString);
            await using var source = NpgsqlDataSource.Create(db.ConnectionString + ";Application Name=" + application);
            var seen = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
            var graph = Compile(cancellationSuccessor: true);
            var plain = new FixtureBindings(graph.Coordinator, Digest("lock-order"), null);

            JsonElement Observed(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context)
            {
                using var count = observer.CreateCommand(OpenKernelTransactionSql);
                count.Parameters.AddWithValue(application);
                seen.TryAdd((long)count.ExecuteScalar()! == 0 ? binding.Id : binding.Id + " (open)", 0);
                return plain.Invoke(binding, args, context);
            }

            var catalog = StopCatalog(graph, Observed);
            string activationId = catalog.Current.Manifest.Identity;
            string graphDigest = catalog.Current.Manifest.GraphDigest;
            await using (var pin = observer.CreateCommand(
                "WITH pinned AS (UPDATE bifrost_server.workflow_run SET deployment_id = $1, graph_digest = $2, run_origin = $3::jsonb WHERE scope = 'a' RETURNING run_id) " +
                "UPDATE bifrost_server.workflow_checkpoint SET state_envelope = '5'::jsonb WHERE run_id = (SELECT run_id FROM pinned)"))
            {
                pin.Parameters.AddWithValue(activationId);
                pin.Parameters.AddWithValue(graphDigest);
                pin.Parameters.AddWithValue(
                    "{\"c\":\"2026-12-18T00:00:00+00:00\",\"f\":" + JsonSerializer.Serialize(JsonSerializer.Serialize(DateTimeOffset.UtcNow.AddHours(1))) + "}");
                await pin.ExecuteNonQueryAsync(token);
            }

            var intent = new DispatchIntent(
                new WorkflowRunIdentity("t", "a", 1, new VersionedKey("flow", 1), graphDigest) { ActivationId = activationId },
                "first",
                Guid.CreateVersion7(),
                Guid.CreateVersion7(),
                new VersionedKey("execute", 1),
                Schema,
                Schema,
                "op",
                DateTimeOffset.UtcNow.AddMinutes(5),
                System.Collections.Immutable.ImmutableArray.Create("{}"u8.ToArray()));
            Guid decision = Guid.CreateVersion7();
            string status;
            if (plansUnderTheLock)
            {
                await using var connection = await source.OpenConnectionAsync(token);
                await using var transaction = await connection.BeginTransactionAsync(token);
                await using (var lockRun = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'a' FOR NO KEY UPDATE", connection, transaction))
                {
                    await lockRun.ExecuteNonQueryAsync(token);
                }

                var snapshot = await EmbeddedWorkflowKernelStore.ReadKernelWorkStopSnapshotAsync(observer, "svc", "t", "flow", 1, "a", U(102), token);
                var plan = (EmbeddedWorkflowKernelStore.KernelWorkStopPlan.Commit)EmbeddedWorkflowKernelStore.PlanKernelWorkStop(
                    snapshot, "svc", "t", U(102), decision, 0, "amy", "stop", intent, catalog, null, null, DateTimeOffset.UtcNow);
                var committed = await EmbeddedWorkflowKernelStore.CommitKernelWorkStopAsync(transaction, plan, token);
                await transaction.CommitAsync(token);
                status = committed.Code.ToString();
            }
            else
            {
                var stopped = await EmbeddedWorkflowKernelStore.StopKernelWorkAsync(
                    source, "svc", "t", "flow", 1, "a", U(102), decision, 0, "amy", "stop", intent, catalog, null, null, () => DateTimeOffset.UtcNow,
                    async (commit, commitToken) =>
                    {
                        await using var connection = await source.OpenConnectionAsync(commitToken);
                        await using var transaction = await connection.BeginTransactionAsync(commitToken);
                        var committed = await EmbeddedWorkflowKernelStore.CommitKernelWorkStopAsync(transaction, commit, commitToken);
                        await transaction.CommitAsync(commitToken);
                        return committed;
                    },
                    token);
                status = stopped.Status == RemoteJobWorkStopStatus.Recorded ? "Applied" : stopped.Status.ToString();
            }

            await Assert.That(status).IsEqualTo("Applied");
            await Assert.That(await TextAsync(
                db.ConnectionString,
                "SELECT concat_ws('/', wr.status, COALESCE(wr.current_node, '-'), wr.revision, wr.stop_decision_id IS NOT NULL, (SELECT g.generation FROM bifrost_allocation.generation AS g WHERE g.tenant = wr.tenant AND g.scope = wr.scope), (SELECT count(*) FROM bifrost_server.workflow_operator_event WHERE scope = 'a' AND action = 'WorkStop'), (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = 'a')) FROM bifrost_server.workflow_run AS wr WHERE wr.scope = 'a'",
                token)).IsEqualTo("Running/second/2/t/1/1/1");
            await Assert.That(seen.Keys).Contains(plansUnderTheLock ? "durable.cancel (open)" : "durable.cancel");
            if (!plansUnderTheLock)
            {
                await Assert.That(seen.Keys.Where(static key => key.EndsWith(" (open)", StringComparison.Ordinal)).ToArray()).IsEmpty();
            }
        }

        private static Guid U(int n) => Guid.Parse(string.Create(CultureInfo.InvariantCulture, $"00000000-0000-0000-0000-{n:D12}"));

        private static WorkflowActivationCatalog StopCatalog(
            CompiledService? compiled = null, Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? invoke = null)
        {
            var graph = compiled ?? Compile();
            var bindings = new FixtureBindings(graph.Coordinator, Digest("lock-order"), invoke);
            var manifest = ActivationManifest.Create(
                graph.Coordinator,
                graph.Worker,
                bindings.ArtifactDigest,
                bindings.Bindings,
                bindings.Readers,
                [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
                System.Text.Json.JsonSerializer.SerializeToElement(new { release = 0 }));
            return new WorkflowActivationCatalog(new WorkflowActivation(manifest, graph.Coordinator, bindings), []);
        }

        private static async Task InstallAsync(string connectionString, CancellationToken cancellationToken)
        {
            await using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(cancellationToken);
            await using (var allocator = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken))
            {
                await new PostgresAllocator().InitializeAsync(allocator, cancellationToken);
                await allocator.CommitAsync(cancellationToken);
            }

            foreach (string store in new[] { "effects", "workflow" })
            {
                await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
                await Bifrost.Schema.SchemaMigrator.ApplyAsync(store, Bifrost.Schema.SchemaMigrator.CurrentTarget(store), transaction, cancellationToken);
                await transaction.CommitAsync(cancellationToken);
            }

            await using var fixture = new NpgsqlCommand(Fixture, connection);
            await fixture.ExecuteNonQueryAsync(cancellationToken);
        }

        private static async Task<string> TextAsync(string connectionString, string sql, CancellationToken cancellationToken)
        {
            await using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(sql, connection);
            return Convert.ToString(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) ?? string.Empty;
        }
    }

    /// <summary>
    /// A carried step of a kernel run has a recovery path (U-12, DR-8): a fresh host with empty queues finds it and runs it
    /// once. The first host runs the three-step run on the kernel and holds the first step. It stops. The run is then put
    /// in the position that the carrier route commits: no kernel lease and no slot, and an allocator intent of the step in
    /// a pool with an admission window, whose payload names the run. A second host serves that pool. Its pool kernel takes the intent from the
    /// allocator, rebuilds the step from the run row, and runs all three steps under the carrier lease. The held step runs
    /// once more with the same effect id, every step completes once, and the run ends with no open intent, pending row,
    /// slot or queue row. The document path of the same host leaves the intent alone: no visit is stored.
    /// </summary>
    /// <remarks>
    /// Broken control: the intent payload does not name a kernel run, as an intent of a document run with no visit. The
    /// pool kernel then never takes it, and the document path does not either: after the start sweep of the pool kernel,
    /// the intent is still not granted and the run is still carried. Before task 4.1 no pool kernel served such a pool, so
    /// every carried run was in this state.
    /// </remarks>
    /// <param name="marked">False to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [RecoveryCase("CarriedStep", CountHost.Embedded)]
    public async Task AFreshHostTakesACarriedStepOfAKernelRunAndRunsItOnce(bool marked)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var compiled = CompileThreeStepWorkflow();
        var completed = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var effects = new System.Collections.Concurrent.ConcurrentQueue<(int Input, Guid EffectId, string Host)>();
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var windowed = new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = TimeSpan.FromHours(1) };

        try
        {
            WorkflowRunIdentity run;
            string pool;
            await using (var host1 = await StartCarrierHostAsync(compiled, schema, async (input, context, token) =>
            {
                effects.Enqueue((input, context.EffectId, "host1"));
                entered.TrySetResult(true);
                await never.Task.WaitAsync(token);
                return input + 10;
            }, useWorkflowKernel: true))
            {
                run = host1.NewRun(Guid.NewGuid().ToString("N"));
                pool = host1.PhysicalPool;
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await entered.Task.WaitAsync(ct);
            }

            await using (var source = NpgsqlDataSource.Create(connection))
            {
                await using var conn = await source.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, ct);
                await using (var carry = new NpgsqlCommand(
                    """
                    WITH moved AS (
                        UPDATE bifrost_server.workflow_run
                        SET lease_id = NULL, lease_expires_at = NULL, active_work_id = NULL
                        WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4 AND status = 'Running'
                        RETURNING 1)
                    DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $4
                    """,
                    conn,
                    tx))
                {
                    carry.Parameters.AddWithValue(run.Tenant);
                    carry.Parameters.AddWithValue(run.Workflow.Name);
                    carry.Parameters.AddWithValue(run.Workflow.Version);
                    carry.Parameters.AddWithValue(run.Scope);
                    await carry.ExecuteNonQueryAsync(ct);
                }

                foreach (string reset in new[]
                {
                    "UPDATE bifrost_allocation.pool SET active_count = 0 WHERE pool = $1",
                    "UPDATE bifrost_allocation.pool_tenant_active SET active_count = 0 WHERE pool = $1",
                })
                {
                    await using var command = new NpgsqlCommand(reset, conn, tx);
                    command.Parameters.AddWithValue(pool);
                    await command.ExecuteNonQueryAsync(ct);
                }

                string generationScope;
                await using (var scopeRead = new NpgsqlCommand("SELECT scope FROM bifrost_allocation.generation WHERE tenant = $1", conn, tx))
                {
                    scopeRead.Parameters.AddWithValue(run.Tenant);
                    generationScope = (string)(await scopeRead.ExecuteScalarAsync(ct))!;
                }

                var kernelRun = new Bifrost.Durable.Workflow.Kernel.WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, "dep", "digest", run.Generation);
                string payload = marked ? Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayload(kernelRun) : "{\"visit\":\"document\"}";
                var request = new AllocationRequest(
                    run.Tenant, generationScope, run.Generation, Guid.CreateVersion7(), pool, "carried-first", payload, DateTimeOffset.UtcNow.AddHours(1));
                await Assert.That(await new PostgresAllocator().RecordWorkflowIntentAsync(tx, request, new WorkflowPendingLimits { Pool = 64, PerTenant = 16 }, 0, windowed))
                    .IsEqualTo(IntentStatus.Recorded);
                await tx.CommitAsync(ct);
            }

            await using (var host2 = await StartCarrierHostAsync(compiled, schema, (input, context, _) =>
            {
                effects.Enqueue((input, context.EffectId, "host2"));
                completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                return ValueTask.FromResult(input + 10);
            }, limits: windowed, useWorkflowKernel: true))
            {
                var kernelService = host2.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
                await Assert.That(kernelService.TryGetPoolKernel(pool, out var carrierKernel) && carrierKernel.NeedsCarrier).IsTrue()
                    .Because("the host builds a pool kernel for a direct pool that needs a carrier");
                var activation = host2.Services.GetRequiredService<WorkflowActivationCatalog>().Activations.Single();
                await Assert.That(kernelService.EvaluateGraphEligibility(activation, run.Workflow).Eligible).IsTrue()
                    .Because("since task 4.1 step (iv) a graph with its steps in a pool that needs a carrier runs on the kernel");

                if (!marked)
                {
                    while (carrierKernel!.CarrierIntakes < 1)
                    {
                        await Task.Delay(10, ct);
                    }

                    string state = await ScalarTextAsync(
                        connection,
                        "SELECT concat_ws('/', (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND work_id IS NULL), (SELECT status || ':' || (lease_id IS NULL) FROM bifrost_server.workflow_run WHERE scope = $2))",
                        ct,
                        pool,
                        run.Scope);
                    await Assert.That(state).IsEqualTo("1/Running:true")
                        .Because("an intent that names no kernel run is never granted, so the carried run stays where it is");
                    await Assert.That(completed.IsEmpty).IsTrue();
                    return;
                }

                var settled = await WaitForSettledRunAsync(host2, run, useWorkflowKernel: true, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
                await using var query = host2.Documents.QuerySession();
                await Assert.That(await query.Query<WorkflowVisitDocument>().CountAsync(ct)).IsEqualTo(0)
                    .Because("the document path leaves the intent of a kernel run alone");
            }

            await Assert.That(completed.OrderBy(p => p.Key).Select(p => (p.Key, p.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue()
                .Because("every step completes exactly once on the fresh host");
            Guid before = effects.Single(e => e.Host == "host1").EffectId;
            Guid after = effects.Single(e => e.Host == "host2" && e.Input == 5).EffectId;
            await Assert.That(after).IsEqualTo(before).Because("the carried step keeps the effect identity of the run row");
            string census = await ScalarTextAsync(
                connection,
                """
                SELECT concat_ws('/',
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL),
                    (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_slot WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND starts_with(payload, '{"bifrost.kernel.run":')))
                """,
                ct,
                pool,
                run.Scope);
            await Assert.That(census).IsEqualTo("0/0/0/0/1").Because("one carrier carried the three steps, and nothing stays open");
        }
        finally
        {
            never.TrySetResult(true);
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// The worked example of U-10 (defect B-17) on the embedded host: a carried step of a kernel run fails its first
    /// attempt, and its retry settles on its carrier (task 4.1 step (ii)). Host 1 starts the run and stops while it holds
    /// the first step. The run is then put in the carried position in a pool with an admission window, as in
    /// <see cref="AFreshHostTakesACarriedStepOfAKernelRunAndRunsItOnce"/>, and host 2 takes it. With a delay, the first
    /// attempt parks the carrier: the case sees the intent with no lease, the due retry and <c>supervisor_waiting</c>
    /// false, then the pool timer takes the due retry. With no delay, the carrier rotates its lease. Either way the step
    /// runs two attempts with one effect id, the run succeeds, and one carrier carried the run with nothing left open.
    /// </summary>
    /// <remarks>
    /// Broken control (<c>broken</c>): the pool kernel sends the retry to the forms of a kernel lease, as before this step.
    /// They find no kernel lease on a carried run, so no retry is ever parked on the carrier, and a retry with no delay
    /// does not rotate the carrier: it waits for a new claim of the carrier after it lapsed. The case sees both.
    /// </remarks>
    /// <param name="delayed">True for a retry with a delay (park), false for one with none (rotation).</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(false, true)]
    public async Task ACarriedStepThatFailsRetriesOnItsCarrierWithOneEffectId(bool delayed, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(120)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        TimeSpan delay = delayed ? TestTiming.Deadline(TimeSpan.FromSeconds(1)) : TimeSpan.Zero;
        var compiled = CompileCarriedRetryWorkflow(delay);
        var effects = new System.Collections.Concurrent.ConcurrentQueue<(int Input, Guid EffectId)>();
        int firstAttempts = 0;
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var windowed = new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = TimeSpan.FromHours(1) };

        try
        {
            WorkflowRunIdentity run;
            string pool;
            await using (var host1 = await StartCarrierHostAsync(compiled, schema, async (input, context, token) =>
            {
                entered.TrySetResult(true);
                await never.Task.WaitAsync(token);
                return input + 10;
            }, useWorkflowKernel: true))
            {
                run = host1.NewRun(Guid.NewGuid().ToString("N"));
                pool = host1.PhysicalPool;
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await entered.Task.WaitAsync(ct);
            }

            string attempts = await ScalarTextAsync(
                connection,
                "SELECT attempt FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                ct,
                run.Tenant,
                run.Scope);
            await Assert.That(attempts).IsEqualTo("0").Because("host 1 must not reclaim its own expired lease during shutdown and consume a retry");

            await using var host2 = await StartCarrierHostAsync(compiled, schema, (input, context, _) =>
            {
                effects.Enqueue((input, context.EffectId));
                if (input == 5 && Interlocked.Increment(ref firstAttempts) == 1)
                {
                    throw new InvalidOperationException("The first attempt fails.");
                }

                return ValueTask.FromResult(input + 10);
            }, limits: windowed, useWorkflowKernel: true);
            var kernelService = host2.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await Assert.That(kernelService.TryGetPoolKernel(pool, out var carrierKernel) && carrierKernel.NeedsCarrier).IsTrue();
            carrierKernel!.CarrierRetryOnRunRow = broken;
            await CarryKernelRunAsync(connection, run, pool, windowed, ct);
            kernelService.TriggerTimedPoolSweep(pool);

            bool parkedSeen = false;
            string parkedRow = string.Empty;
            await host2.WaitForAsync("a parked carrier or a settled run " + run.Scope, async () =>
            {
                string row = await ScalarTextAsync(
                    connection,
                    """
                    SELECT concat_ws('/', i.lease_id IS NULL, i.supervisor_retry_at IS NOT NULL, i.supervisor_retry_at = i.external_recheck_at,
                           COALESCE(i.supervisor_waiting::text, 'null'), r.status)
                    FROM bifrost_allocation.intent AS i
                    CROSS JOIN bifrost_server.workflow_run AS r
                    WHERE i.pool = $1 AND starts_with(i.payload, '{"bifrost.kernel.run":') AND r.scope = $2
                    """,
                    ct,
                    pool,
                    run.Scope);
                if (row.StartsWith("t/t", StringComparison.Ordinal))
                {
                    parkedSeen = true;
                    parkedRow = row;
                }

                return parkedSeen || row.EndsWith("/Succeeded", StringComparison.Ordinal) ? Guid.Empty : null;
            });

            var settled = await WaitForSettledRunAsync(host2, run, useWorkflowKernel: true, ct);
            string claims = await ScalarTextAsync(
                connection,
                """
                SELECT count(*)
                FROM bifrost_allocation.intent AS i
                JOIN bifrost_allocation.attempt_event AS e ON e.tenant = i.tenant AND e.work_id = i.work_id
                WHERE i.pool = $1 AND starts_with(i.payload, '{"bifrost.kernel.run":') AND e.kind = 1
                """,
                ct,
                pool);
            if (broken)
            {
                await Assert.That(delayed ? parkedSeen.ToString() : claims).IsEqualTo(delayed ? bool.FalseString : "2")
                    .Because("the forms of a kernel lease settle nothing on the carrier: no retry is parked, and the retry waits for a new claim of the lapsed carrier, and the case sees it");
                return;
            }

            await Assert.That(claims).IsEqualTo(delayed ? "2" : "1")
                .Because("a rotation keeps the claim of the carrier, and a parked retry is claimed once more when it is due");

            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            if (delayed)
            {
                await Assert.That(parkedSeen).IsTrue().Because("the delayed retry parks on the carrier");
                await Assert.That(parkedRow).IsEqualTo("t/t/t/false/Running")
                    .Because("the park clears the lease, sets both due marks from one sample and writes supervisor_waiting false (B-17)");
            }

            var first = effects.Where(e => e.Input == 5).ToArray();
            await Assert.That(first.Length).IsEqualTo(2).Because("the failed step runs one new attempt");
            await Assert.That(first[1].EffectId).IsEqualTo(first[0].EffectId).Because("the retry keeps the logical effect id");
            await Assert.That(effects.Count(e => e.Input == 15)).IsEqualTo(1);
            await Assert.That(effects.Count(e => e.Input == 25)).IsEqualTo(1);
            string census = await ScalarTextAsync(
                connection,
                """
                SELECT concat_ws('/',
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL),
                    (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_slot WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND starts_with(payload, '{"bifrost.kernel.run":')))
                """,
                ct,
                pool,
                run.Scope);
            await Assert.That(census).IsEqualTo("0/0/0/0/1").Because("one carrier carried the run through its retry, and nothing stays open");
        }
        finally
        {
            never.TrySetResult(true);
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// The decision for each successor on the embedded host (task 4.1 step (iv), DR-8), and the route assertion for each
    /// kind of pool that needs a carrier: a run crosses from a plain pool to such a pool and back. The first step holds a
    /// kernel lease in the plain pool. Its successor is in a pool of the kind of the case: an admission window, FIFO,
    /// virtual priority, pool-wide virtual priority (share), relaxed priority, a tenant quota or fairness keys. So the host
    /// sends a carrier with the cross-pool call: the commit of the first step writes the allocator intent of the second
    /// step, whose payload names the run, and the host wakes the intake of that pool. The second step runs under the
    /// carrier lease, and the cross-pool call with a carrier source brings the third step back to the plain pool. The run
    /// succeeds on the kernel, one intent served the carrier pool, nothing stays open, and the plain pool wrote no intent.
    /// </summary>
    /// <remarks>
    /// Broken control (<see cref="EmbeddedWorkflowKernelService.SuccessorCarrierDecisionOff"/>): the host sends no carrier
    /// for a successor, as before this step. The case waits for the commit of the first step, an observed revision of the
    /// run, and then sees that the successor in the carrier pool got no allocator intent.
    /// </remarks>
    /// <param name="kind">The kind of the pool of the second step.</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("window", false)]
    [Arguments("fifo", false)]
    [Arguments("virtual", false)]
    [Arguments("share", false)]
    [Arguments("relaxed", false)]
    [Arguments("quota", false)]
    [Arguments("fairness", false)]
    [Arguments("window", true)]
    [Arguments("fifo", true)]
    public async Task ASuccessorInAPoolThatNeedsACarrierGetsItsIntentInTheCommitOfTheStep(string kind, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        var carrierLimits = kind switch
        {
            "window" => new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = TimeSpan.FromHours(1) },
            "fifo" => new AllocationLimits { Pool = 1, PerTenant = 1, FirstInFirstOut = true },
            "virtual" => new AllocationLimits { Pool = 1, PerTenant = 1, VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2)) },
            "share" => new AllocationLimits { Pool = 1, PerTenant = 1, VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), PoolWide: true) },
            "relaxed" => new AllocationLimits { Pool = 3, PerTenant = 1, RelaxedPriority = new(3, 8) },
            "quota" => new AllocationLimits { Pool = 2, PerTenant = 2, Capacity = new TenantCapacityPolicy(1, CapacityMode.Elastic, 2, [new(tenant, 1, 2)]) },
            "fairness" => new AllocationLimits { Pool = 2, PerTenant = 2, FairnessKey = new() { Pending = 1, Concurrency = 1 } },
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        var completed = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        try
        {
            await using var host = await Fixture.StartAsync(
                service: CompileCrossCarrierWorkflow(kind),
                providerSchema: schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, _, _) =>
                {
                    completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                    return ValueTask.FromResult(input + 10);
                },
                productionFastPath: true,
                configureRoute: route => route.Job.Name == "carry" ? route with { Pool = route.Pool + "c", Limits = carrierLimits } : route,
                useWorkflowKernel: true,
                bindEveryJob: true,
                fairnessKey: kind == "fairness" ? ConversationKey : null);
            string plainPool = host.PhysicalPool;
            string carrierPool = plainPool + "c";
            var kernelService = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await Assert.That(kernelService.TryGetPoolKernel(carrierPool, out var carrierKernel) && carrierKernel.NeedsCarrier).IsTrue();
            var activation = host.Services.GetRequiredService<WorkflowActivationCatalog>().Activations.Single();
            var run = host.NewRun(tenant);
            await Assert.That(kernelService.EvaluateGraphEligibility(activation, run.Workflow).Eligible).IsTrue()
                .Because("a graph with a step in a pool that needs a carrier runs on the kernel");
            kernelService.SuccessorCarrierDecisionOff = broken;
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            if (broken)
            {
                await host.WaitForAsync("the commit of the first step of " + run.Scope, async () =>
                    int.Parse(await ScalarTextAsync(connection, "SELECT COALESCE(max(revision), 0) FROM bifrost_server.workflow_run WHERE scope = $1", ct, run.Scope), CultureInfo.InvariantCulture) >= 2
                        ? Guid.Empty
                        : null);
                await Assert.That(await ScalarTextAsync(connection, "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1", ct, carrierPool)).IsEqualTo("0")
                    .Because("with no decision for the successor, the step in the carrier pool gets no allocator intent, and the case sees it");
                return;
            }

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(completed.OrderBy(p => p.Key).Select(p => (p.Key, p.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue();
            string census = await ScalarTextAsync(
                connection,
                """
                SELECT concat_ws('/',
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND starts_with(payload, '{"bifrost.kernel.run":')),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL),
                    (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_server.workflow_slot WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $3))
                """,
                ct,
                carrierPool,
                run.Scope,
                plainPool);
            await Assert.That(census).IsEqualTo("1/0/0/0/0/0")
                .Because("one intent carried the step in the carrier pool, nothing stays open, and the plain pool wrote no intent");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// The outcome sink of a carried step (task 4.1 step (v-a), DR-8). A three-step kernel run starts in a pool with an
    /// admission window, so each step is carried. Each outcome goes through the sink, which plans at the database clock
    /// and makes one fenced call under the carrier claim. In-process: the sink rotates the carrier through
    /// <c>hand_off_v2</c> for each successor in the pool and ends the run through <c>finish_carriers_v2</c>, so one intent
    /// carries the three steps, as before this step. Detached (the form the supervisor will use): each successor goes
    /// through the cross-pool call with a carrier source and the pool itself as the target, so each step has its own intent
    /// and nothing is inherited by rotation; the intake takes each one. Stale: the carrier lease of the first step is
    /// replaced while the step runs, so the sink writes nothing, the run stays at revision 1 and no second intent exists.
    /// </summary>
    /// <remarks>
    /// Broken control (<see cref="EmbeddedWorkflowKernelService.CarrierSinkIgnoresDetachment"/>): the sink treats a
    /// detached caller as the in-process grant. A successor in the same pool then rotates the carrier, one intent carries
    /// the three steps, and the case, which needs one intent for each step, sees it.
    /// </remarks>
    /// <param name="mode">The case: <c>in-process</c>, <c>detached</c>, <c>stale</c>, or <c>broken</c>.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("in-process")]
    [Arguments("detached")]
    [Arguments("stale")]
    [Arguments("broken")]
    public async Task AnOutcomeOfACarriedStepSettlesThroughTheSinkInOneFencedCall(string mode)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var completed = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var windowed = new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = TimeSpan.FromHours(1) };
        try
        {
            await using var host = await StartCarrierHostAsync(CompileThreeStepWorkflow(), schema, async (input, _, _) =>
            {
                if (mode == "stale" && input == 5)
                {
                    entered.TrySetResult(true);
                    await proceed.Task.WaitAsync(ct);
                }

                completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                return input + 10;
            }, limits: windowed, useWorkflowKernel: true);
            string pool = host.PhysicalPool;
            var kernelService = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await Assert.That(kernelService.TryGetPoolKernel(pool, out var carrierKernel) && carrierKernel.NeedsCarrier).IsTrue();
            kernelService.CarriedOutcomesDetached = mode is "detached" or "broken";
            kernelService.CarrierSinkIgnoresDetachment = mode == "broken";
            var run = host.NewRun(Guid.NewGuid().ToString("N"));
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            const string Census = """
                SELECT concat_ws('/',
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND starts_with(payload, '{"bifrost.kernel.run":')),
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL),
                    (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = $2),
                    (SELECT count(*) FROM bifrost_server.workflow_slot WHERE scope = $2))
                """;
            if (mode == "stale")
            {
                await entered.Task.WaitAsync(ct);
                await ScalarTextAsync(
                    connection,
                    "UPDATE bifrost_allocation.intent SET lease_id = gen_random_uuid() WHERE pool = $1 AND outcome_kind IS NULL AND lease_id IS NOT NULL RETURNING 1",
                    ct,
                    pool);
                proceed.TrySetResult(true);
                await host.WaitForAsync("the sink refuses the stale claim of " + run.Scope, () =>
                    Task.FromResult<Guid?>(kernelService.CarriedOutcomesNotApplied >= 1 ? Guid.Empty : null));
                await Assert.That(kernelService.CarriedOutcomesSettled).IsEqualTo(0L);
                string state = await ScalarTextAsync(
                    connection,
                    "SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = $2) || ' ' || (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1)",
                    ct,
                    pool,
                    run.Scope);
                await Assert.That(state).IsEqualTo("Running/1 1")
                    .Because("a stale claim writes nothing: the run keeps its revision and no successor intent is written");
                await Assert.That(completed.ContainsKey(15)).IsFalse();
                return;
            }

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(completed.OrderBy(p => p.Key).Select(p => (p.Key, p.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue()
                .Because("every step runs once");
            await Assert.That(kernelService.CarriedOutcomesSettled).IsEqualTo(3L).Because("each of the three outcomes went through the sink");
            string census = await ScalarTextAsync(connection, Census, ct, pool, run.Scope);
            if (mode == "broken")
            {
                await Assert.That(census).IsNotEqualTo("3/0/0/0/0")
                    .Because("the broken sink rotates the carrier for a detached caller, and the case sees one intent for three steps");
                return;
            }

            await Assert.That(census).IsEqualTo(mode == "detached" ? "3/0/0/0/0" : "1/0/0/0/0")
                .Because(mode == "detached"
                    ? "a detached caller hands each successor to its own intent through the cross-pool call, and nothing stays open"
                    : "the in-process grant rotates one carrier through the three steps, and nothing stays open");
        }
        finally
        {
            proceed.TrySetResult(true);
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// The pinned selection of a kernel step (task 4.1 step (v-b)). The document path pins its choices on the visit when
    /// it admits a step. For the same dispatch intent, the kernel pins the same choices
    /// (<see cref="DurableDispatchRoutes.PinKernelSelection"/>) and builds the allocation request of the carrier intent
    /// from them (<see cref="EmbeddedWorkflowKernelService.CarrierRequest"/>). The route has a fairness key and an
    /// external-work choice, and a second case adds a submission policy. The two requests agree on the fairness key, the
    /// latest external admission, the first grant, the work class and the address, and the payload holds the choices, so a
    /// later reader takes them from the intent. An intent with no choice keeps the payload of the run key only.
    /// </summary>
    /// <remarks>
    /// Broken control: the request as the kernel built it before this step (kept here as a local function), with no pinned
    /// choice. It differs from the request of the visit in the latest external admission, and the case sees it.
    /// </remarks>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AKernelCarrierRequestPinsWhatTheVisitOfTheDocumentPathPins(bool broken)
    {
        var keyed = new AllocationLimits { Pool = 4, PerTenant = 3, FairnessKey = new() { Pending = 1, Concurrency = 1 } };
        await using var fixture = await Fixture.StartAsync(
            pending: new WorkflowPendingLimits { Pool = 8, PerTenant = 4 },
            allocationLimits: keyed,
            fairnessKey: ConversationKey,
            externalWork: value => new(TimeSpan.FromMinutes(value + 2), retainDependencyPermit: false));
        var started = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var visit = (await fixture.ReadVisitAsync(started.InvocationId))!;
        var routes = fixture.Services.GetRequiredService<DurableDispatchRoutes>();
        var intent = visit.Visit.Intent;
        var run = new Bifrost.Durable.Workflow.Kernel.WorkflowKernel.Run(
            intent.Run.Workflow.Name, intent.Run.Workflow.Version, intent.Run.Scope, intent.Run.ActivationId ?? "dep", intent.Run.GraphDigest, intent.Run.Generation);
        await Assert.That(visit.FairnessKey).IsNotNull();
        await Assert.That(visit.ExternalWork).IsNotNull();

        AllocationRequest KernelRequest(Bifrost.Durable.Workflow.Kernel.PinnedSelection selection) =>
            EmbeddedWorkflowKernelService.CarrierRequest(routes, intent.Run.Tenant, run, intent, visit.Route.Pool, visit.Route.Limits, visit.IsContinuation, selection);

        AllocationRequest RequestBeforeThisStep() =>
            new(intent.Run.Tenant, run.Scope, run.Generation, intent.InvocationId, visit.Route.Pool,
                intent.OperationKey + ":" + intent.InvocationId.ToString("N"), Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayload(run), intent.AdmissionDeadline)
            {
                FairnessKey = routes.ProjectFairnessKey(run.GraphDigest, intent.Job, intent.InputBytes.AsSpan()) ?? string.Empty,
                WorkClass = visit.Route.AllocationClass,
                IsContinuation = visit.IsContinuation,
            };

        static string Admission(AllocationRequest request) => string.Join(
            "|",
            request.Tenant,
            request.Scope,
            request.Generation.ToString(CultureInfo.InvariantCulture),
            request.InvocationId.ToString("N"),
            request.Pool,
            request.Deadline.UtcTicks.ToString(CultureInfo.InvariantCulture),
            request.FairnessKey ?? "-",
            request.LatestExternalAdmission.UtcTicks.ToString(CultureInfo.InvariantCulture),
            request.FirstGrantAfter?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? "-",
            request.WorkClass.ToString(),
            request.IsContinuation ? "c" : "f");

        var pinned = routes.PinKernelSelection(intent, inheritedEffectId: null);
        if (broken)
        {
            await Assert.That(Admission(RequestBeforeThisStep())).IsNotEqualTo(Admission(DurableDispatchRoutes.Request(visit)))
                .Because("a request with no pinned choice loses the external-work bound of the visit, and the case sees it");
            return;
        }

        await Assert.That(pinned.FairnessKey).IsEqualTo(visit.FairnessKey);
        await Assert.That(pinned.ExternalWork).IsEqualTo(visit.ExternalWork);
        await Assert.That(pinned.DependencyKey).IsEqualTo(visit.Route.Dependency);
        await Assert.That(pinned.Operations.Count).IsEqualTo(visit.Route.Operations?.Count ?? 0);
        var request = KernelRequest(pinned);
        await Assert.That(Admission(request)).IsEqualTo(Admission(DurableDispatchRoutes.Request(visit)))
            .Because("the kernel admits the step as the document path admits its visit");
        await Assert.That(Bifrost.Durable.Workflow.Kernel.CarrierIntent.TryReadKernelSelection((string)request.Payload!, out var read) && read.Equals(pinned)).IsTrue()
            .Because("the payload holds the pinned choices, so a later reader never selects again");
        await Assert.That(Bifrost.Durable.Workflow.Kernel.CarrierIntent.TryReadKernelPayload((string)request.Payload!, out string name, out _, out string scope) &&
            name == run.WorkflowName && scope == run.Scope).IsTrue();

        var submission = new StandaloneSubmissionPolicy(null, DateTimeOffset.UtcNow.AddMinutes(3).AddTicks(3), WorkflowWorkClass.Default);
        var withSubmission = routes.PinKernelSelection(intent, Guid.CreateVersion7(), submission);
        await Assert.That(Admission(KernelRequest(withSubmission))).IsEqualTo(Admission(DurableDispatchRoutes.Request(visit with { Submission = submission })))
            .Because("a pinned submission gives the first grant of the visit");
        await Assert.That(Bifrost.Durable.Workflow.Kernel.CarrierIntent.TryReadKernelSelection(
            Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayload(run, withSubmission), out var readSubmission) && readSubmission.Equals(withSubmission)).IsTrue();
        await Assert.That(Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayload(run, Bifrost.Durable.Workflow.Kernel.PinnedSelection.None))
            .IsEqualTo($"{{\"bifrost.kernel.run\":{{\"w\":\"{run.WorkflowName}\",\"v\":{run.WorkflowVersion},\"s\":\"{run.Scope}\"}}}}")
            .Because("an intent with no pinned choice keeps the payload of the run key only");
    }

    /// <summary>
    /// A carried step whose admission window passes before any grant has a recovery path (U-12, DR-8), and its pending row
    /// does not stay in the pool. The carrier pool has one place and an admission window of four seconds. Run A takes the
    /// place, and its step waits in its handler. Run B commits its carried step into the pool, so its intent and pending row
    /// wait. The case waits until the database clock passes the deadline of that row, an observed fact, and runs one pass of
    /// the deadline sweeper. Not cancelled: run B ends with the planned <c>DeadlineElapsed</c> continuation (Failed), its
    /// carried step never ran, and the pending count of the pool is 0. Cancelled before the deadline: run B stays Cancelled,
    /// and the pending count is 0. Then run A ends, and the pool is free of pending rows.
    /// </summary>
    /// <remarks>
    /// Broken control (<see cref="WorkflowPendingDeadlineSweeper.KernelCarriersLeftAlone"/>): the sweep leaves a lapsed
    /// carrier alone, as before the repair. After the same pass the pending row is still there, and run B is still carried
    /// (or still Cancelled with its row), and the case sees it.
    /// </remarks>
    /// <param name="cancelled">True to cancel run B while its intent waits.</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task ACarriedStepWhoseAdmissionWindowPassesBeforeAGrantSettlesAndFreesItsPendingRow(bool cancelled, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(120)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        var carrierLimits = new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = TimeSpan.FromSeconds(4) };
        var held = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int carriedSteps = 0;
        try
        {
            await using var host = await Fixture.StartAsync(
                service: CompileCrossCarrierWorkflow("window"),
                providerSchema: schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: async (input, _, token) =>
                {
                    if (input == 15)
                    {
                        Interlocked.Increment(ref carriedSteps);
                        held.TrySetResult(true);
                        await release.Task.WaitAsync(token);
                    }

                    return input + 10;
                },
                productionFastPath: true,
                configureRoute: route => route.Job.Name == "carry" ? route with { Pool = route.Pool + "c", Limits = carrierLimits } : route,
                useWorkflowKernel: true,
                bindEveryJob: true);
            string carrierPool = host.PhysicalPool + "c";
            var sweeper = host.Services.GetServices<IHostedService>().OfType<WorkflowPendingDeadlineSweeper>().Single();
            sweeper.KernelCarriersLeftAlone = broken;
            await host.Services.GetRequiredService<EmbeddedWorkflowKernelService>().WaitForIdleAsync(ct);
            var runA = host.NewRun(tenant);
            var runB = host.NewRun(tenant);
            await Assert.That(await host.Coordinator.StartAsync(runA, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            await held.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(15)), ct);
            await Assert.That(await host.Coordinator.StartAsync(runB, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            await host.WaitForAsync("the waiting intent of the carried step of " + runB.Scope, async () =>
                await ScalarTextAsync(connection, "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", ct, carrierPool) == "1"
                    ? Guid.Empty
                    : null);
            if (cancelled)
            {
                var storedB = await ReadKernelRunStrictAsync(host, runB, ct);
                await host.Coordinator.CancelRunAsync(storedB!.Run, "owner", false, ct);
                await Assert.That(await ScalarTextAsync(connection, "SELECT status FROM bifrost_server.workflow_run WHERE scope = $1", ct, runB.Scope)).IsEqualTo("Cancelled");
            }

            await host.WaitForAsync("the deadline of the pending row of " + runB.Scope, async () =>
                await ScalarTextAsync(
                    connection,
                    "SELECT COALESCE(bool_and(dispatch_deadline <= clock_timestamp()), true) FROM bifrost_allocation.workflow_pending WHERE pool = $1",
                    ct,
                    carrierPool) == bool.TrueString
                    ? Guid.Empty
                    : null);
            await sweeper.SweepOverdueAsync(DurableWorkflowRegistration.DataSource(host.Services), host.Documents, ct);
            string pending = await ScalarTextAsync(connection, "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", ct, carrierPool);
            string statusB = await ScalarTextAsync(connection, "SELECT status FROM bifrost_server.workflow_run WHERE scope = $1", ct, runB.Scope);
            if (broken)
            {
                await Assert.That($"{pending}/{statusB}").IsEqualTo(cancelled ? "1/Cancelled" : "1/Running")
                    .Because("a sweep that leaves the lapsed carrier alone keeps its pending row, and the run stays carried, and the case sees it");
                return;
            }

            if (!cancelled)
            {
                var settledB = await WaitForSettledRunAsync(host, runB, useWorkflowKernel: true, ct);
                await Assert.That(settledB.TerminalOutcome).IsNotEqualTo(EdgeKind.Success);
                statusB = await ScalarTextAsync(connection, "SELECT status FROM bifrost_server.workflow_run WHERE scope = $1", ct, runB.Scope);
            }

            pending = await ScalarTextAsync(connection, "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", ct, carrierPool);
            await Assert.That($"{pending}/{statusB}").IsEqualTo(cancelled ? "0/Cancelled" : "0/Failed")
                .Because("the lapsed carrier settles in one commit: the run takes its DeadlineElapsed continuation, or keeps its end, and the pending row is freed");
            await Assert.That(Volatile.Read(ref carriedSteps)).IsEqualTo(1).Because("the carried step of run B never ran");

            release.TrySetResult(true);
            var settledA = await WaitForSettledRunAsync(host, runA, useWorkflowKernel: true, ct);
            await Assert.That(settledA.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(await ScalarTextAsync(connection, "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", ct, carrierPool)).IsEqualTo("0");
        }
        finally
        {
            release.TrySetResult(true);
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// Task 4.1 step (v-d): a step that needs supervision runs on the kernel. The second step of a three-step run is in a
    /// supervised pool because of <paramref name="kind"/>: an isolated worker (a launcher routed to its job), a launch
    /// spend, a dependency quota, or external work. The run is a kernel run: the attempt supervisor grants the intent of
    /// the step, whose payload names the run, launches the step once under a supervised claim and gives its outcome to the
    /// outcome sink of the kernel, which hands the run to the next step. No visit or run document is written.
    /// </summary>
    /// <remarks>
    /// Broken control (<see cref="EmbeddedWorkflowKernelService.SupervisedKernelAdmissionOff"/>): the kernel refuses every
    /// step that needs supervision, as before this step. The run takes the document path, and the case sees visit
    /// documents and no kernel payload.
    /// </remarks>
    /// <param name="kind">What makes the pool supervised.</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("isolated", false)]
    [Arguments("spend", false)]
    [Arguments("dependency", false)]
    [Arguments("external", false)]
    [Arguments("isolated", true)]
    [Arguments("spend", true)]
    [Arguments("dependency", true)]
    [Arguments("external", true)]
    public async Task AStepThatNeedsSupervisionRunsOnTheKernelThroughTheSupervisorAndTheOutcomeSink(string kind, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        var ran = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 100m };
        try
        {
            await using var host = await Fixture.StartAsync(
                service: CompileCrossCarrierWorkflow("supervised-" + kind),
                providerSchema: schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, _, _) =>
                {
                    ran.AddOrUpdate(input, 1, static (_, count) => count + 1);
                    return ValueTask.FromResult(input + 10);
                },
                productionFastPath: true,
                configureProducer: kind == "isolated"
                    ? services => services.AddBifrostIsolatedWorkerLauncher("carry", provider => provider.GetRequiredService<InProcessWorkerLauncher>())
                    : null,
                externalWork: kind == "external" ? _ => new Bifrost.Core.DispatchExternalWorkOptions(TimeSpan.FromMinutes(10)) : null,
                configureRoute: route => route.Job.Name != "carry"
                    ? route
                    : kind switch
                    {
                        "spend" => route with { Pool = route.Pool + "s", LaunchSpend = 2 },
                        "dependency" => route with { Pool = route.Pool + "s", Dependency = "carry-dependency", DependencyQuota = quota },
                        _ => route with { Pool = route.Pool + "s" },
                    },
                useWorkflowKernel: true,
                bindEveryJob: true);
            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            kernel.SupervisedKernelAdmissionOff = broken;
            string[] supervisedPools = [.. new[] { host.PhysicalPool, host.PhysicalPool + "s" }.Where(kernel.IsSupervisedKernelPool)];
            await Assert.That(supervisedPools.Length).IsEqualTo(1).Because("the case has one supervised pool, and the kernel built a supervised pool kernel for it");
            var run = host.NewRun(tenant);
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            string routeSql = $"""
                SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1)::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND pool = ANY($2) AND starts_with(payload, '{Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayloadPrefix}'))::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = '{schema}doc' AND record_kind IN ('visit', 'run'))::text
                """;
            string route;
            if (broken)
            {
                await host.WaitForAsync("the first visit document of " + run.Scope, async () =>
                    (await ScalarTextAsync(connection, routeSql, ct, tenant, supervisedPools)).EndsWith("/0", StringComparison.Ordinal) ? null : Guid.Empty);
                route = await ScalarTextAsync(connection, routeSql, ct, tenant, supervisedPools);
                await Assert.That(route.StartsWith("0/0/", StringComparison.Ordinal) && route != "0/0/0").IsTrue()
                    .Because($"a kernel that refuses supervised steps sends the run to the document path, and the case sees it ({route})");
                return;
            }

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(ran.OrderBy(static pair => pair.Key).Select(static pair => (pair.Key, pair.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue()
                .Because("every step runs once");
            route = await ScalarTextAsync(connection, routeSql, ct, tenant, supervisedPools);

            await Assert.That(route).IsNotEqualTo("1/0/0").And.StartsWith("1/").And.EndsWith("/0")
                .Because($"the run is a kernel run whose supervised step had a kernel intent, with no document ({route})");
            await using var source = NpgsqlDataSource.Create(connection);
            await using var launches = source.CreateCommand("SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE tenant = $1");
            launches.Parameters.AddWithValue(tenant);
            var carried = new List<WorkflowSupervisorLaunch>();
            await using (var reader = await launches.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    carried.Add(JsonSerializer.Deserialize(reader.GetString(0), DurableDefaultJsonContext.Default.WorkflowSupervisorLaunch)!);
                }
            }

            await Assert.That(carried.Count).IsEqualTo(supervisedPools[0] == host.PhysicalPool ? 2 : 1).Because("the supervisor launched each supervised step once");
            await Assert.That(carried.All(static launch => launch is { KernelRun: true, Phase: SupervisorLaunchPhase.Closed, Outcome: AllocationOutcomeKind.Succeeded }))
                .IsTrue().Because("each launch carried a step of the kernel run and closed with its outcome");
            switch (kind)
            {
                case "spend":
                    await Assert.That(carried.Single().Request.SpendLimit).IsEqualTo(2).Because("the launch spend of the route bounds the launch");
                    break;
                case "dependency":
                    await Assert.That(carried.Single().DependencyKey).IsEqualTo("carry-dependency").Because("the launch held a permit of the dependency quota");
                    break;
                case "external":
                    await Assert.That(carried.All(static launch => launch.InheritedWaitUntil is not null)).IsTrue()
                        .Because("the external deadline came from the pinned external-work choice and the grant of the intent");
                    break;
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// Task 4.1 step (v-e): a batch pool and a submission binding keep the steps of a workflow on the kernel.
    /// <list type="bullet">
    /// <item><description><c>batch</c>: the second step of a three-step run is in a supervised pool that also serves a
    /// keyed batch job of standalone submissions. The pool gets a supervised pool kernel, the step runs on the kernel through
    /// the attempt supervisor, and two submissions of the batch job form one group in the same pool, which settles through
    /// <c>settle_batch_group_v1</c> with one result for each member.</description></item>
    /// <item><description><c>submission</c>: the job of the first and third steps has a submission binding. A step of a
    /// workflow never selects a submission, so the run is a kernel run of a plain pool, with no document.</description></item>
    /// </list>
    /// </summary>
    /// <remarks>
    /// Broken controls: for <c>batch</c>, <see cref="EmbeddedWorkflowKernelService.SupervisedKernelAdmissionOff"/>; for
    /// <c>submission</c>, <see cref="DurableDispatchRoutes.SubmissionBindingsOnDocumentPath"/> (the rule before this step).
    /// Each sends the run to the document path, and the case sees visit documents and no kernel run.
    /// </remarks>
    /// <param name="kind">The batch pool or the submission binding.</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("batch", false)]
    [Arguments("submission", false)]
    [Arguments("batch", true)]
    [Arguments("submission", true)]
    public async Task ABatchPoolAndASubmissionBindingKeepTheStepsOfAWorkflowOnTheKernel(string kind, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        bool batch = kind == "batch";
        var ran = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var sent = new System.Collections.Concurrent.ConcurrentQueue<int>();
        var compiled = CompileCrossCarrierWorkflow(batch ? "supervised-batch" : "submission");
        string service = compiled.Worker.Header.ServiceKey;
        var execute = new JobHandle<int, int>(new(service, "execute", 1), Schema, Schema);
        var carry = new JobHandle<int, int>(new(service, "carry", 1), Schema, Schema);
        var bulk = new JobHandle<int, int>(new(service, "bulk", 1), Schema, Schema);
        var producer = new RemoteJobPrincipal { TenantId = "producer-" + tenant, ActorId = "producer" };
        var grouping = batch
            ? DurableBatchBinding.Create(bulk, new BatchBinding<int>
            {
                KeySelector = "bulk.v1", Select = _ => "one", Input = FixtureFairnessJson.Default.Int32, Pending = 8, PendingPerKey = 8,
            })
            : null;
        ValueTask<int> Work(int input)
        {
            ran.AddOrUpdate(input, 1, static (_, count) => count + 1);
            return ValueTask.FromResult(input + 10);
        }

        try
        {
            await using var host = await Fixture.StartAsync(
                service: compiled,
                providerSchema: schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: batch ? null : (input, _, _) => Work(input),
                remoteOperations: batch
                    ? (workers, _, _) => workers.WithCapabilities(new HashSet<string> { BatchPolicy.Capability })
                        .Bind(execute, (_, input, _, _) => Work(input))
                        .Bind(carry, (_, input, _, _) => Work(input))
                        .AddBatchHandler(bulk, (_, request, _, _) =>
                        {
                            foreach (var member in request.Members)
                            {
                                sent.Enqueue(member.Input);
                            }

                            return ValueTask.FromResult<ImmutableArray<BatchOutcome<int>>>(
                                [.. request.Members.Select(member => new BatchOutcome<int>(member.Id, BatchDisposition.Succeeded, member.Input * 10))]);
                        })
                    : null,
                productionFastPath: true,
                configureProducer: batch
                    ? services =>
                    {
                        services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                        foreach (var key in new[] { execute.Key, carry.Key, bulk.Key })
                        {
                            services.AddSingleton(RemoteJobInput.Create(key, Schema, FixtureFairnessJson.Default.Int32));
                        }

                        services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
                    }
                    : null,
                submission: batch ? null : DurableSubmissionBinding.Create(compiled.Digest, execute, FixtureFairnessJson.Default.Int32,
                    _ => new StandaloneSubmissionPolicy(null, null, WorkflowWorkClass.Batch)),
                configureRoute: route => !batch ? route : route.Job.Name switch
                {
                    "carry" => route with { Pool = route.Pool + "s" },
                    "bulk" => route with { Pool = route.Pool + "s", Batch = grouping },
                    _ => route,
                },
                useWorkflowKernel: true,
                bindEveryJob: !batch);
            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            if (batch)
            {
                kernel.SupervisedKernelAdmissionOff = broken;
            }
            else
            {
                host.Services.GetRequiredService<DurableDispatchRoutes>().SubmissionBindingsOnDocumentPath = broken;
            }

            string[] pools = batch ? [host.PhysicalPool + "s"] : [host.PhysicalPool];
            await Assert.That(kernel.IsSupervisedKernelPool(host.PhysicalPool + "s")).IsEqualTo(batch)
                .Because("a pool that serves a batch job and a workflow step gets a supervised pool kernel");
            var run = host.NewRun(tenant);
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            string routeSql = $"""
                SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1)::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND pool = ANY($2) AND starts_with(payload, '{Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayloadPrefix}'))::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = '{schema}doc' AND record_kind IN ('visit', 'run') AND strpos(payload::text, $1) > 0)::text
                """;
            string route;
            if (broken)
            {
                await host.WaitForAsync("the first visit document of " + run.Scope, async () =>
                    (await ScalarTextAsync(connection, routeSql, ct, tenant, pools)).EndsWith("/0", StringComparison.Ordinal) ? null : Guid.Empty);
                route = await ScalarTextAsync(connection, routeSql, ct, tenant, pools);
                await Assert.That(route.StartsWith("0/0/", StringComparison.Ordinal) && route != "0/0/0").IsTrue()
                    .Because($"the broken rule sends the run to the document path, and the case sees it ({route})");
                return;
            }

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(ran.OrderBy(static pair => pair.Key).Select(static pair => (pair.Key, pair.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue()
                .Because("every step runs once");
            route = await ScalarTextAsync(connection, routeSql, ct, tenant, pools);
            await Assert.That(route).IsEqualTo(batch ? "1/1/0" : "1/0/0")
                .Because($"the run is a kernel run with no document, and only the supervised step has a kernel intent ({route})");
            if (!batch)
            {
                return;
            }

            await using var scope = host.OpenEffectScope();
            var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
            var members = new List<Guid>();
            foreach (int input in new[] { 3, 4 })
            {
                var accepted = (JobStartResult.Accepted)await store.StartAsync(producer, new(1, bulk.Key, $"{tenant}-{input}", Schema, Json(input)), ct);
                members.Add(Guid.Parse(accepted.Receipt.WorkId));
            }

            var values = new List<int>();
            foreach (var member in members)
            {
                JobResultV1? result;
                while ((result = await store.GetResultAsync(producer, bulk.Key, member, ct)) is null)
                {
                    await Task.Delay(25, ct);
                }

                await Assert.That(result.Outcome).IsEqualTo(OutcomeKindV1.Succeeded);
                values.Add(result.Result.GetInt32());
            }

            await Assert.That(values.SequenceEqual([30, 40])).IsTrue().Because("each member has the value that the handler gave it");
            await Assert.That(sent.Order().SequenceEqual([3, 4])).IsTrue().Because("the group was sent once");
            var groups = await SqlSupervisorAndBatchStore.ListBatchGroupsAsync(host.Documents, ct);
            await Assert.That(groups.Count).IsEqualTo(1);
            await Assert.That(groups[0] is { Settled: true, HasReview: false, Reason: BatchFlushReason.Count }).IsTrue()
                .Because("the group sealed at its count and settled through the batch function");
            await Assert.That(groups[0].Template.Route.Pool).IsEqualTo(host.PhysicalPool + "s").Because("the group ran in the batch pool of the kernel");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// U-12, the kernel arm of <c>CarrierWork</c> (task 4.1 step (v-d)): a host stops while the supervisor runs the second
    /// step of a kernel run in a supervised pool (a launch spend on its route). The stop gives the supervised claim back. A
    /// fresh host finds the expired claim, reads the step from the run row and the pinned choices of its intent, runs the
    /// step once more under the same launch and effect identity, and the run ends through the outcome sink. Every other
    /// step runs once, and the run is a kernel run with no document.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [RecoveryCase("CarrierWork", CountHost.Embedded)]
    public async Task AHostThatStopsDuringASupervisedKernelStepLeavesItToAFreshHostThatRunsItWithTheSameEffectId()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(120)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        var limits = NewSupervisorLimits();
        var compiled = CompileCrossCarrierWorkflow("supervised-restart");
        var effects = new System.Collections.Concurrent.ConcurrentQueue<(int Input, Guid EffectId, string Host)>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<Fixture> StartAsync(string name, Func<int, CancellationToken, ValueTask<int>> work) => Fixture.StartAsync(
            service: compiled,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: limits,
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: (input, attempt, token) =>
            {
                effects.Enqueue((input, attempt.EffectId, name));
                return work(input, token);
            },
            productionFastPath: true,
            configureRoute: route => route.Job.Name == "carry" ? route with { Pool = route.Pool + "s", LaunchSpend = 2 } : route,
            useWorkflowKernel: true,
            bindEveryJob: true);
        try
        {
            WorkflowRunIdentity run;
            await using (var first = await StartAsync("first", async (input, token) =>
            {
                if (input == 15)
                {
                    entered.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                }

                return input + 10;
            }))
            {
                await Assert.That(first.Services.GetRequiredService<EmbeddedWorkflowKernelService>().IsSupervisedKernelPool(Pool + schema + "s")).IsTrue();
                run = first.NewRun(tenant);
                await Assert.That(await first.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await entered.Task.WaitAsync(ct);
            }

            await using (var second = await StartAsync("second", (input, _) => ValueTask.FromResult(input + 10)))
            {
                var settled = await WaitForSettledRunAsync(second, run, useWorkflowKernel: true, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            }

            var seen = effects.ToArray();
            await Assert.That(string.Join(",", seen.Select(static effect => $"{effect.Input}@{effect.Host}")))
                .IsEqualTo("5@first,15@first,15@second,25@second")
                .Because("the fresh host runs the interrupted supervised step again and every other step once");
            await Assert.That(seen.Single(static effect => effect is { Input: 15, Host: "second" }).EffectId)
                .IsEqualTo(seen.Single(static effect => effect is { Input: 15, Host: "first" }).EffectId)
                .Because("the step keeps its effect identity across the restart");
            string route = await ScalarTextAsync(
                connection,
                $"""
                SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1)::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.supervisor_launch WHERE tenant = $1)::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = '{schema}doc' AND record_kind IN ('visit', 'run'))::text
                """,
                ct,
                tenant);
            await Assert.That(route).IsEqualTo("1/1/0").Because("one kernel run, one launch of its supervised step, and no document");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// Three dispatches: the first and third in a plain pool, the second in the pool <c>logical</c>, which declares the
    /// ordering or the fairness key of <paramref name="kind"/>, as the route of the case must match its compiled pool.
    /// </summary>
    /// <summary>
    /// The carrier forms of a graph that waits, composes, compensates or starts in the transaction of a caller (task 4.1,
    /// DR-8). Each kind has steps in a pool with an admission window, so the steps are carried, and the run asserts the
    /// kernel route: kernel runs only, one kernel intent for each carried step, and no document.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>sleep</c>: a carried step enters a sleep (<c>register_wait_v1</c> with the carrier claim; the run rests in the plain
    /// pool of its graph), and the step after the sleep is carried again (<c>apply_wait_inputs_v1</c> with a carrier).
    /// <c>drain</c>: the same graph, but the carried step rests in its own pool, so the kernel of that pool drains the due
    /// sleep. <c>fork</c>: a carried step starts two arms whose first steps are carried (<c>start_children_v1</c> with the
    /// carrier claim and the intents of the arms). <c>subworkflow</c>: a carried step starts a child whose step is carried.
    /// <c>compensation</c>: a carried step with a compensation job in the carrier pool succeeds, a carried step after it fails,
    /// and the rollback commits under the carrier claim (<c>commit_transition_v1</c> with a carrier source and a carried
    /// successor); the compensation runs carried. <c>caller</c>: a run whose first step is carried starts in the transaction
    /// of a caller (<c>commit_transition_v1</c> with a carrier at revision 0).
    /// </para>
    /// <para>
    /// Broken controls. <see cref="EmbeddedWorkflowKernelService.CarrierRestsOnDocumentPath"/> restores the refusals of
    /// this piece, so the run of each kind takes the document path and the case sees a document. For <c>drain</c>,
    /// <see cref="EmbeddedWorkflowKernelService.CarrierPoolsDrainNoSleeps"/> stops the drain of the carrier pool: the case
    /// waits until the database clock passes the due time of the sleep, sweeps the pool, and sees the run still waiting.
    /// </para>
    /// </remarks>
    /// <param name="kind">The kind of the graph.</param>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("sleep", false)]
    [Arguments("drain", false)]
    [Arguments("fork", false)]
    [Arguments("subworkflow", false)]
    [Arguments("compensation", false)]
    [Arguments("caller", false)]
    [Arguments("sleep", true)]
    [Arguments("drain", true)]
    [Arguments("fork", true)]
    [Arguments("subworkflow", true)]
    [Arguments("compensation", true)]
    [Arguments("caller", true)]
    public async Task ACarrierGraphThatWaitsComposesCompensatesOrStartsInACallerTransactionRunsOnTheKernel(string kind, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(120)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        var windowed = new AllocationLimits { Pool = 4, PerTenant = 4, MaximumAdmissionWindow = TimeSpan.FromHours(1) };
        var completed = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        var compiled = CompileRestingCarrierWorkflow(kind);
        Fixture? proving = null;
        string provingScope = string.Empty;
        try
        {
            await using var host = await Fixture.StartAsync(
                service: compiled,
                providerSchema: schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, attempt, _) =>
                {
                    completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                    if (kind == "compensation" && input == 5)
                    {
                        proving!.ProveEffect(new OutcomeNotification(new DispatchAddress(tenant, provingScope, 1, attempt.InvocationId), attempt.WorkId, 1));
                    }

                    return kind == "compensation" && input == 15
                        ? throw new NonRetryableJobException("boom")
                        : ValueTask.FromResult(input + 10);
                },
                productionFastPath: true,
                configureRoute: route => route.Job.Name is "carry" or "undo" ? route with { Pool = route.Pool + "c", Limits = windowed } : route,
                useWorkflowKernel: true,
                bindEveryJob: true,
                customBindings: InvokeRestingCarrierBindings);
            string carrierPool = host.PhysicalPool + "c";
            var kernelService = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await Assert.That(kernelService.TryGetPoolKernel(carrierPool, out var carrierKernel) && carrierKernel.NeedsCarrier).IsTrue();
            kernelService.CarrierRestsOnDocumentPath = broken && kind != "drain";
            kernelService.CarriedRestsInStepPool = kind == "drain";
            kernelService.CarrierPoolsDrainNoSleeps = broken && kind == "drain";
            var activation = host.Services.GetRequiredService<WorkflowActivationCatalog>().Activations.Single();
            var run = host.NewRun(tenant);
            proving = host;
            provingScope = run.Scope;
            await Assert.That(kernelService.EvaluateGraphEligibility(activation, run.Workflow).Eligible).IsEqualTo(!broken || kind is "drain" or "caller")
                .Because("a graph that uses a carrier and waits, composes or compensates runs on the kernel");
            string routeSql = $"""
                SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1)::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND pool = $2 AND starts_with(payload, '{Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayloadPrefix}'))::text || '/' ||
                       (SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = '{schema}doc' AND record_kind IN ('visit', 'run') AND strpos(payload::text, $1) > 0)::text
                """;
            if (kind == "caller")
            {
                var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, run.Workflow.Name, run.Workflow.Version, Schema);
                var producer = new DurableWorkflowClient(
                    host.Coordinator, new ProducerPolicy(), new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" }, JsonSerializerOptions.Web);
                await using var callerConnection = await host.Database.OpenConnectionAsync(ct);
                await using var transaction = await callerConnection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, ct);
                var (started, commit) = await producer.StartWorkflowAsync(handle, 5, "caller-" + tenant, transaction, ct);
                await Assert.That(started is WorkflowStartResult.Accepted).IsTrue().Because(started.ToString());
                await transaction.CommitAsync(ct);
                await commit.AfterCommitAsync();
                var accepted = (WorkflowStartResult.Accepted)started;
                run = run with { Scope = accepted.Receipt.Scope, Generation = accepted.Receipt.Generation };
            }
            else
            {
                await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            }

            string route;
            if (broken && kind != "drain")
            {
                await host.WaitForAsync("the first document of " + run.Scope, async () =>
                    (await ScalarTextAsync(connection, routeSql, ct, tenant, carrierPool)).EndsWith("/0", StringComparison.Ordinal) ? null : Guid.Empty);
                route = await ScalarTextAsync(connection, routeSql, ct, tenant, carrierPool);
                await Assert.That(route.StartsWith("0/0/", StringComparison.Ordinal) && route != "0/0/0").IsTrue()
                    .Because($"the refusals of the document path send the run there, and the case sees it ({route})");
                return;
            }

            if (broken)
            {
                const string DueSql = """
                    SELECT CASE WHEN t.due_at < clock_timestamp() THEN 'due' END
                    FROM bifrost_server.workflow_timer AS t
                    JOIN bifrost_server.workflow_queue AS q ON q.tenant = t.tenant AND q.scope = t.scope
                    WHERE t.tenant = $1 AND q.pool = $2
                    """;
                await host.WaitForAsync("the due sleep of " + run.Scope + " in the carrier pool", async () =>
                    await ScalarTextAsync(connection, DueSql, ct, tenant, carrierPool) == "due" ? Guid.Empty : null);
                await kernelService.SweepPoolAsync(carrierPool, reclaimExpired: true, ct, checkTimedHorizon: true);
                string waiting = await ScalarTextAsync(
                    connection, "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", ct, tenant, run.Scope);
                await Assert.That(waiting).IsEqualTo("Waiting")
                    .Because("with no drain, the due sleep in the carrier pool is never applied, and the case sees it");
                await Assert.That(completed.ContainsKey(25)).IsFalse();
                return;
            }

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            (EdgeKind outcome, int state, string expectedRoute) = kind switch
            {
                "sleep" or "drain" => (EdgeKind.Success, 35, "1/2/0"),
                "caller" => (EdgeKind.Success, 35, "1/2/0"),
                "fork" => (EdgeKind.Success, 2525, "3/3/0"),
                "subworkflow" => (EdgeKind.Success, 26015, "2/2/0"),
                "compensation" => (EdgeKind.Failure, 161, "1/2/0"),
                _ => throw new ArgumentOutOfRangeException(nameof(kind)),
            };
            await Assert.That(settled.TerminalOutcome).IsEqualTo(outcome).Because(kind);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(state).Because(kind);
            route = await ScalarTextAsync(connection, routeSql, ct, tenant, carrierPool);
            await Assert.That(route).IsEqualTo(expectedRoute)
                .Because($"kernel runs only, one kernel intent for each carried step, and no document ({route})");
            await Assert.That(await ScalarTextAsync(
                connection,
                """
                SELECT concat_ws('/',
                    (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NULL),
                    (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1),
                    (SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind IN (0, 1, 3)))
                """,
                ct,
                tenant)).IsEqualTo("0/0/0/0").Because("nothing stays open");
            if (kind == "compensation")
            {
                await Assert.That(completed.Keys.Count(input => input < 5)).IsEqualTo(1).Because("the compensation of the first step ran once");
                await Assert.That(completed.GetValueOrDefault(1)).IsEqualTo(1).Because("the compensation input 1 executed once");
                await Assert.That(completed.GetValueOrDefault(15)).IsEqualTo(1).Because("the failed step ran once");
            }
            else
            {
                bool once = kind == "fork"
                    ? completed.Count == 2 && completed.GetValueOrDefault(5) == 1 && completed.GetValueOrDefault(15) == 2
                    : completed.Values.All(count => count == 1);
                await Assert.That(once).IsTrue().Because("each step ran once; the two arms of the fork start from the same state");
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>The bindings of the graphs of <see cref="CompileRestingCarrierWorkflow"/>.</summary>
    private static JsonElement InvokeRestingCarrierBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "durable.request" => args[0],
            "durable.reduce" => args[1],
            "durable.deadline" => context.Facts,
            "durable.merge" => Json(Merge(args[0].GetInt32(), args[1].Deserialize<ImmutableArray<JoinedWorkflowArm<int>>>(JsonSerializerOptions.Web))),
            "kcp.child.in" => Json(KcpChildIn(args[0].GetInt32())),
            "kcp.child.out" => Json(KcpChildOut(args[0].GetInt32(), args[1].GetInt32())),
            "ksaga.comp.req" => Json((int)args[1].GetProperty("sequence").GetInt64()),
            "ksaga.comp.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "ksaga.comp.apply" => Json((args[0].GetInt32() * 10) + args[1].GetInt32()),
            _ => throw new InvalidOperationException("Unknown binding " + binding.Id),
        };

    /// <summary>
    /// Compiles the graphs of <see cref="ACarrierGraphThatWaitsComposesCompensatesOrStartsInACallerTransactionRunsOnTheKernel"/>.
    /// The job <c>execute</c> is in a plain pool, and <c>carry</c> and <c>undo</c> are in the pool that the route moves to a
    /// pool that needs a carrier.
    /// </summary>
    private static CompiledService CompileRestingCarrierWorkflow(string kind)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var job = definition.Job("execute", 1, number, number).In(definition.Pool("plain"));
        job.Recovery(JobRecovery.Idempotent);
        job.Handler("durable.execute");
        var carrierPool = definition.Pool("logical");
        var carry = definition.Job("carry", 1, number, number).In(carrierPool);
        carry.Recovery(JobRecovery.Idempotent);
        carry.Handler("durable.carry");
        var undo = definition.Job("undo", 1, number, number).In(carrierPool);
        undo.Recovery(JobRecovery.Idempotent);
        undo.Handler("durable.undo");
        var flow = definition.Workflow("flow", 1, number);
        switch (kind)
        {
            case "sleep" or "drain":
                flow.Dispatch("first", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"))
                    .Dispatch("second", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "nap"))
                    .Sleep("nap", TimeSpan.FromMilliseconds(30), "third")
                    .Dispatch("third", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "done"))
                    .End("done");
                break;
            case "caller":
                flow.Dispatch("first", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"))
                    .Dispatch("second", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "third"))
                    .Dispatch("third", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "done"))
                    .End("done");
                break;
            case "fork":
                flow.Dispatch("first", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "split"))
                    .Fork("split", "a-arm", "b-arm")
                    .Dispatch("a-arm", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "join"))
                    .Dispatch("b-arm", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "join"))
                    .JoinAll("join", "done", "durable.merge", Merge, "a-arm", "b-arm")
                    .End("done");
                break;
            case "subworkflow":
                var leaf = definition.Workflow("leaf", 1, number)
                    .Dispatch("leaf-step", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "leaf-done"))
                    .End("leaf-done");
                flow.Dispatch("first", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "call"))
                    .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
                    .End("done");
                break;
            case "compensation":
                flow.Dispatch(
                        "first",
                        carry,
                        d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "boom"),
                        p => p.CompensateJob(
                            "undo-first",
                            undo,
                            "ksaga.comp.req",
                            KCompSagaReq,
                            onSuccessBinding: "ksaga.comp.apply",
                            onSuccess: KCompSagaApply,
                            deadlineBinding: "ksaga.comp.dl",
                            deadline: KCompSagaDeadline))
                    .Dispatch("boom", carry, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "done"))
                    .End("done");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(kind));
        }

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static CompiledService CompileCrossCarrierWorkflow(string kind)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var job = definition.Job("execute", 1, number, number).In(definition.Pool("plain"));
        job.Recovery(JobRecovery.Idempotent);
        job.Handler("durable.execute");
        var carrierPool = definition.Pool("logical");
        switch (kind)
        {
            case "fifo":
                carrierPool.OrderBy(PoolOrdering.FirstInFirstOut);
                break;
            case "share":
                carrierPool.OrderBy(PoolOrdering.PoolWidePriority);
                break;
            case "relaxed":
                carrierPool.OrderBy(PoolOrdering.TenantRotationRelaxedPriority);
                break;
            case "fairness":
                carrierPool.FairnessKey("durable.conversation", number, ConversationKey);
                break;
        }

        var carry = definition.Job("carry", 1, number, number).In(carrierPool);
        carry.Recovery(JobRecovery.Idempotent);
        carry.Handler("durable.carry");
        if (kind == "supervised-dependency")
        {
            carry.RequiresDependency("carry-dependency");
        }

        if (kind == "supervised-batch")
        {
            var bulk = definition.Job("bulk", 1, number, number).In(carrierPool);
            bulk.Recovery(JobRecovery.Idempotent);
            bulk.Handler("durable.bulk");
            bulk.Batch = new() { KeySelector = "bulk.v1", MaxItems = 2, MaxAge = TimeSpan.FromSeconds(30), MaxBytes = 32, MaxAttempts = 2 };
        }

        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", carry, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");
        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    /// <summary>
    /// Puts a kernel run in the position that the carrier route commits: no kernel lease, no slot and no active work, and an
    /// allocator intent of its step in <paramref name="pool"/> whose payload names the run, recorded by the allocator.
    /// </summary>
    private static async Task CarryKernelRunAsync(string connection, WorkflowRunIdentity run, string pool, AllocationLimits limits, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(connection);
        await using var conn = await source.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, ct);
        await using (var carry = new NpgsqlCommand(
            """
            WITH moved AS (
                UPDATE bifrost_server.workflow_run
                SET lease_id = NULL, lease_expires_at = NULL, active_work_id = NULL
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4 AND status = 'Running'
                RETURNING 1)
            DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $4
            """,
            conn,
            tx))
        {
            carry.Parameters.AddWithValue(run.Tenant);
            carry.Parameters.AddWithValue(run.Workflow.Name);
            carry.Parameters.AddWithValue(run.Workflow.Version);
            carry.Parameters.AddWithValue(run.Scope);
            await carry.ExecuteNonQueryAsync(ct);
        }

        foreach (string reset in new[]
        {
            "UPDATE bifrost_allocation.pool SET active_count = 0 WHERE pool = $1",
            "UPDATE bifrost_allocation.pool_tenant_active SET active_count = 0 WHERE pool = $1",
        })
        {
            await using var command = new NpgsqlCommand(reset, conn, tx);
            command.Parameters.AddWithValue(pool);
            await command.ExecuteNonQueryAsync(ct);
        }

        string generationScope;
        await using (var scopeRead = new NpgsqlCommand("SELECT scope FROM bifrost_allocation.generation WHERE tenant = $1", conn, tx))
        {
            scopeRead.Parameters.AddWithValue(run.Tenant);
            generationScope = (string)(await scopeRead.ExecuteScalarAsync(ct))!;
        }

        var kernelRun = new Bifrost.Durable.Workflow.Kernel.WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, "dep", "digest", run.Generation);
        var request = new AllocationRequest(
            run.Tenant, generationScope, run.Generation, Guid.CreateVersion7(), pool, "carried-first",
            Bifrost.Durable.Workflow.Kernel.CarrierIntent.KernelPayload(kernelRun), DateTimeOffset.UtcNow.AddHours(1));
        await Assert.That(await new PostgresAllocator().RecordWorkflowIntentAsync(tx, request, new WorkflowPendingLimits { Pool = 64, PerTenant = 16 }, 0, limits))
            .IsEqualTo(IntentStatus.Recorded);
        await tx.CommitAsync(ct);
    }

    /// <summary>The three-step workflow of the carrier cases, with a retry of two attempts and <paramref name="delay"/> on its first dispatch.</summary>
    private static CompiledService CompileCarriedRetryWorkflow(TimeSpan delay)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var job = definition.Job("execute", 1, number, number).In(definition.Pool("logical"));
        job.Recovery(JobRecovery.Idempotent);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch(
                "first",
                job,
                dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"),
                policy => policy.Retry(2, delay))
            .Dispatch("second", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");
        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static async Task<string> ScalarTextAsync(string connection, string sql, CancellationToken cancellationToken, params object[] parameters)
    {
        await using var source = NpgsqlDataSource.Create(connection);
        await using var command = source.CreateCommand(sql);
        foreach (object parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return Convert.ToString(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) ?? string.Empty;
    }
}
