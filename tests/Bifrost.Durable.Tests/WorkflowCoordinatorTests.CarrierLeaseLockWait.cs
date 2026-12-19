// =============================================================================
// <copyright file="WorkflowCoordinatorTests.CarrierLeaseLockWait.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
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
    /// A real host runs a two-step workflow as a workload role, on installed migrations. The first step runs on its
    /// own allocator row. The second step is carried: it runs on the row of the first step, the carrier. A step
    /// fails once, so the host rotates the lease or parks the row. Each case starts at the public entry point,
    /// which is the start of a run, and checks the stored rows and the result of the run. The step's own row is
    /// the ordinary direct control: its statements already lock first, and they run beside the carrier cases.
    /// </para>
    /// <para>
    /// The host continues after a stale write: the next owner claims the expired row and runs the step again. A
    /// follower session waits for the row behind the write, so the case reads the rows before the next owner. The
    /// pool of the host has one place, so the next owner cannot start while the first attempt is in flight. The
    /// two control cases run the SQL text from before the fix through the same lock-wait case, and that text must
    /// write after the lease expired. A case fails, and never skips, when the database is missing.
    /// </para>
    /// <para>
    /// The fast path leaves <c>supervisor_waiting</c> of an allocator row null, and the check <c>intent_check4</c>
    /// then rejects each parking of that row with an error, also under a live lease. A case that needs a parking
    /// to be stored sets the column of the row to false first, as the classic admission path does. The stale
    /// cases also run on the row as the fast path wrote it.
    /// </para>
    /// </remarks>
    public sealed class CarrierLeaseLockWaitTests
    {
        private const string CarrierStart = "WITH locked_carrier AS MATERIALIZED (";
        private const string DirectStart = "WITH locked AS MATERIALIZED (";
        private const string StartFromBeforeTheFix = "UPDATE bifrost_allocation.intent AS i";
        private const string CarrierRotate = "fast_lease_id = CASE WHEN";
        private const string CarrierPark = "supervisor_retry_at = live_carrier.now + $3";
        private const string CarrierParkFromBeforeTheFix = "supervisor_retry_at = clock_timestamp() + $3";
        private const string DirectRotate = "rotated AS MATERIALIZED";
        private const string DirectPark = "parked AS MATERIALIZED";
        private const string ReplacementLeaseExpiry = "2099-01-01T00:00:00+00";

        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(6);
        private static readonly TimeSpan LongLease = TimeSpan.FromMinutes(5);
        private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

        [Test]
        [Arguments(true, false, false)]
        [Arguments(true, true, false)]
        [Arguments(true, true, true)]
        [Arguments(false, false, false)]
        [Arguments(false, true, false)]
        [Arguments(false, true, true)]
        public async Task AWriteWhoseLeaseExpiresDuringTheLockWaitIsStaleAndTheNextOwnerRetriesTheStep(bool carried, bool park, bool parkable)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, TestTiming.Deadline(Lease), parkable);
            StoredRows before = await bench.ReadRowsAsync();
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(bench.Case(Name(carried, park), Statement(carried, park), follower, bench.FailAndWaitBehindTheWriteAsync(follower)));

            await AssertBlockedAsync(result, carried ? CarrierStart : DirectStart, before);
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
            await using CarrierBench bench = await CarrierBench.StartAsync(carried: true, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, TestTiming.Deadline(Lease), parkable: park);
            StoredRows before = await bench.ReadRowsAsync();
            await using LockWaitFollower follower = bench.Follower();
            Guid rotatedLease = Guid.CreateVersion7();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(bench.Case(
                Name(carried: true, park) + ", SQL from before the fix",
                park ? CarrierParkFromBeforeTheFix : CarrierRotate,
                follower,
                async token =>
                {
                    await bench.RunSqlFromBeforeTheFixAsync(park, before, rotatedLease, token);
                    await follower.Rows.WaitAsync(token);
                    return bench.Attempts;
                }));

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
            if (carried)
            {
                await Assert.That(rotated.PoolActive).IsEqualTo(before.PoolActive);
                await Assert.That(rotated.CursorAttempt).IsEqualTo((before.CursorAttempt ?? 0) + 1).Because("the carrier cursor counts the attempt");
                await Assert.That(rotated.AttemptEvents).IsEqualTo(before.AttemptEvents).Because("a claim by another owner would add journal rows");
                await Assert.That(rotated.FastClaim).IsEqualTo(before.FastClaim);
                await Assert.That(rotated.FastLeaseId).IsEqualTo(before.FastClaim && before.FastLeaseId is not null ? rotated.LeaseId : before.FastLeaseId);
            }
            else
            {
                await Assert.That(rotated.AttemptEvents).IsGreaterThan(before.AttemptEvents).Because("the step's own row keeps an attempt journal");
                await Assert.That(rotated.FastClaim).IsFalse();
            }

            bench.FinishTheSecondAttempt();
            await bench.AssertTheRunSucceedsAfterTwoAttemptsAsync();
        }

        [Test]
        [Arguments(true)]
        [Arguments(false)]
        public async Task AParkingUnderALiveLeaseSchedulesTheRetryAndRunsItWhenItIsDue(bool carried)
        {
            TimeSpan delay = TestTiming.Deadline(RetryDelay);
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, delay, LongLease, parkable: true);
            StoredRows before = await bench.ReadRowsAsync();
            DateTimeOffset failedAfter = await bench.DatabaseTimeAsync();

            bench.FailTheFirstAttempt();
            StoredRows parked = await bench.WaitForRowsAsync(rows => rows.LeaseId is null, "the parked row");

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
                await Assert.That(parked.CursorAttempt).IsEqualTo(before.CursorAttempt);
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

        [Test]
        [Arguments(true, false)]
        [Arguments(true, true)]
        [Arguments(false, false)]
        [Arguments(false, true)]
        public async Task AWriteUnderALeaseThatIsExpiredAtEntryIsStaleAndTheNextOwnerRetriesTheStep(bool carried, bool park)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, TestTiming.Deadline(Lease));
            StoredRows before = await bench.ReadRowsAsync();
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park) + ", expired at entry", Statement(carried, park), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with { StartAfterExpiry = true });

            await AssertBlockedAsync(result, carried ? CarrierStart : DirectStart, before);
            await Assert.That(result.BlockObservedAt).IsGreaterThan(result.LeaseExpiry).Because("the write started after the lease had expired");
            await Assert.That(StaleWriteViolations(before, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty();
            await follower.DisposeAsync();
            await bench.AssertTheNextOwnerRetriesOnceAndTheRunSucceedsAsync();
        }

        [Test]
        [Arguments(true, false)]
        [Arguments(true, true)]
        [Arguments(false, false)]
        [Arguments(false, true)]
        public async Task AWriteAfterAnotherOwnerTookTheRowIsStaleAndLeavesTheNewLeaseIntact(bool carried, bool park)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, TestTiming.Deadline(Lease));
            StoredRows before = await bench.ReadRowsAsync();
            await using LockWaitFollower follower = bench.Follower();
            Guid replacement = Guid.CreateVersion7();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park) + ", replaced owner", Statement(carried, park), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with
                {
                    HolderSqlBeforeRelease = bench.UpdateRowSql($"lease_id = '{replacement}', lease_expires_at = '{ReplacementLeaseExpiry}'"),
                    Release = LockWaitRelease.Commit,
                });

            await AssertBlockedAsync(result, carried ? CarrierStart : DirectStart, before);
            StoredRows taken = before with { LeaseId = replacement, LeaseExpiresAt = DateTimeOffset.Parse(ReplacementLeaseExpiry, CultureInfo.InvariantCulture) };
            await Assert.That(StaleWriteViolations(taken, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty();
        }

        [Test]
        [Arguments(true, false)]
        [Arguments(true, true)]
        [Arguments(false, false)]
        [Arguments(false, true)]
        public async Task AWriteOnARowOfAnotherGenerationIsStaleAndChangesNothing(bool carried, bool park)
        {
            await using CarrierBench bench = await CarrierBench.StartAsync(carried, park ? TestTiming.Deadline(RetryDelay) : TimeSpan.Zero, TestTiming.Deadline(Lease));
            StoredRows before = await bench.ReadRowsAsync();
            await using LockWaitFollower follower = bench.Follower();

            LockWaitResult<int> result = await LockWaitHarness.RunAsync(
                bench.Case(Name(carried, park) + ", wrong generation", Statement(carried, park), follower, bench.FailAndWaitBehindTheWriteAsync(follower)) with
                {
                    HolderSqlBeforeRelease = bench.UpdateRowSql($"generation = generation + 1, lease_expires_at = '{ReplacementLeaseExpiry}'"),
                    Release = LockWaitRelease.Commit,
                });

            await AssertBlockedAsync(result, carried ? CarrierStart : DirectStart, before);
            StoredRows moved = before with { Generation = before.Generation + 1, LeaseExpiresAt = DateTimeOffset.Parse(ReplacementLeaseExpiry, CultureInfo.InvariantCulture) };
            await Assert.That(StaleWriteViolations(moved, await bench.ReadRowsAsync(), result.RequireOutcome())).IsEmpty()
                .Because("the lease is live and has the same owner, so only the generation rejects the write");
        }

        private static string Name(bool carried, bool park) => (carried ? "carrier " : "direct ") + (park ? "park" : "rotate");

        private static string Statement(bool carried, bool park) => (carried, park) switch
        {
            (true, false) => CarrierRotate,
            (true, true) => CarrierPark,
            (false, false) => DirectRotate,
            (false, true) => DirectPark,
        };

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
            private readonly TaskCompletionSource fail = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource retried = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource finish = new(TaskCreationOptions.RunContinuationsAsynchronously);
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
                TimeSpan lease)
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
                this.host = BuildHost(role.ConnectionString, tenant, prefix, retryDelay, lease, this.HandleAsync);
            }

            public string Tenant { get; }

            public string Prefix { get; }

            public Guid WorkId { get; private set; }

            public int Attempts => Volatile.Read(ref this.attempts);

            private string RowSql => $"FROM bifrost_allocation.intent WHERE tenant = '{this.Tenant}' AND work_id = '{this.WorkId}'";

            /// <summary>Starts the host and one run, and waits until the first attempt of the chosen step is in its handler.</summary>
            /// <param name="carried">True to fail the second step, which runs on the carrier row. False to fail the first step, on its own row.</param>
            /// <param name="retryDelay">The delay of the retry. Zero makes the host rotate the lease. A delay makes it park the row.</param>
            /// <param name="lease">The duration of the step lease.</param>
            /// <param name="parkable">True to set <c>supervisor_waiting</c> of the row to false, so that the row accepts a parking.</param>
            public static async Task<CarrierBench> StartAsync(bool carried, TimeSpan retryDelay, TimeSpan lease, bool parkable = false)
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
                    using (IHost installer = BuildHost(owner, tenant, prefix, retryDelay, lease, static (_, _, _, _) => ValueTask.FromResult(0)))
                    {
                        await installer.Services.MigrateBifrostWorkflowStorageAsync();
                        await installer.Services.MigrateBifrostWorkflowEffectsAsync();
                    }

                    role = await LockWaitWorkloadRole.CreateAsync(owner, await SchemasAsync(owner));
                    bench = new CarrierBench(admin, databaseName, owner, role, tenant, prefix, carried, retryDelay, lease);
                    await bench.host.StartAsync();
                    await bench.StartRunAsync();
                    if (parkable)
                    {
                        await ExecuteOnAsync(owner, bench.UpdateRowSql("supervisor_waiting = false"));
                    }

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
                    Write = write,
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
                           (SELECT max(c.sequence) FROM bifrost_allocation.coordinator_record AS c WHERE c.service_schema = '{this.Prefix}doc' AND c.record_kind = 'carrier'),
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
                Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> handler)
            {
                CompiledService service = CompileTwoStepRetryWorkflow(retryDelay);
                WorkflowDeployment deployment = Deployment(service);
                var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
                var routes = new DurableDispatchRoutes(
                    [service.Dispatcher],
                    [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 2 }))]);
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
                            new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 1, ScanBatch = 16 },
                            retryDelay > TimeSpan.Zero ? null : workflow => workflow.UseWorkflowKernel = false)
                        .Bind(HostJob(service), handler);
                }).Build();
            }

            /// <summary>
            /// Compiles two dispatches in sequence with one retry each. A retry with no delay rotates the lease, and
            /// the host then sets <c>UseWorkflowKernel</c> to false. A retry with a delay parks the row. A direct pool
            /// accepts a delayed retry only when the kernel option is on, so that host keeps the option. Its workflow
            /// ends with a pure step that has a retry policy, which the kernel does not run, so the run still uses
            /// the allocator rows and carries the second dispatch.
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
}
