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
            LockInterleavingCase Case(string holder, Func<CancellationToken, Task<string>> first, string firstStatement, Func<CancellationToken, Task<string>> second, string secondStatement) => new()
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
                    "SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'p1' FOR NO KEY UPDATE", token => Sql(DecideWithReservedSlot, token), "apply_wait_inputs_v1", Stop, StopRunLock),
                _ => throw new ArgumentOutOfRangeException(nameof(interleaving), interleaving, null),
            };

            if (interleaving.EndsWith("apply", StringComparison.Ordinal))
            {
                await Assert.That(await Sql(DecideWithReservedSlot, deadline.Token)).IsEqualTo("0:1");
                await Assert.That(await Stop(deadline.Token)).IsEqualTo(nameof(RemoteJobWorkStopStatus.Conflict))
                    .Because("the run waits at the approval with no active work, so the snapshot of the stop answers with no lock");
                await Assert.That(await TextAsync(
                    db.ConnectionString,
                    "SELECT status || '/' || generation || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'a'",
                    deadline.Token)).IsEqualTo("Running/1/3");
                return;
            }

            LockInterleavingResult result = await LockWaitHarness.InterleaveAsync(forced, deadline.Token);
            if (interleaving.EndsWith("from before the fix", StringComparison.Ordinal))
            {
                await Assert.That(result.Deadlocked).IsTrue().Because("a stop that locks the run row before the generation row makes a cycle with the signal: " + result);
                return;
            }

            await Assert.That(result.Deadlocked).IsFalse().Because(result.ToString());
            await Assert.That(result.SecondBlockedBy).Contains(result.FirstProcessId).Because("the second write waits in line behind the first: " + result);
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
                    await Assert.That(result.Second).IsEqualTo(nameof(RemoteJobWorkStopStatus.Conflict)).Because("the decision gave the run new work: " + result);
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
}
