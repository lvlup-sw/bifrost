// =============================================================================
// <copyright file="ServerWorkflowStore.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for single-FIFO direct claim and completion lanes.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    /// <summary>
    /// Prepared single-FIFO claim and completion lane session for direct allocator fast paths.
    /// </summary>
    internal sealed class DirectClaimSession : IAsyncDisposable
    {
        private const string TryClaimSingleFifoSql = """
            WITH pool_ok AS MATERIALIZED (
                SELECT p.pool
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $1::text
                  AND p.workflow_capacity = $9::integer
                  AND p.workflow_tenant_capacity = $10::integer
                  AND COALESCE(p.virtual_policy, '') = 'fifo:1'
                  AND p.relaxed_version = 0
                  AND coalesce(p.fairness_pending, 0) = 0
                  AND coalesce(p.fairness_concurrency, 0) = 0
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text)
                  AND bifrost_allocation.locked_open_work_count(p.pool, $11::integer) < $11::integer
                FOR NO KEY UPDATE OF p
            ),
            gen_ok AS MATERIALIZED (
                SELECT g.generation
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = $2::text AND g.scope = $3::text AND g.generation = $4::bigint
                FOR SHARE OF g
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            )
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            SELECT $2::text, $5::uuid, $3::text, $4::bigint, $1::text, $6::text, $7::bytea, $8::text,
                   $12::timestamptz, $13::uuid, t.now, $14::uuid, t.now + $15::interval, TRUE, TRUE, $14::uuid
            FROM pool_ok
            CROSS JOIN gen_ok
            CROSS JOIN timing AS t
            WHERE t.now < $12::timestamptz
            ON CONFLICT DO NOTHING
            RETURNING admitted_at
            """;

        private const string CompleteSingleFifoSucceededSql = """
            /* complete_workflow_batch */
            WITH timing AS (SELECT clock_timestamp() AS now),
            upd AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                    result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF($4::text, '') ELSE i.result_reference END,
                    outcome_reason = NULL
                FROM timing
                WHERE i.tenant = $1::text
                  AND i.work_id = $2::uuid
                  AND i.lease_id = $3::uuid
                  AND i.outcome_kind IS NULL
                  AND i.lease_expires_at > timing.now
                  AND EXISTS (
                      SELECT 1
                      FROM bifrost_allocation.generation AS g
                      WHERE g.tenant = i.tenant
                        AND g.scope = i.scope
                        AND g.generation = i.generation)
                RETURNING i.tenant, i.work_id, i.revision, i.fast_claim, i.fast_lease_id, timing.now
            ),
            written AS (
                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                SELECT tenant, work_id, revision, 1, NULLIF($4::text, ''), NULL, $3::uuid, now
                FROM upd
                WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
            )
            SELECT count(*)::int FROM upd
            """;

        private readonly ConcurrentBag<NpgsqlConnection> workflowBatchConnections = [];
        private int retainedBatchConnections;
        private int disposed;
        private readonly NpgsqlDataSource dataSource;
        private readonly List<ClaimLane> claimLanes;
        private readonly List<CompleteLane> completeLanes;
        private int claimCursor;
        private int completeCursor;

        public DirectClaimSession(NpgsqlDataSource dataSource)
        {
            ArgumentNullException.ThrowIfNull(dataSource);
            this.dataSource = dataSource;
            int maxPoolSize = ResolveMaxPoolSize(dataSource);
            int retainedLanes = maxPoolSize < 16 ? 0 : Math.Clamp((maxPoolSize - 8) / 4, 1, 4);
            this.claimLanes = new(retainedLanes);
            this.completeLanes = new(retainedLanes);
            for (int i = 0; i < retainedLanes; i++)
            {
                this.claimLanes.Add(new ClaimLane(dataSource));
                this.completeLanes.Add(new CompleteLane(dataSource));
            }
        }

        public int RetainedLaneCount => this.claimLanes.Count;

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            for (int i = 0; i < this.claimLanes.Count; i++)
            {
                await this.claimLanes[i].WarmAsync(cancellationToken);
                await this.completeLanes[i].WarmAsync(cancellationToken);
            }
        }

        public ValueTask<DateTimeOffset?> TryClaimSingleFifoAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            int laneCount = this.claimLanes.Count;
            if (laneCount == 0)
            {
                return this.ExecuteEphemeralClaimAsync(
                    pool,
                    request,
                    fingerprint,
                    workId,
                    leaseId,
                    pendingLimits,
                    poolCap,
                    leaseDuration,
                    cancellationToken);
            }

            uint start = (uint)Interlocked.Increment(ref this.claimCursor);
            for (uint offset = 0; offset < (uint)laneCount; offset++)
            {
                var lane = this.claimLanes[(int)((start + offset) % (uint)laneCount)];
                if (lane.TryEnter(out var lease))
                {
                    return lane.ExecuteEnteredAsync(
                        lease,
                        pool,
                        request,
                        fingerprint,
                        workId,
                        leaseId,
                        pendingLimits,
                        poolCap,
                        leaseDuration,
                        cancellationToken);
                }
            }

            return this.claimLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
                pool,
                request,
                fingerprint,
                workId,
                leaseId,
                pendingLimits,
                poolCap,
                leaseDuration,
                cancellationToken);
        }

        public ValueTask<bool> TryCompleteSingleSucceededAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            int laneCount = this.completeLanes.Count;
            if (laneCount == 0)
            {
                return this.ExecuteEphemeralCompleteAsync(tenant, workId, leaseId, resultReference, cancellationToken);
            }

            uint start = (uint)Interlocked.Increment(ref this.completeCursor);
            for (uint offset = 0; offset < (uint)laneCount; offset++)
            {
                var lane = this.completeLanes[(int)((start + offset) % (uint)laneCount)];
                if (lane.TryEnter(out var lease))
                {
                    return lane.ExecuteEnteredAsync(lease, tenant, workId, leaseId, resultReference, cancellationToken);
                }
            }

            return this.completeLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
                tenant,
                workId,
                leaseId,
                resultReference,
                cancellationToken);
        }

        public async ValueTask<NpgsqlConnection> RentWorkflowBatchConnectionAsync()
        {
            if (this.claimLanes.Count == 0)
            {
                return await WorkflowConnectionScope.OpenRetainedAsync(this.dataSource, CancellationToken.None);
            }

            while (this.workflowBatchConnections.TryTake(out var cached))
            {
                Interlocked.Decrement(ref this.retainedBatchConnections);
                if (cached.State == ConnectionState.Open && Volatile.Read(ref this.disposed) == 0)
                {
                    return cached;
                }

                await cached.DisposeAsync();
            }

            return await WorkflowConnectionScope.OpenRetainedAsync(this.dataSource, CancellationToken.None);
        }

        /// <summary>Reuse only idle connections up to the retained lane ceiling, and drain any late return that races disposal.</summary>
        public async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool faulted)
        {
            int maxRetained = this.claimLanes.Count;
            if (maxRetained == 0 || faulted || connection.FullState != ConnectionState.Open || Volatile.Read(ref this.disposed) != 0)
            {
                await connection.DisposeAsync();
                return;
            }

            while (true)
            {
                int current = Volatile.Read(ref this.retainedBatchConnections);
                if (current >= maxRetained)
                {
                    await connection.DisposeAsync();
                    return;
                }

                if (Interlocked.CompareExchange(ref this.retainedBatchConnections, current + 1, current) == current)
                {
                    break;
                }
            }

            this.workflowBatchConnections.Add(connection);
            Thread.MemoryBarrier();
            if (Volatile.Read(ref this.disposed) == 0)
            {
                return;
            }

            while (this.workflowBatchConnections.TryTake(out var conn))
            {
                Interlocked.Decrement(ref this.retainedBatchConnections);
                await conn.DisposeAsync();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref this.disposed, 1) != 0) return;
            while (this.workflowBatchConnections.TryTake(out var conn))
            {
                Interlocked.Decrement(ref this.retainedBatchConnections);
                await conn.DisposeAsync();
            }

            for (int i = 0; i < this.claimLanes.Count; i++)
            {
                await this.claimLanes[i].DisposeAsync();
                await this.completeLanes[i].DisposeAsync();
            }
        }

        private static int ResolveMaxPoolSize(NpgsqlDataSource source)
        {
            try
            {
                var builder = new NpgsqlConnectionStringBuilder(source.ConnectionString);
                return builder.Pooling ? builder.MaxPoolSize : 0;
            }
            catch (ArgumentException)
            {
                return 100;
            }
        }

        private async ValueTask<DateTimeOffset?> ExecuteEphemeralClaimAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(TryClaimSingleFifoSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Tenant });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Scope });
                cmd.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = request.Generation });
                cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = request.InvocationId });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.OperationKey });
                cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = fingerprint });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Payload });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.Pool });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.PerTenant });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolCap });
                cmd.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
                cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

                object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
                return scalar switch
                {
                    DateTimeOffset dto => dto,
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                    _ => null,
                };
            }
            catch (NpgsqlException)
            {
                return null;
            }
        }

        private async ValueTask<bool> ExecuteEphemeralCompleteAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            try
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(CompleteSingleFifoSucceededSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
                cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
                cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = resultReference });
                object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
                return scalar is int applied && applied == 1;
            }
            catch (NpgsqlException)
            {
                return false;
            }
        }

        /// <summary>Serializes access to a retained connection and the command prepared on that connection.</summary>
        private abstract class PreparedLane(NpgsqlDataSource source, string sql) : IAsyncDisposable
        {
            private NpgsqlConnection? connection;
            private NpgsqlCommand? command;

            protected AsyncMutex Gate { get; } = new();

            protected NpgsqlCommand Command => this.command ?? throw new InvalidOperationException("The lane is not prepared.");

            public bool TryEnter(out AsyncMutex.Lease lease) => this.Gate.TryAcquire(out lease);

            public async Task WarmAsync(CancellationToken cancellationToken)
            {
                using var lease = await this.Gate.AcquireAsync(cancellationToken);
                await this.EnsurePreparedAsync(cancellationToken);
            }

            public async ValueTask DisposeAsync()
            {
                using var gate = this.Gate;
                using var lease = await gate.AcquireAsync();
                await this.CloseAsync();
            }

            protected abstract void BindParameters(NpgsqlCommand cmd);

            protected async ValueTask EnsurePreparedAsync(CancellationToken cancellationToken)
            {
                if (this.connection?.State == ConnectionState.Open && this.command is not null) return;
                await this.CloseAsync();
                this.connection = await WorkflowConnectionScope.OpenRetainedAsync(source, cancellationToken);
                try
                {
                    this.command = new NpgsqlCommand(sql, this.connection);
                    this.BindParameters(this.command);
                    await this.command.PrepareAsync(cancellationToken);
                }
                catch
                {
                    await this.CloseAsync();
                    throw;
                }
            }

            protected async ValueTask CloseAsync()
            {
                await using var connection = this.connection;
                await using var command = this.command;
                this.connection = null;
                this.command = null;
            }
        }

        private sealed class ClaimLane(NpgsqlDataSource source) : PreparedLane(source, TryClaimSingleFifoSql)
        {
            private NpgsqlParameter<string>? poolParam;
            private NpgsqlParameter<string>? tenantParam;
            private NpgsqlParameter<string>? scopeParam;
            private NpgsqlParameter<long>? genParam;
            private NpgsqlParameter<Guid>? invParam;
            private NpgsqlParameter<string>? opKeyParam;
            private NpgsqlParameter<byte[]>? fpParam;
            private NpgsqlParameter<string>? payloadParam;
            private NpgsqlParameter<int>? wfCapParam;
            private NpgsqlParameter<int>? wfTenantCapParam;
            private NpgsqlParameter<int>? poolCapParam;
            private NpgsqlParameter<DateTime>? deadlineParam;
            private NpgsqlParameter<Guid>? workIdParam;
            private NpgsqlParameter<Guid>? leaseIdParam;
            private NpgsqlParameter<TimeSpan>? leaseDurParam;

            public async ValueTask<DateTimeOffset?> ExecuteQueuedAsync(
                string pool,
                AllocationRequest request,
                byte[] fingerprint,
                Guid workId,
                Guid leaseId,
                WorkflowPendingLimits pendingLimits,
                int poolCap,
                TimeSpan leaseDuration,
                CancellationToken cancellationToken)
            {
                return await this.ExecuteEnteredAsync(
                    await this.Gate.AcquireAsync(cancellationToken),
                    pool,
                    request,
                    fingerprint,
                    workId,
                    leaseId,
                    pendingLimits,
                    poolCap,
                    leaseDuration,
                    cancellationToken);
            }

            public async ValueTask<DateTimeOffset?> ExecuteEnteredAsync(
                AsyncMutex.Lease acquired,
                string pool,
                AllocationRequest request,
                byte[] fingerprint,
                Guid workId,
                Guid leaseId,
                WorkflowPendingLimits pendingLimits,
                int poolCap,
                TimeSpan leaseDuration,
                CancellationToken cancellationToken)
            {
                using var lease = acquired;
                try
                {
                    await this.EnsurePreparedAsync(cancellationToken);

                    this.poolParam!.TypedValue = pool;
                    this.tenantParam!.TypedValue = request.Tenant;
                    this.scopeParam!.TypedValue = request.Scope;
                    this.genParam!.TypedValue = request.Generation;
                    this.invParam!.TypedValue = request.InvocationId;
                    this.opKeyParam!.TypedValue = request.OperationKey;
                    this.fpParam!.TypedValue = fingerprint;
                    this.payloadParam!.TypedValue = request.Payload;
                    this.wfCapParam!.TypedValue = pendingLimits.Pool;
                    this.wfTenantCapParam!.TypedValue = pendingLimits.PerTenant;
                    this.poolCapParam!.TypedValue = poolCap;
                    this.deadlineParam!.TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc);
                    this.workIdParam!.TypedValue = workId;
                    this.leaseIdParam!.TypedValue = leaseId;
                    this.leaseDurParam!.TypedValue = leaseDuration;

                    object? scalar = await this.Command.ExecuteScalarAsync(cancellationToken);
                    return scalar switch
                    {
                        DateTimeOffset dto => dto,
                        DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                        _ => null,
                    };
                }
                catch (NpgsqlException)
                {
                    await this.CloseAsync();
                    return null;
                }
            }

            protected override void BindParameters(NpgsqlCommand cmd)
            {
                this.poolParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.scopeParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.genParam = new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = 1L };
                this.invParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
                this.opKeyParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.fpParam = new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = [] };
                this.payloadParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.wfCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
                this.wfTenantCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
                this.poolCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
                this.deadlineParam = new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.UtcNow };
                this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
                this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
                this.leaseDurParam = new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) };

                cmd.Parameters.Add(this.poolParam);
                cmd.Parameters.Add(this.tenantParam);
                cmd.Parameters.Add(this.scopeParam);
                cmd.Parameters.Add(this.genParam);
                cmd.Parameters.Add(this.invParam);
                cmd.Parameters.Add(this.opKeyParam);
                cmd.Parameters.Add(this.fpParam);
                cmd.Parameters.Add(this.payloadParam);
                cmd.Parameters.Add(this.wfCapParam);
                cmd.Parameters.Add(this.wfTenantCapParam);
                cmd.Parameters.Add(this.poolCapParam);
                cmd.Parameters.Add(this.deadlineParam);
                cmd.Parameters.Add(this.workIdParam);
                cmd.Parameters.Add(this.leaseIdParam);
                cmd.Parameters.Add(this.leaseDurParam);
            }
        }

        private sealed class CompleteLane(NpgsqlDataSource source) : PreparedLane(source, CompleteSingleFifoSucceededSql)
        {
            private NpgsqlParameter<string>? tenantParam;
            private NpgsqlParameter<Guid>? workIdParam;
            private NpgsqlParameter<Guid>? leaseIdParam;
            private NpgsqlParameter<string>? resultParam;

            public async ValueTask<bool> ExecuteQueuedAsync(
                string tenant,
                Guid workId,
                Guid leaseId,
                string resultReference,
                CancellationToken cancellationToken)
            {
                return await this.ExecuteEnteredAsync(
                    await this.Gate.AcquireAsync(cancellationToken), tenant, workId, leaseId, resultReference, cancellationToken);
            }

            public async ValueTask<bool> ExecuteEnteredAsync(
                AsyncMutex.Lease acquired,
                string tenant,
                Guid workId,
                Guid leaseId,
                string resultReference,
                CancellationToken cancellationToken)
            {
                using var lease = acquired;
                try
                {
                    await this.EnsurePreparedAsync(cancellationToken);

                    this.tenantParam!.TypedValue = tenant;
                    this.workIdParam!.TypedValue = workId;
                    this.leaseIdParam!.TypedValue = leaseId;
                    this.resultParam!.TypedValue = resultReference;

                    object? scalar = await this.Command.ExecuteScalarAsync(cancellationToken);
                    return scalar is int applied && applied == 1;
                }
                catch (NpgsqlException)
                {
                    await this.CloseAsync();
                    return false;
                }
            }

            protected override void BindParameters(NpgsqlCommand cmd)
            {
                this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
                this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
                this.resultParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
                cmd.Parameters.Add(this.tenantParam);
                cmd.Parameters.Add(this.workIdParam);
                cmd.Parameters.Add(this.leaseIdParam);
                cmd.Parameters.Add(this.resultParam);
            }
        }
    }
}
