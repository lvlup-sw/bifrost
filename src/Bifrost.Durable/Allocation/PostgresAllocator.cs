using Bifrost.Schema;

using System.Buffers;
using System.Data;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;

using Npgsql;
using NpgsqlTypes;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

/// <summary>Allocates work using the caller's PostgreSQL transaction.</summary>
/// <remarks>All writes are staged. The caller owns commit, rollback and retries.</remarks>
/// <param name="observer">Optional execution checkpoints for fault injection.</param>
public sealed partial class PostgresAllocator(ITransactionObserver? observer = null)
{
    /// <summary>Creates the allocation schema during host migration.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="cancellationToken">Cancellation for the migration.</param>
    /// <returns>The asynchronous schema operation.</returns>
    public async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)

    /// <summary>Establishes or advances the active generation for an authorized scope.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="generation">Positive, monotonically increasing generation.</param>
    /// <param name="cancellationToken">Cancellation for the generation update.</param>
    /// <returns>Whether the requested generation is now active in this transaction.</returns>
    public async Task<bool> SetGenerationAsync(

    // Read committed obtains a fresh snapshot after any wait on the generation row.
    // Generation one has no strictly older positive generation in intent or workflow_pending.
    /// <summary>Advances a generation and stages a superseded outcome for each older open allocation.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="generation">Positive, monotonically increasing generation.</param>
    /// <param name="cancellationToken">Cancellation for the generation update.</param>
    /// <returns>Whether the generation is active and the revisions for host notifications.</returns>
    public async Task<GenerationAdvanceResult> AdvanceGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, long generation,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(scope, nameof(scope));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);
        await using (var command = Command(transaction, InsertGenerationSql))
        {
            AddTextParam(command, tenant);
            AddTextParam(command, scope);
            AddLongParam(command, generation);
            if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                return new(false, []);
            }
        }

        await this.ObserveScopeWriteAsync(ExecutionTransaction.Request, tenant, scope, "generation", cancellationToken).ConfigureAwait(false);
        if (generation == 1)
        {
            return new(true, []);
        }

        var retired = new List<SupersededAllocation>();
        await using (var retire = Command(transaction, RetireGenerationSql))
        {
            AddTextParam(retire, tenant);
            AddTextParam(retire, scope);
            AddLongParam(retire, generation);
            await using var reader = await retire.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                retired.Add(new(reader.GetGuid(0), reader.GetGuid(1), reader.GetInt64(2)));
            }
        }

        if (retired.Count > 0)
        {
            await this.ObserveScopeWriteAsync(ExecutionTransaction.Request, tenant, scope, "superseded-outcomes", cancellationToken).ConfigureAwait(false);
        }

        await using (var release = Command(transaction, ReleaseSupersededPendingSql))
        {
            AddTextParam(release, tenant);
            AddTextParam(release, scope);
            AddLongParam(release, generation);
            await release.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

    /// <summary>Stages an immutable dispatch intent with the caller's request transaction.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request to record.</param>
    /// <param name="cancellationToken">Cancellation for the intent write.</param>
    /// <returns>The status within the caller's transaction.</returns>
    public async Task<IntentStatus> RecordIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken = default)
    {
        var fingerprint = Fingerprint(request);
        var generation = await LockGenerationAsync(transaction, request.Tenant, request.Scope, cancellationToken)
            .ConfigureAwait(false);
        if (generation != request.Generation)
        {
            var existing = await FindIntentAsync(transaction, request, fingerprint, cancellationToken).ConfigureAwait(false);
            if (existing is { } found)
            {
                return found.Matches ? IntentStatus.Duplicate : IntentStatus.Conflict;
            }

            return generation > request.Generation ? IntentStatus.Superseded : IntentStatus.UnknownGeneration;
        }

        await using var command = Command(transaction, InsertIntentSql);
        AddTextParam(command, request.Tenant);
        AddGuidParam(command, request.InvocationId);
        AddTextParam(command, request.Scope);
        AddLongParam(command, request.Generation);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.OperationKey);
        AddByteaParam(command, fingerprint);
        AddTextParam(command, request.Payload);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddNullableTimestampParam(command, request.FirstGrantAfter);
        if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1)
        {
            await this.ObserveWriteAsync(ExecutionTransaction.Request, request.InvocationId, "intent", cancellationToken)
                .ConfigureAwait(false);
            return IntentStatus.Recorded;
        }

    /// <summary>Stages a new receipt or recovers the retained receipt for a matching visit.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable request previously recorded.</param>
    /// <param name="limits">The current limits for the dispatch pool.</param>
    /// <param name="cancellationToken">Cancellation for the admission attempt.</param>
    /// <returns>An admission disposition and any receipt.</returns>
    public Task<AdmissionResult> AdmitAsync(

        CancellationToken cancellationToken = default) =>
        this.AdmitCoreAsync(transaction, request, limits, workflow: false, cancellationToken);

    internal Task<AdmissionResult> AdmitWorkflowAsync(

        return new(AdmissionStatus.Accepted, new AllocationReceipt(grantRequest.InvocationId, workId, AsUtc(admittedAt)));
    }

    internal async Task<AdmissionResult> InspectDeferredWorkflowAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        AllocationLimits limits,
        long? lockedGeneration,
        CancellationToken cancellationToken)
    {
        ValidateLimits(limits);
        var fingerprint = Fingerprint(request);
        bool topologyValid = TryBindTopology(limits.RelaxedPriority, out var preboundTopology);
        RelaxedDispatchTopology? topology;
        long? generation = lockedGeneration;

        await using (var batch = Batch(transaction))
        {
            if (lockedGeneration is null)
            {
                var lockGen = new NpgsqlBatchCommand(LockGenerationForShareSql);
                AddTextParam(lockGen, request.Tenant);
                AddTextParam(lockGen, request.Scope);
                batch.BatchCommands.Add(lockGen);
            }

            var inspect = new NpgsqlBatchCommand(InspectDeferredWorkflowSql);
            AddTextParam(inspect, request.Tenant);
            AddGuidParam(inspect, request.InvocationId);
            AddTextParam(inspect, request.Scope);
            AddLongParam(inspect, request.Generation);
            AddTextParam(inspect, request.Pool);
            AddTextParam(inspect, request.OperationKey);
            AddByteaParam(inspect, fingerprint);
            AddTimestampParam(inspect, request.Deadline);
            AddFairnessKey(inspect, request.FairnessKey);
            AddNullableTimestampParam(inspect, request.FirstGrantAfter);
            AddTextParam(inspect, limits.OrderingIdentity);
            AddIntParam(inspect, !topologyValid ? -1 : preboundTopology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
            AddIntParam(inspect, preboundTopology?.SizingInput ?? 0);
            AddBoolParam(inspect, preboundTopology?.ExplicitSizing ?? false);
            AddIntParam(inspect, preboundTopology?.StripeCount ?? 0);
            AddIntParam(inspect, limits.FairnessKey?.Pending ?? 0);
            AddIntParam(inspect, limits.FairnessKey?.Concurrency ?? 0);
            AddTimestampParam(inspect, request.LatestExternalAdmission);
            AddNullableIntervalParam(inspect, limits.MaximumAdmissionWindow);
            batch.BatchCommands.Add(inspect);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (lockedGeneration is null)
            {
                generation = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetInt64(0) : null;
                await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
            }

            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            bool hasExisting = reader.GetBoolean(0);
            if (hasExisting)
            {
                bool matches = reader.GetBoolean(1);
                if (!matches)
                {
                    return new(AdmissionStatus.Conflict);
                }

                bool pruned = reader.GetBoolean(2);
                if (pruned)
                {
                    return new(AdmissionStatus.Pruned);
                }

                if (!await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false))
                {
                    return new(
                        AdmissionStatus.Duplicate,
                        new AllocationReceipt(reader.GetGuid(3), reader.GetGuid(4), AsUtc(reader.GetDateTime(5))));
                }
            }

            if (generation > request.Generation)
            {
                return new(AdmissionStatus.Superseded);
            }

            if (!hasExisting || generation != request.Generation)
            {
                return new(AdmissionStatus.UnknownInvocation);
            }

            topology = topologyValid ? preboundTopology : limits.RelaxedPriority?.Bind();
            ValidateFairnessPolicyInputs(request, limits.FairnessKey);
            bool poolValid = reader.GetBoolean(6);
            bool expired = reader.GetBoolean(7);
            bool invalidPolicy = reader.GetBoolean(8);
            bool tooLong = reader.GetBoolean(9);
            if (poolValid)
            {
                if (tooLong)
                {
                    return new(AdmissionStatus.ReplayWindowTooLong);
                }

                if (!expired && !invalidPolicy)
                {
                    return new(AdmissionStatus.Full);
                }
            }
        }

        var existingLocked = await FindIntentAsync(transaction, request, fingerprint, cancellationToken, lockRow: true)
            .ConfigureAwait(false);
        if (existingLocked is { Matches: false })
        {
            return new(AdmissionStatus.Conflict);
        }

        if (existingLocked is { Pruned: true })
        {
            return new(AdmissionStatus.Pruned);
        }

        if (existingLocked?.Receipt is { } racedReceipt)
        {
            return new(AdmissionStatus.Duplicate, racedReceipt);
        }

        if (existingLocked is null)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        PoolRotationCursor cursor;
        if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken).ConfigureAwait(false) is { } lockedCursor)
        {
            cursor = lockedCursor;
        }
        else
        {
            await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
            await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken).ConfigureAwait(false);
            cursor = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken)
                .ConfigureAwait(false);
        }

        return await this.GrantUnderLocksAsync(
            transaction,
            new GrantTarget(request),
            limits,
            AdmissionTurn.NamedWorkflow,
            allowNewAllocation: false,
            topology,

            cancellationToken).ConfigureAwait(false);
    }

    private async Task<AdmissionResult> AdmitCoreAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, bool workflow, CancellationToken cancellationToken,
        bool allowNewAllocation = true)
    {
        if (workflow && !allowNewAllocation)
        {
            return await this.InspectDeferredWorkflowAsync(transaction, request, limits, lockedGeneration: null, cancellationToken)
                .ConfigureAwait(false);
        }

        ValidateLimits(limits);
        var fingerprint = Fingerprint(request);
        var (generation, existing) = await LockGenerationAndFindIntentAsync(transaction, request, fingerprint, cancellationToken)
            .ConfigureAwait(false);
        if (existing is { Matches: false })
        {
            return new(AdmissionStatus.Conflict);
        }

        if (existing is { Pruned: true })
        {
            return new(AdmissionStatus.Pruned);
        }

        if (existing?.Receipt is { } receipt)
        {
            return new(AdmissionStatus.Duplicate, receipt);
        }

        if (generation > request.Generation)
        {
            return new(AdmissionStatus.Superseded);
        }

        if (existing is null || generation != request.Generation)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        var topology = limits.RelaxedPriority?.Bind();
        if (!workflow && (topology is not null || limits.VirtualPriority is not null || limits.FirstInFirstOut))
        {
            throw new ArgumentException("Configured queue ordering requires a recorded workflow reservation.", nameof(limits));
        }

        if (await TryDeferWithoutPoolLockAsync(transaction, request, limits, topology, allowNewAllocation, cancellationToken)
            .ConfigureAwait(false) is { } deferred)
        {
            return deferred;
        }

        PoolRotationCursor cursor;
        if (await TryLockConfiguredPoolAsync(transaction, request, limits, topology, cancellationToken).ConfigureAwait(false) is { } lockedCursor)
        {
            cursor = lockedCursor;
        }
        else
        {
            await this.LockPoolAsync(transaction, request, cancellationToken).ConfigureAwait(false);
            await CheckFairnessPolicyAsync(transaction, request, limits.FairnessKey, cancellationToken).ConfigureAwait(false);
            cursor = await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, limits.OrderingIdentity, cancellationToken)
                .ConfigureAwait(false);
        }

            workflow ? AdmissionTurn.NamedWorkflow : AdmissionTurn.Direct, allowNewAllocation, topology, cursor, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<PoolRotationCursor?> TryLockConfiguredPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        CancellationToken cancellationToken)
    {
        await using var check = Command(transaction, TryLockConfiguredPoolSql);
        AddTextParam(check, request.Pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, limits.OrderingIdentity);
        AddIntParam(check, limits.FairnessKey?.Pending ?? 0);
        AddIntParam(check, limits.FairnessKey?.Concurrency ?? 0);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new PoolRotationCursor(lastTenant, reader.GetInt64(1));
    }

    private static async Task<AdmissionResult?> TryDeferWithoutPoolLockAsync(
        NpgsqlTransaction transaction, AllocationRequest request, AllocationLimits limits, RelaxedDispatchTopology? topology,
        bool allowNewAllocation, CancellationToken cancellationToken)
    {
        ValidateFairnessPolicyInputs(request, limits.FairnessKey);

        await using var check = Command(transaction, TryDeferWithoutPoolLockSql);
        AddTextParam(check, request.Pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, limits.OrderingIdentity);
        AddIntParam(check, limits.FairnessKey?.Pending ?? 0);
        AddIntParam(check, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(check, request.Deadline);
        AddTimestampParam(check, request.LatestExternalAdmission);
        AddNullableIntervalParam(check, limits.MaximumAdmissionWindow);
        AddBoolParam(check, allowNewAllocation);
        AddIntParam(check, limits.Pool);
        AddTextParam(check, request.Tenant);
        AddIntParam(check, limits.PerTenant);
        AddFairnessKey(check, request.FairnessKey);
        await using var reader = await check.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        if (reader.GetBoolean(2))
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (reader.GetBoolean(0) || reader.GetBoolean(1))
        {
            return null;
        }

        return reader.GetBoolean(3) ? new(AdmissionStatus.Full) : null;
    }

    private static void ValidateLimits(AllocationLimits limits)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.PerTenant);
        if (limits.ReceiptRetention is { } retention)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
        }

        if (limits.MaximumAdmissionWindow is { } window)
        {

        }
    }

    private static bool TryBindTopology(DurableRelaxedPriority? relaxed, out RelaxedDispatchTopology? topology)
    {
        if (relaxed is null)
        {
            topology = null;
            return true;
        }

        if (relaxed.SelectorCount <= 0
            || (relaxed.StripeCount is int count && (count is < 1 or > 1024 || !BitOperations.IsPow2(count))))
        {
            topology = null;
            return false;
        }

        return true;
    }

    private static void ValidateFairnessPolicyInputs(AllocationRequest request, DurableFairnessLimits? limits)
    {
        if ((request.FairnessKey is null) != (limits is null))
        {
            throw new ArgumentException("The request and its pool must agree on fairness keying.", nameof(request));
        }

        if (limits is { } keyed)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Pending);

    // Grant and rotation only need identity, admission deadlines and key. Keep payloads on the server.
    private readonly record struct GrantTarget(string Tenant, Guid InvocationId, string Pool, string? FairnessKey,
        DateTimeOffset Deadline, DateTimeOffset LatestExternalAdmission)

            request.FairnessKey, request.Deadline, request.LatestExternalAdmission) { }
    }

    private enum AdmissionTurn
    {
        Direct,


    private readonly record struct PoolRotationCursor(string? LastTenant, long LastPosition);

    private async Task<AdmissionResult> GrantUnderLocksAsync(NpgsqlTransaction transaction, GrantTarget request,
        AllocationLimits limits, AdmissionTurn turn, bool allowNewAllocation, RelaxedDispatchTopology? topology, PoolRotationCursor cursor,
        CancellationToken cancellationToken)
    {
        if (turn != AdmissionTurn.NamedWorkflow || !allowNewAllocation)
        {
            return await this.ExecuteFusedGrantUnderLocksAsync(
                transaction,
                request,
                limits,
                turn,
                allowNewAllocation,
                cancellationToken).ConfigureAwait(false);
        }

        await using var capacity = Command(transaction, CheckCapacitySql);
        AddTextParam(capacity, request.Pool);
        AddTextParam(capacity, request.Tenant);
        AddIntParam(capacity, limits.Pool);
        AddIntParam(capacity, limits.PerTenant);
        AddTimestampParam(capacity, request.Deadline);
        AddFairnessKey(capacity, request.FairnessKey);
        AddIntParam(capacity, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(capacity, request.LatestExternalAdmission);
        AddNullableIntervalParam(capacity, limits.MaximumAdmissionWindow);
        bool tooLong;
        bool expired;
        bool invalidPolicy;
        bool available;
        await using (var reader = await capacity.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            available = reader.GetBoolean(0);
            expired = reader.GetBoolean(1);
            invalidPolicy = reader.GetBoolean(2);
            tooLong = reader.GetBoolean(3);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            await ReleaseWorkflowPendingAsync(transaction, request, null, cancellationToken).ConfigureAwait(false);
            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!available ||
            (await SelectNextWorkflowAsync(transaction, request.Pool, limits, topology,
                cursor, cancellationToken, request).ConfigureAwait(false))?.InvocationId != request.InvocationId)
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(transaction, SettleNamedGrantSql);
        AddTextParam(allocate, request.Tenant);
        AddGuidParam(allocate, request.InvocationId);
        AddGuidParam(allocate, workId);
        AddIntervalParam(allocate, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddTimestampParam(allocate, request.LatestExternalAdmission);
        AddBoolParam(allocate, true);
        AddBoolParam(allocate, limits.RotatesFairnessKeys && request.FairnessKey is not null);
        AddTextParam(allocate, request.Pool);
        AddBoolParam(allocate, true);
        DateTime? admissionTime;
        await using (var allocation = await allocate.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await allocation.ReadAsync(cancellationToken).ConfigureAwait(false);
            admissionTime = await allocation.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : allocation.GetDateTime(0);
            invalidPolicy = allocation.GetBoolean(1);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(invalidPolicy ? AdmissionStatus.InvalidPolicy : AdmissionStatus.Expired);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "receipt", cancellationToken)

        return new(AdmissionStatus.Accepted, new AllocationReceipt(request.InvocationId, workId, AsUtc(admittedAt)));
    }

    private async Task<AdmissionResult> ExecuteFusedGrantUnderLocksAsync(
        NpgsqlTransaction transaction,
        GrantTarget request,
        AllocationLimits limits,
        AdmissionTurn turn,
        bool allowNewAllocation,
        CancellationToken cancellationToken)
    {
        var workId = allowNewAllocation ? Guid.NewGuid() : Guid.Empty;
        await using var command = Command(transaction, FusedGrantUnderLocksSql);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.Tenant);
        AddIntParam(command, limits.Pool);
        AddIntParam(command, limits.PerTenant);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddIntParam(command, limits.FairnessKey?.Concurrency ?? 0);
        AddTimestampParam(command, request.LatestExternalAdmission);
        AddNullableIntervalParam(command, limits.MaximumAdmissionWindow);
        AddGuidParam(command, workId);
        AddIntervalParam(command, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddBoolParam(command, allowNewAllocation);
        AddGuidParam(command, request.InvocationId);
        AddBoolParam(command, turn != AdmissionTurn.Direct);
        AddBoolParam(command, limits.RotatesFairnessKeys && request.FairnessKey is not null);

        bool tooLong;
        bool expired;
        bool invalidPolicy;
        bool available;
        DateTime? admissionTime;
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            tooLong = reader.GetBoolean(0);
            expired = reader.GetBoolean(1);
            invalidPolicy = reader.GetBoolean(2);
            available = reader.GetBoolean(3);
            admissionTime = await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(4);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!allowNewAllocation || !available)
        {
            return new(AdmissionStatus.Full);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(AdmissionStatus.Expired);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "receipt", cancellationToken)

    /// <summary>Reads a retained receipt by its tenant-scoped operation key.</summary>
    /// <param name="transaction">The caller's active read-committed or repeatable-read transaction.</param>
    /// <param name="tenant">Authorized tenant.</param>
    /// <param name="scope">Workflow generation scope.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="operationKey">Original operation key.</param>
    /// <param name="cancellationToken">Cancellation for the receipt lookup.</param>
    /// <returns>The receipt if this operation has allocated work.</returns>
    public async Task<AllocationReceipt?> FindReceiptAsync(
        NpgsqlTransaction transaction, string tenant, string scope, string pool, string operationKey,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateKey(scope, nameof(scope));
        ValidateKey(pool, nameof(pool));
        ValidateKey(operationKey, nameof(operationKey));
        await using var command = ReadCommand(transaction, FindReceiptSql);
        AddTextParam(command, tenant);
        AddTextParam(command, scope);
        AddTextParam(command, pool);
        AddTextParam(command, operationKey);

        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadReceipt(reader) : null;
    }

    private static AllocationReceipt ReadReceipt(NpgsqlDataReader reader) =>
        new(reader.GetGuid(0), reader.GetGuid(1), AsUtc(reader.GetDateTime(2)));

    internal static async Task<long?> LockGenerationAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, LockGenerationForUpdateSql);
        AddTextParam(command, tenant);

        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
    }

    private static async Task<long?> LockGenerationSharedAsync(
        NpgsqlTransaction transaction, string tenant, string scope, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, LockGenerationForShareSql);
        AddTextParam(command, tenant);

        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
    }

    private async Task LockPoolAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await using (var existing = Command(transaction, SelectPoolForUpdateSql))
        {
            AddTextParam(existing, request.Pool);
            if (await existing.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
            {
                return;
            }
        }

        await using (var create = Command(transaction, InsertPoolSql))
        {
            AddTextParam(create, request.Pool);
            if (await create.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1)
            {
                await this.ObserveWriteAsync(ExecutionTransaction.Admit, request.InvocationId, "pool", cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        await using var take = Command(transaction, SelectPoolForUpdateSql);

        await take.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<IntentSnapshot?> FindIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, byte[] fingerprint, CancellationToken cancellationToken,
        bool lockRow = false)
    {
        await using var command = Command(transaction, lockRow ? FindIntentForUpdateSql : FindIntentSql);
        AddTextParam(command, request.Tenant);
        AddGuidParam(command, request.InvocationId);
        AddTextParam(command, request.Scope);
        AddLongParam(command, request.Generation);
        AddTextParam(command, request.Pool);
        AddTextParam(command, request.OperationKey);
        AddByteaParam(command, fingerprint);
        AddTimestampParam(command, request.Deadline);
        AddFairnessKey(command, request.FairnessKey);
        AddNullableTimestampParam(command, request.FirstGrantAfter);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        bool matches = reader.GetBoolean(3);
        bool pruned = reader.GetBoolean(4);
        return new IntentSnapshot(
            matches,
            matches && pruned,
            matches && !pruned && !await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false)

        return (generation, existing);
    }

    internal static void WriteFingerprint(AllocationRequest request, Span<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateKey(request.Tenant, nameof(request.Tenant));
        ValidateKey(request.Scope, nameof(request.Scope));
        ValidateKey(request.Pool, nameof(request.Pool));
        ValidateKey(request.OperationKey, nameof(request.OperationKey));
        if (request.FairnessKey is { } key && (key.Contains('\0') || (key.Length > 170 && Encoding.UTF8.GetByteCount(key) > 512)))
        {
            throw new ArgumentException("Allocations require a bounded fairness key without NUL characters.", nameof(request));
        }

        ReadOnlySpan<byte> payloadUtf8 = request.PayloadUtf8.Span;
        if (payloadUtf8.IsEmpty)
        {
            ArgumentException.ThrowIfNullOrEmpty(request.Payload);
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.Generation);
        ValidateId(request.InvocationId, nameof(request.InvocationId));
        if (request.Deadline == default || request.Deadline == DateTimeOffset.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "An explicit admission deadline is required.");
        }

        if (!payloadUtf8.IsEmpty)
        {
            SHA256.HashData(payloadUtf8, destination);
            return;
        }

        HashPayloadUtf8(request.Payload, destination);
    }

    private static byte[] Fingerprint(AllocationRequest request)
    {
        byte[] digest = new byte[SHA256.HashSizeInBytes];

        return digest;
    }

    private static void HashPayloadUtf8(ReadOnlySpan<char> payload, Span<byte> destination)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(payload.Length);
        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(payload, utf8);
            SHA256.HashData(utf8[..written], destination);
            return;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(payload, rented);
            SHA256.HashData(rented.AsSpan(0, written), destination);
        }
        finally
        {


    private static DateTimeOffset AsUtc(DateTime value) => new(value, TimeSpan.Zero);

    private static void AddFairnessKey(NpgsqlBatchCommand command, string? key)
    {
        if (key is null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
            return;
        }

        AddTextParam(command, key);
    }

    private static void AddTextParam(NpgsqlBatchCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = value });

    private static void AddIntParam(NpgsqlBatchCommand command, int value) =>
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = value });

    private static void AddLongParam(NpgsqlCommand command, long value) =>
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = value });

    private static void AddLongParam(NpgsqlBatchCommand command, long value) =>
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = value });

    private static void AddBoolParam(NpgsqlBatchCommand command, bool value) =>
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = value });

    private static void AddGuidParam(NpgsqlBatchCommand command, Guid value) =>
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = value });

    private static void AddByteaParam(NpgsqlBatchCommand command, byte[] value) =>
        command.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = value });

    private static void AddTimestampParam(NpgsqlBatchCommand command, DateTimeOffset value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = value.UtcDateTime });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableTimestampParam(NpgsqlBatchCommand command, DateTimeOffset? value)
    {
        if (value is { } present)
        {
            AddTimestampParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = DBNull.Value });
    }

    private static void AddIntervalParam(NpgsqlBatchCommand command, TimeSpan value) =>
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = value });

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddNullableIntervalParam(NpgsqlBatchCommand command, TimeSpan? value)
    {
        if (value is { } present)
        {
            AddIntervalParam(command, present);
            return;
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
    }

    private static void AddArraySegmentParam<T>(NpgsqlCommand command, NpgsqlDbType elementDbType, ArraySegment<T> segment) =>
        command.Parameters.Add(new NpgsqlParameter<ArraySegment<T>> { NpgsqlDbType = NpgsqlDbType.Array | elementDbType, TypedValue = segment });

    private static void ValidateKey(string value, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameter);
        if (value.Length > 170 && Encoding.UTF8.GetByteCount(value) > 512)
        {

        }
    }

    private static void ValidateId(Guid value, string parameter)
    {
        if (value == Guid.Empty)
        {

        }
    }

    internal static DateTimeOffset ToPostgresTimestamp(DateTimeOffset value)
    {
        DateTime utc = value.UtcDateTime;
        if (!DisableInfinityConversions)
        {
            if (utc == DateTime.MaxValue)
            {
                return DateTimeOffset.MaxValue;
            }

            if (utc == DateTime.MinValue)
            {
                return DateTimeOffset.MinValue;
            }
        }

        return new DateTimeOffset((micros * TimeSpan.TicksPerMicrosecond) + PostgresEpochTicks, TimeSpan.Zero);

        return new NpgsqlCommand(sql, connection, transaction);
    }

    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        var command = Command(transaction, sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return new NpgsqlCommand(sql, connection, transaction);
    }

    private static NpgsqlCommand ReadCommand(NpgsqlTransaction transaction, string sql, params object[] parameters)
    {
        var command = ReadCommand(transaction, sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return command;
    }

    private ValueTask ObserveWriteAsync(
        ExecutionTransaction transaction, Guid invocationId, string write, CancellationToken cancellationToken) =>

            ? ValueTask.CompletedTask
            : observer.ReachAsync(new(transaction, TransactionMoment.AfterWrite, invocationId.ToString("N"), write), cancellationToken);

    private ValueTask ObserveScopeWriteAsync(
        ExecutionTransaction transaction, string tenant, string scope, string write, CancellationToken cancellationToken) =>

        bool allowNewAllocation = true) =>
        this.AdmitCoreAsync(transaction, request, limits, workflow: true, cancellationToken, allowNewAllocation);

    internal async Task<AdmissionResult> AdmitRecordedWorkflowIntentAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        AllocationLimits limits,
        CancellationToken cancellationToken,
        bool releaseOnFailure = true)
    {
        ValidateLimits(limits);
        _ = Fingerprint(request);
        ValidateFairnessPolicyInputs(request, limits.FairnessKey);
        var topology = limits.RelaxedPriority?.Bind();
        var grantRequest = new GrantTarget(request);

        PoolRotationCursor? maybeCursor = null;
        bool tooLong = false;
        bool expired = false;
        bool invalidPolicy = false;
        bool available = false;
        await using (var batch = Batch(transaction))
        {
            var lockPool = new NpgsqlBatchCommand(TryLockConfiguredPoolSql);
            AddTextParam(lockPool, request.Pool);
            AddIntParam(lockPool, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
            AddIntParam(lockPool, topology?.SizingInput ?? 0);
            AddBoolParam(lockPool, topology?.ExplicitSizing ?? false);
            AddIntParam(lockPool, topology?.StripeCount ?? 0);
            AddTextParam(lockPool, limits.OrderingIdentity);
            AddIntParam(lockPool, limits.FairnessKey?.Pending ?? 0);
            AddIntParam(lockPool, limits.FairnessKey?.Concurrency ?? 0);
            batch.BatchCommands.Add(lockPool);

            var capacity = new NpgsqlBatchCommand(CheckCapacitySql);
            AddTextParam(capacity, grantRequest.Pool);
            AddTextParam(capacity, grantRequest.Tenant);
            AddIntParam(capacity, limits.Pool);
            AddIntParam(capacity, limits.PerTenant);
            AddTimestampParam(capacity, grantRequest.Deadline);
            AddFairnessKey(capacity, grantRequest.FairnessKey);
            AddIntParam(capacity, limits.FairnessKey?.Concurrency ?? 0);
            AddTimestampParam(capacity, grantRequest.LatestExternalAdmission);
            AddNullableIntervalParam(capacity, limits.MaximumAdmissionWindow);
            batch.BatchCommands.Add(capacity);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                string? lastTenant = await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false)
                    ? null
                    : reader.GetString(0);
                maybeCursor = new PoolRotationCursor(lastTenant, reader.GetInt64(1));
            }

            if (maybeCursor.HasValue &&
                await reader.NextResultAsync(cancellationToken).ConfigureAwait(false) &&
                await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                available = reader.GetBoolean(0);
                expired = reader.GetBoolean(1);
                invalidPolicy = reader.GetBoolean(2);
                tooLong = reader.GetBoolean(3);
            }
        }

        if (maybeCursor is not { } cursor)
        {
            if (!releaseOnFailure)
            {
                return new(AdmissionStatus.Full);
            }

            return await this.AdmitCoreAsync(transaction, request, limits, workflow: true, cancellationToken, allowNewAllocation: true)
                .ConfigureAwait(false);
        }

        if (tooLong)
        {
            return new(AdmissionStatus.ReplayWindowTooLong);
        }

        if (expired || invalidPolicy)
        {
            if (releaseOnFailure)
            {
                await ReleaseWorkflowPendingAsync(transaction, grantRequest, null, cancellationToken).ConfigureAwait(false);
            }

            return new(expired ? AdmissionStatus.Expired : AdmissionStatus.InvalidPolicy);
        }

        if (!available ||
            (await SelectNextWorkflowAsync(transaction, grantRequest.Pool, limits, topology, cursor, cancellationToken, grantRequest)
                .ConfigureAwait(false))?.InvocationId != grantRequest.InvocationId)
        {
            return new(AdmissionStatus.Full);
        }

        var workId = Guid.NewGuid();
        await using var allocate = Command(transaction, SettleNamedGrantSql);
        AddTextParam(allocate, grantRequest.Tenant);
        AddGuidParam(allocate, grantRequest.InvocationId);
        AddGuidParam(allocate, workId);
        AddIntervalParam(allocate, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddTimestampParam(allocate, grantRequest.LatestExternalAdmission);
        AddBoolParam(allocate, true);
        AddBoolParam(allocate, limits.RotatesFairnessKeys && grantRequest.FairnessKey is not null);
        AddTextParam(allocate, grantRequest.Pool);
        AddBoolParam(allocate, releaseOnFailure);
        DateTime? admissionTime;
        await using (var allocation = await allocate.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            await allocation.ReadAsync(cancellationToken).ConfigureAwait(false);
            admissionTime = await allocation.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : allocation.GetDateTime(0);
            invalidPolicy = allocation.GetBoolean(1);
        }

        if (admissionTime is not { } admittedAt)
        {
            return new(invalidPolicy ? AdmissionStatus.InvalidPolicy : AdmissionStatus.Expired);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Admit, grantRequest.InvocationId, "receipt", cancellationToken)

                : null);
    }

    private static async Task<(long? Generation, IntentSnapshot? Existing)> LockGenerationAndFindIntentAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        byte[] fingerprint,
        CancellationToken cancellationToken)
    {
        await using var batch = Batch(transaction);
        var lockGen = new NpgsqlBatchCommand(LockGenerationForShareSql);
        AddTextParam(lockGen, request.Tenant);
        AddTextParam(lockGen, request.Scope);
        batch.BatchCommands.Add(lockGen);

        var find = new NpgsqlBatchCommand(FindIntentForUpdateSql);
        AddTextParam(find, request.Tenant);
        AddGuidParam(find, request.InvocationId);
        AddTextParam(find, request.Scope);
        AddLongParam(find, request.Generation);
        AddTextParam(find, request.Pool);
        AddTextParam(find, request.OperationKey);
        AddByteaParam(find, fingerprint);
        AddTimestampParam(find, request.Deadline);
        AddFairnessKey(find, request.FairnessKey);
        AddNullableTimestampParam(find, request.FirstGrantAfter);
        batch.BatchCommands.Add(find);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        long? generation = await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? reader.GetInt64(0) : null;
        IntentSnapshot? existing = null;
        if (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false) &&
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            bool matches = reader.GetBoolean(3);
            bool pruned = reader.GetBoolean(4);
            existing = new IntentSnapshot(
                matches,
                matches && pruned,
                matches && !pruned && !await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false)
                    ? ReadReceipt(reader)
                    : null);
        }

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
    }

    private static NpgsqlBatch Batch(NpgsqlTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }
}
