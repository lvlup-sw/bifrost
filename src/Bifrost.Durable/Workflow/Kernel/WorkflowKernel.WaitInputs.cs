// =============================================================================
// <copyright file="WorkflowKernel.WaitInputs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The wait protocol of the kernel (DR-7): the typed commands that register a wait and apply wait inputs, and the
/// closed results of those commands.
/// </summary>
/// <remarks>
/// <para>
/// Each command is one call of a PL/pgSQL function of the <c>workflow</c> store, so it is one exchange and one
/// transaction. The function makes the ownership decision: it locks first, samples the database clock one time and
/// writes only when the expected claim holds (U-10, U-16). This class sends no current time. It runs no binding and
/// no expression while a transaction is open: a decision runs between two exchanges.
/// </para>
/// <para>
/// A command takes typed identities, so a swapped pair does not compile (U-13). The results are closed types with a
/// required match (U-19). Only this class can make a result, because each result is a private nested type.
/// </para>
/// </remarks>
internal abstract partial class WorkflowKernel
{
    /// <summary>The largest number of items in one call of <c>apply_wait_inputs_v1</c>.</summary>
    internal const int WaitInputBatchLimit = 128;

    /// <summary>The default limit of the payload and state bytes in one call of <c>apply_wait_inputs_v1</c>.</summary>
    internal const int WaitInputByteLimit = 16 * 1024 * 1024;

    /// <summary>The number of lost races after which a signal is stored and not decided (DR-7, rule 10).</summary>
    internal const int SignalLostRaceLimit = 3;

    /// <summary>The savepoint of a kernel call that runs in the transaction of a caller.</summary>
    private const string CallerSavepoint = "bifrost_kernel_call";

    /// <summary>
    /// Gets or sets the time for which a signal is sent again to a busy run before the kernel asks the function to
    /// store it (DR-7, rules 2 and 10).
    /// </summary>
    internal static TimeSpan SignalBusyStoreAfter { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Gets the clock that measures the local wait of <see cref="DeliverSignalAsync"/>. It makes no ownership decision.</summary>
    protected virtual TimeProvider WaitClock => TimeProvider.System;

    /// <summary>Gets the optional host-owned group-commit lane for coalesced wait registrations.</summary>
    protected virtual GroupCommitLane<WaitRegistration, WaitRegistrationResult>? WaitRegistrationLane => null;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>register_waits_batch_v1</c>.</summary>
    internal GroupCommitLane<WaitRegistration, WaitRegistrationResult> CreateWaitRegistrationLane() =>
        new(
            this.ExecuteRegisterWaitsBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(150),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteIsolatedRegisterWaitAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>
    /// Commits a wait with its visit and its timer, and releases the pool place of the step, in one exchange.
    /// </summary>
    /// <param name="registration">The run, the expected claim, the wait and the new checkpoint.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result. Only <c>Applied</c> wrote.</returns>
    /// <remarks>
    /// The function checks the claim after its locks: the generation, the revision and, when the caller holds a step
    /// lease, the work and the lease, which must end after the clock sample. A signal wait returns the oldest eligible
    /// buffered signal with the new revision, so the caller can decide and apply it with no read. A registration that
    /// PostgreSQL cannot store is <c>Invalid</c> and commits nothing.
    /// </remarks>
    internal async ValueTask<WaitRegistrationResult> RegisterWaitAsync(WaitRegistration registration, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(registration);
        registration.Validate();
        this.RequireMatchingGenerationScope();
        if (registration.FindFault() is { } fault)
        {
            return new StoredWaitRegistrationResult(WaitInputCode.Invalid, default, null, new WaitInvalid(fault));
        }

        if (registration.CallerTransaction is null
            && registration.RecoveryEpoch is null
            && this.WaitRegistrationLane is { } lane)
        {
            return await this.EnqueueWaitRegistrationWithBusyFallbackAsync(lane, registration, cancellationToken);
        }

        return await this.SendSingleRegisterWaitAsync(registration, cancellationToken);
    }

    private async ValueTask<WaitRegistrationResult> EnqueueWaitRegistrationWithBusyFallbackAsync(
        GroupCommitLane<WaitRegistration, WaitRegistrationResult> lane,
        WaitRegistration registration,
        CancellationToken cancellationToken)
    {
        WaitRegistrationResult result = await lane.EnqueueAsync(registration, cancellationToken);
        return result.Code == WaitInputCode.Busy && registration.WaitForLock
            ? await this.SendSingleRegisterWaitAsync(registration, cancellationToken)
            : result;
    }

    private ValueTask<WaitRegistrationResult> ExecuteIsolatedRegisterWaitAsync(
        WaitRegistration registration,
        CancellationToken cancellationToken) =>
        this.SendSingleRegisterWaitAsync(registration with { WaitForLock = false }, cancellationToken);

    private async ValueTask<WaitRegistrationResult> SendSingleRegisterWaitAsync(
        WaitRegistration registration,
        CancellationToken cancellationToken)
    {
        string pool = registration.Pool ?? this.DefaultPool;
        using var singleLease = PooledArrayLease<WaitRegistration>.Rent(1);
        singleLease.Span[0] = registration;
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = this.CreateRegisterWaitsBatchCommand(
            singleLease.Span[..1],
            registration.WaitForLock,
            registration.RecoveryEpoch,
            columns);

        try
        {
            return await this.CallAsync(
                cmd,
                registration.CallerTransaction,
                (kernel: this, registration.Wait, pool),
                static (state, reader, token) => state.kernel.ReadSingleRegistrationAsync(reader, state.Wait, state.pool, token),
                cancellationToken,
                this.IsBucketFencingActive ? [this.BucketIdFor(registration.Run.Tenant, registration.Run.Scope)] : null);
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            return new StoredWaitRegistrationResult(
                WaitInputCode.Invalid, default, null, new WaitInvalid($"The database refused the registration with SQLSTATE {exception.SqlState}."));
        }
    }

    private async ValueTask ExecuteRegisterWaitsBatchAsync(
        ReadOnlyMemory<WaitRegistration> inputs,
        Memory<WaitRegistrationResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        if (count == 0)
        {
            return;
        }

        using var columns = PooledUnnestBatch.Open();
        using var tenants = columns.Rent<string>(count);
        using var scopes = columns.Rent<string>(count);
        for (int i = 0; i < count; i++)
        {
            tenants[i] = inputs.Span[i].Run.Tenant;
            scopes[i] = inputs.Span[i].Run.Scope;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = this.CreateRegisterWaitsBatchCommand(inputs.Span, waitForLock: false, recoveryEpoch: null, columns);
        cmd.Connection = connScope.Connection;

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadEpochArgumentFunctionAsync(cmd, cancellationToken);
        await this.ReadRegisterWaitsBatchAsync(fenced.Reader, inputs, outputs, cancellationToken);
    }

    private NpgsqlCommand CreateRegisterWaitsBatchCommand(
        ReadOnlySpan<WaitRegistration> items,
        bool waitForLock,
        RecoveryEpochClaim? recoveryEpoch,
        PooledUnnestBatch columns)
    {
        int count = items.Length;
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var workIds = columns.Rent<Guid?>(count);
        using var leaseIds = columns.Rent<Guid?>(count);
        using var waitKinds = columns.Rent<short>(count);
        using var waitIds = columns.Rent<Guid>(count);
        using var nodes = columns.Rent<string>(count);
        using var states = columns.Rent<string>(count);
        using var loops = columns.Rent<string>(count);
        using var staged = columns.Rent<string>(count);
        using var pools = columns.Rent<string>(count);
        using var delays = columns.Rent<TimeSpan?>(count);
        using var deadlines = columns.Rent<DateTimeOffset?>(count);
        using var wakeTokens = columns.Rent<Guid?>(count);
        using var signalNames = columns.Rent<string?>(count);
        using var payloadSchemas = columns.Rent<string?>(count);
        using var requiredGrants = columns.Rent<string?>(count);
        using var prompts = columns.Rent<string?>(count);
        using var lapsedInvocations = columns.Rent<Guid?>(count);
        var sides = new KernelSideArrays();

        this.PopulateRegisterWaitsColumns(
            items, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            workIds.Span, leaseIds.Span, waitKinds.Span, waitIds.Span, nodes.Span, states.Span, loops.Span,
            staged.Span, pools.Span, delays.Span, deadlines.Span, wakeTokens.Span, signalNames.Span,
            payloadSchemas.Span, requiredGrants.Span, prompts.Span, lapsedInvocations.Span, sides);

        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(RegisterWaitsBatchCallSql));
        var cmd = setup.Value;
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds)
            .Array(NpgsqlDbType.Smallint, waitKinds)
            .Array(NpgsqlDbType.Uuid, waitIds)
            .Array(NpgsqlDbType.Text, nodes)
            .Array(NpgsqlDbType.Text, states)
            .Array(NpgsqlDbType.Text, loops)
            .Array(NpgsqlDbType.Text, staged)
            .Array(NpgsqlDbType.Text, pools)
            .Array(NpgsqlDbType.Interval, delays)
            .Array(NpgsqlDbType.TimestampTz, deadlines)
            .Array(NpgsqlDbType.Uuid, wakeTokens)
            .Array(NpgsqlDbType.Text, signalNames)
            .Array(NpgsqlDbType.Text, payloadSchemas)
            .Array(NpgsqlDbType.Text, requiredGrants)
            .Array(NpgsqlDbType.Text, prompts)
            .Array(NpgsqlDbType.Uuid, lapsedInvocations)
            .Bool(true)
            .Bool(waitForLock);
        sides.AddTo(cmd, columns);
        AddRecoveryEpoch(cmd, recoveryEpoch);
        return setup.Transfer();
    }

    private void PopulateRegisterWaitsColumns(
        ReadOnlySpan<WaitRegistration> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid?> workIds,
        Span<Guid?> leaseIds,
        Span<short> waitKinds,
        Span<Guid> waitIds,
        Span<string> nodes,
        Span<string> states,
        Span<string> loops,
        Span<string> staged,
        Span<string> pools,
        Span<TimeSpan?> delays,
        Span<DateTimeOffset?> deadlines,
        Span<Guid?> wakeTokens,
        Span<string?> signalNames,
        Span<string?> payloadSchemas,
        Span<string?> requiredGrants,
        Span<string?> prompts,
        Span<Guid?> lapsedInvocations,
        KernelSideArrays sides)
    {
        for (int i = 0; i < items.Length; i++)
        {
            WaitRegistration registration = items[i];
            WaitTarget wait = registration.Wait;
            ords[i] = i;
            tenants[i] = registration.Run.Tenant;
            wfNames[i] = registration.Run.WorkflowName;
            wfVers[i] = registration.Run.WorkflowVersion;
            scopes[i] = registration.Run.Scope;
            gens[i] = registration.Generation.Value;
            revs[i] = registration.Revision.Value;
            workIds[i] = registration.Claim?.Work.Value ?? registration.CarrierClaim?.Work.Value;
            leaseIds[i] = registration.Claim?.Lease.Value ?? registration.CarrierClaim?.Lease.Value;
            waitKinds[i] = wait.Kind;
            waitIds[i] = wait.Visit.Value;
            nodes[i] = registration.Node;
            states[i] = registration.StateJson;
            loops[i] = registration.LoopsJson;
            staged[i] = registration.StagedJson ?? string.Empty;
            pools[i] = registration.Pool ?? this.DefaultPool;
            delays[i] = wait.Deadline?.Delay;
            deadlines[i] = wait.Deadline?.Instant?.ToUniversalTime();
            wakeTokens[i] = wait.WakeToken?.Value;
            signalNames[i] = wait.SignalName;
            payloadSchemas[i] = wait.PayloadSchema;
            requiredGrants[i] = wait.RequiredGrant;
            prompts[i] = wait.Prompt;
            lapsedInvocations[i] = registration.LapsedCarrier?.Value;
            AddWaitRegistrationSideRecords(i, registration, sides);
        }
    }

    private static void AddWaitRegistrationSideRecords(int ord, WaitRegistration registration, KernelSideArrays sides)
    {
        foreach (KernelSideRecord record in registration.SideRecords)
        {
            sides.Add(ord, record);
        }

        if (registration.Wait.Failure is { } failure)
        {
            sides.Add(ord, KernelSideRecord.DecisionFailed(failure));
        }
    }

    /// <summary>
    /// Runs one kernel function call. With no caller transaction the call takes a connection of the store and is its own
    /// transaction. With a caller transaction the call runs on the connection of the caller, inside a savepoint: the
    /// savepoint, the call and the release go out as one batch, so the call is still one exchange (DR-7).
    /// </summary>
    /// <remarks>
    /// A caller-owned call commits nothing by itself. Its locks last until the caller commits or rolls back. When the
    /// function fails, the kernel goes back to its savepoint, so the transaction of the caller stays usable, and the
    /// error goes to the caller. A deadlock (SQLSTATE 40P01) is such an error: PostgreSQL marks it transient, and it
    /// means "roll back and retry the transaction". The kernel does not retry it, because only the caller can give up
    /// the locks that it took before the call.
    /// </remarks>
    private ValueTask<T> CallAsync<T>(
        NpgsqlCommand call,
        NpgsqlTransaction? callerTransaction,
        Func<NpgsqlDataReader, CancellationToken, ValueTask<T>> read,
        CancellationToken cancellationToken,
        IReadOnlyCollection<string>? targetBucketIds = null) =>
        this.CallAsync(call, callerTransaction, read, static (decode, reader, token) => decode(reader, token),
            cancellationToken, targetBucketIds);

    private async ValueTask<T> CallAsync<TState, T>(
        NpgsqlCommand call,
        NpgsqlTransaction? callerTransaction,
        TState state,
        Func<TState, NpgsqlDataReader, CancellationToken, ValueTask<T>> read,
        CancellationToken cancellationToken,
        IReadOnlyCollection<string>? targetBucketIds)
    {
        await using var fence = await this.EnterCallFenceAsync(callerTransaction, cancellationToken, targetBucketIds);
        if (callerTransaction is null)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
            call.Connection = connScope.Connection;
            await using var owned = await fence.ReadEpochArgumentFunctionAsync(call, cancellationToken);
            return await read(state, owned.Reader, cancellationToken);
        }

        RecoveryEpochClaim? carried = fence.BindEpochArguments(call);

        NpgsqlConnection connection = callerTransaction.Connection
            ?? throw new InvalidOperationException("The caller transaction has ended.");
        await using var batch = new NpgsqlBatch(connection, callerTransaction);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SAVEPOINT " + CallerSavepoint));
        int prefixCount = 0;
        if (fence.BucketClaim is { } buckets)
        {
            batch.BatchCommands.Add(FencedCall.BucketEpochCommand(buckets));
            prefixCount++;
        }

        batch.BatchCommands.Add(FencedCall.MoveToBatch(call));
        batch.BatchCommands.Add(new NpgsqlBatchCommand("RELEASE SAVEPOINT " + CallerSavepoint));
        try
        {
            await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
            for (int skipped = 0; skipped < prefixCount; skipped++)
            {
                await reader.NextResultAsync(cancellationToken);
            }

            T result = await read(state, reader, cancellationToken);
            while (await reader.NextResultAsync(cancellationToken))
            {
            }

            return result;
        }
        catch (Exception error) when (callerTransaction.Connection is not null)
        {
            await UndoCallerCallAsync(callerTransaction);
            if (error is PostgresException { SqlState: BucketEpochMovedSqlState } bucketMoved)
            {
                throw new BucketEpochFenceException(bucketMoved.MessageText, bucketMoved);
            }

            if (error is PostgresException { SqlState: RecoveryEpochMovedSqlState } && carried is { } moved && this.RecoveryFence is { } enrolled)
            {
                throw await enrolled.RefuseMovedEpochAsync(moved, cancellationToken);
            }

            throw;
        }
    }

    /// <summary>
    /// Opens the fence of a call of <see cref="CallAsync{T}"/>. A call in the transaction of a caller takes no permit of
    /// the independent gate, because the transaction of the caller holds its own permit and receipt; the managed epoch
    /// still goes into the call, which costs nothing.
    /// </summary>
    private ValueTask<FencedCall> EnterCallFenceAsync(
        NpgsqlTransaction? callerTransaction,
        CancellationToken cancellationToken,
        IReadOnlyCollection<string>? targetBucketIds = null) =>
        callerTransaction is null
        || this.RecoveryFence?.Match(static _ => true, static _ => false) == true
        || this.IsBucketFencingActive
            ? this.EnterFenceAsync(cancellationToken, targetBucketIds)
            : ValueTask.FromResult(FencedCall.None);

    /// <summary>
    /// Goes back to the savepoint of a caller-owned call that failed, so that the caller does not commit a part of it.
    /// When the savepoint is gone, the first error still goes to the caller, who must roll back.
    /// </summary>
    private static async Task UndoCallerCallAsync(NpgsqlTransaction callerTransaction)
    {
        try
        {
            await using var undo = new NpgsqlBatch(callerTransaction.Connection, callerTransaction);
            undo.BatchCommands.Add(new NpgsqlBatchCommand("ROLLBACK TO SAVEPOINT " + CallerSavepoint));
            undo.BatchCommands.Add(new NpgsqlBatchCommand("RELEASE SAVEPOINT " + CallerSavepoint));
            await undo.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception exception) when (exception is NpgsqlException or InvalidOperationException)
        {
        }
    }

    /// <summary>
    /// Applies approvals, signals, timers and parent wakes. Each item gets its own result, and one item never changes
    /// the result of another item (DR-7, rule 1).
    /// </summary>
    /// <param name="inputs">The items. A call sends at most <see cref="WaitInputBatchLimit"/> of them in one exchange.</param>
    /// <param name="options">The pool, its limits and the mode of the call.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>One result for each item, in the order of <paramref name="inputs"/>.</returns>
    /// <remarks>
    /// <para>
    /// The kernel checks each item before the call: text with the NUL character and a side record that PostgreSQL
    /// cannot store make the item <c>Invalid</c>, and the item is not sent. The function checks each payload and
    /// each proposal again. If the call still fails with a data error, the kernel sends its items one at a time, and
    /// the item that fails alone is <c>Invalid</c>. The receipts of the function make the second send safe.
    /// </para>
    /// <para>
    /// Items go in input order, in calls of at most <see cref="WaitInputBatchLimit"/> items and within the byte limit.
    /// A batch that fits takes one exchange.
    /// </para>
    /// </remarks>
    internal async ValueTask<IReadOnlyList<WaitInputResult>> ApplyWaitInputsAsync(
        IReadOnlyList<WaitInput> inputs,
        WaitInputBatchOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(inputs);
        ArgumentNullException.ThrowIfNull(options);
        if (inputs.Count == 1
            && this.WaitInputProposalLane is { } lane
            && CanCoalesceWaitInputProposal(inputs[0], options))
        {
            var nonBlockingOptions = options.WaitForLock ? options with { WaitForLock = false } : options;
            var coalesced = await lane.EnqueueAsync(new WaitInputProposalBatchItem(inputs[0], nonBlockingOptions), cancellationToken);
            if (coalesced.Code != WaitInputCode.Busy || !options.WaitForLock)
            {
                return [coalesced];
            }
        }

        var results = new WaitInputResult[inputs.Count];
        await this.ApplyWaitInputsAsync(inputs, options, results, cancellationToken);
        return results;
    }

    /// <summary>
    /// Applies a page of claimed inputs as a set: each part of the page is one call and one transaction. When the call
    /// of a part fails for any reason, the kernel sends the items of that part again, one at a time, so a fault of the
    /// call, such as a deadlock, never leaves the page to the end of its claim.
    /// </summary>
    /// <param name="inputs">The items. Each item has a proposal for a successor in the pool of the call.</param>
    /// <param name="options">The pool, its limits and the mode of the calls. A part keeps within the byte limit.</param>
    /// <param name="reportFailure">The report of a call that failed. It gets each failure.</param>
    /// <param name="cancellationToken">A token that stops the page.</param>
    /// <param name="onAnswer">
    /// Gets the position and the result of each item as soon as its call is committed. A granted lease runs from that commit,
    /// so a caller starts the step here and not after the last call of the page. It must not throw.
    /// </param>
    /// <returns>
    /// One result for each item, in the order of <paramref name="inputs"/>. An item with no answer has a null result.
    /// </returns>
    /// <remarks>
    /// <para>
    /// An item that settles its run on a parent has a call of its own, after the parts of the other items. The settlement
    /// locks the queue row of the parent. A step that ends a sibling locks that row before the pool, but a part locks the pool
    /// first, and the rows of several parents have no common order in a part. One of the two commits would end as a deadlock.
    /// </para>
    /// <para>
    /// This method does not throw for a call that failed or was cancelled, because the caller must finish the items that
    /// are committed: each one can hold a granted lease. The caller tests the token after that work.
    /// </para>
    /// <para>
    /// The second send of an item has the same identities as the first (U-11). When the first call committed and its
    /// answer was lost, the second send is a <c>Duplicate</c> and the granted lease has no owner. The kernel ends such a
    /// lease at once, so the pool recovers the step and does not wait for the full lease time. When that call fails too,
    /// the lease ends by itself at its expiry.
    /// </para>
    /// </remarks>
    internal Task<WaitInputResult?[]> ApplyWaitInputPageAsync(
        IReadOnlyList<WaitInput> inputs,
        WaitInputBatchOptions options,
        Action<Exception>? reportFailure,
        CancellationToken cancellationToken,
        Action<int, WaitInputResult>? onAnswer = null) =>
        this.ApplyWaitInputPageAsync(inputs, options, reportFailure, cancellationToken, onAnswer,
            static (callback, index, result) => callback?.Invoke(index, result));

    /// <summary>Publishes each answer before sending the next batch, using the caller's explicit state.</summary>
    internal async Task<WaitInputResult?[]> ApplyWaitInputPageAsync<TState>(
        IReadOnlyList<WaitInput> inputs,
        WaitInputBatchOptions options,
        Action<Exception>? reportFailure,
        CancellationToken cancellationToken,
        TState state,
        Action<TState, int, WaitInputResult> onAnswer)
    {
        ArgumentNullException.ThrowIfNull(inputs);
        ArgumentNullException.ThrowIfNull(options);
        var results = new WaitInputResult?[inputs.Count];
        int[] order = OrderWaitInputs(inputs);
        var page = new WaitInputPage<TState>(this, options, order, results, reportFailure, state, onAnswer, cancellationToken);
        var part = new List<WaitInput>(Math.Min(inputs.Count, WaitInputBatchLimit));
        for (int start = 0; start < inputs.Count && !cancellationToken.IsCancellationRequested; start += part.Count)
        {
            part.Clear();
            long bytes = 0;
            for (int next = start; next < inputs.Count && part.Count < WaitInputBatchLimit; next++)
            {
                WaitInput input = inputs[order[next]];
                bytes += input.ByteCount;
                if (part.Count > 0 && (bytes > options.ByteLimit || input.SettlesOnParent))
                {
                    break;
                }

                part.Add(input);
            }

            var answers = new WaitInputResult?[part.Count];
            bool sent = await page.TrySendAsync(part, answers);
            for (int index = 0; index < answers.Length; index++)
            {
                page.Publish(start + index, answers[index]);
            }

            if (!sent)
            {
                await page.SendOneByOneAsync(part, answers, start);
            }
        }

        return results;
    }

    /// <summary>Keep both groups stable, applying parent settlements after ordinary inputs.</summary>
    private static int[] OrderWaitInputs(IReadOnlyList<WaitInput> inputs)
    {
        var order = new int[inputs.Count];
        int first = 0;
        int last = inputs.Count;
        for (int index = 0; index < inputs.Count; index++)
        {
            int position = inputs[index].SettlesOnParent ? --last : first++;
            order[position] = index;
        }

        Array.Reverse(order, last, order.Length - last);
        return order;
    }

    private readonly struct WaitInputPage<TState>(
        WorkflowKernel kernel,
        WaitInputBatchOptions options,
        int[] order,
        WaitInputResult?[] results,
        Action<Exception>? reportFailure,
        TState state,
        Action<TState, int, WaitInputResult> onAnswer,
        CancellationToken cancellationToken)
    {
        internal void Publish(int position, WaitInputResult? answer)
        {
            if (answer is null)
            {
                return;
            }

            results[order[position]] = answer;
            onAnswer(state, order[position], answer);
        }

        internal async Task<bool> TrySendAsync(IReadOnlyList<WaitInput> items, WaitInputResult?[] answers)
        {
            try
            {
                await kernel.ApplyWaitInputsAsync(items, options, answers, cancellationToken);
                return true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception error)
            {
                reportFailure?.Invoke(error);
                return false;
            }
        }

        internal async Task SendOneByOneAsync(List<WaitInput> items, WaitInputResult?[] answers, int start)
        {
            var unowned = new List<(WaitInput Item, Guid WorkId, Guid LeaseId)>();
            var answer = new WaitInputResult?[1];
            for (int index = 0; index < items.Count; index++)
            {
                if (answers[index] is null && !cancellationToken.IsCancellationRequested)
                {
                    answer[0] = null;
                    _ = await this.TrySendAsync([items[index]], answer);
                    answers[index] = answer[0];
                    this.Publish(start + index, answer[0]);
                }

                if (answers[index]?.Code != WaitInputCode.Applied &&
                    items[index].Proposal?.Successor.ReservedSlot is { } reservedSlot)
                {
                    unowned.Add((items[index], reservedSlot.Work.Value, reservedSlot.Lease.Value));
                }
            }

            if (unowned.Count == 0)
            {
                return;
            }

            try
            {
                await EmbeddedWorkflowKernelStore.ExpireOwnedKernelLeasesAsync(
                    kernel.DataSource,
                    [.. unowned.Select(static entry => entry.Item.Run.Tenant)],
                    [.. unowned.Select(static entry => entry.Item.Run.WorkflowName)],
                    [.. unowned.Select(static entry => entry.Item.Run.WorkflowVersion)],
                    [.. unowned.Select(static entry => entry.Item.Run.Scope)],
                    [.. unowned.Select(static entry => entry.WorkId)],
                    [.. unowned.Select(static entry => entry.LeaseId)]);
            }
            catch (Exception error)
            {
                reportFailure?.Invoke(error);
            }
        }
    }

    /// <summary>
    /// Sends the items and writes each result at the position of its item. When a call fails, the results of the calls
    /// that are committed stay in <paramref name="results"/>, and each other item has no result.
    /// </summary>
    private async ValueTask ApplyWaitInputsAsync(
        IReadOnlyList<WaitInput> inputs,
        WaitInputBatchOptions options,
        WaitInputResult?[] results,
        CancellationToken cancellationToken)
    {
        this.RequireMatchingGenerationScope();
        var chunk = new List<int>(Math.Min(inputs.Count, WaitInputBatchLimit));
        long chunkBytes = 0;
        for (int index = 0; index < inputs.Count; index++)
        {
            WaitInput input = inputs[index] ?? throw new ArgumentException("A wait input is null.", nameof(inputs));
            if (input.FindFault() is { } fault)
            {
                results[index] = InvalidInput(fault);
                continue;
            }

            long bytes = input.ByteCount;
            if (chunk.Count == WaitInputBatchLimit || (chunk.Count > 0 && chunkBytes + bytes > options.ByteLimit))
            {
                await this.ApplyChunkAsync(inputs, chunk, options, results, cancellationToken);
                chunk.Clear();
                chunkBytes = 0;
            }

            chunk.Add(index);
            chunkBytes += bytes;
        }

        if (chunk.Count > 0)
        {
            await this.ApplyChunkAsync(inputs, chunk, options, results, cancellationToken);
        }
    }

    private const string DeliverSignalsBatchCallSql =
        "SELECT o_ord, o_code, o_generation, o_revision, o_now, o_status, o_node, o_effect_scope, o_state, o_loops, " +
        "o_staged, o_origin, o_deployment_id, o_graph_digest, o_format, o_visit_id, o_visit_deadline, " +
        "o_visit_wake_token, o_visit_opened_at, o_program " +
        "FROM bifrost_server.deliver_signals_batch_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)";

    private const string ReadNextBufferedSignalSql = """
        SELECT s.deduplication_id, COALESCE(s.delivery_id, s.deduplication_id), s.payload::text, s.actor, s.recorded_at
        FROM bifrost_server.workflow_signal AS s
        WHERE s.tenant = $1
          AND s.workflow_name = $2
          AND s.workflow_version = $3
          AND s.scope = $4
          AND s.signal_name = $5
          AND NOT s.consumed
          AND (s.payload_schema = '' OR COALESCE($6, '') = '' OR s.payload_schema = $6)
          AND (s.awakeable_generation IS NULL OR s.awakeable_generation = $7)
        ORDER BY s.signal_sequence ASC
        LIMIT 1
        """;

    /// <summary>Gets the optional host-owned group-commit lane for coalesced signal-early ingress.</summary>
    protected virtual GroupCommitLane<SignalIngressBatchItem, WaitInputResult>? SignalIngressLane => null;

    /// <summary>Gets the optional host-owned group-commit lane for coalesced wait-input wake-and-claim proposals.</summary>
    protected virtual GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult>? WaitInputProposalLane => null;

    /// <summary>Gets the number of coalesced signal-ingress SQL batches executed by this kernel.</summary>
    internal long SignalIngressBatchCount => this.SignalIngressLane?.BatchCount ?? 0;

    /// <summary>Gets the total number of early signals submitted to this kernel's signal-ingress lane.</summary>
    internal long SignalIngressSubmittedCount => this.SignalIngressLane?.SubmittedCount ?? 0;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to this kernel's batched signal ingress SQL.</summary>
    internal GroupCommitLane<SignalIngressBatchItem, WaitInputResult> CreateSignalIngressLane() =>
        new(
            this.ExecuteSignalIngressBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500));

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to this kernel's batched wait-input proposal SQL.</summary>
    internal GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> CreateWaitInputProposalLane() =>
        new(
            this.ExecuteWaitInputProposalBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500));

    private static bool CanCoalesceWaitInputProposal(WaitInput input, WaitInputBatchOptions options) =>
        options.CallerTransaction is null
        && options.RecoveryEpoch is null
        && !HasSettlementRecord(input);

    private static bool HasSettlementRecord(WaitInput input)
    {
        if (input.Proposal?.SideRecords is not { Count: > 0 } records)
        {
            return false;
        }

        for (int i = 0; i < records.Count; i++)
        {
            if (records[i].IsSettlement)
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask ExecuteWaitInputProposalBatchAsync(
        ReadOnlyMemory<WaitInputProposalBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        if (count == 1)
        {
            var singleResults = new WaitInputResult[1];
            await this.ApplyWaitInputsAsync([inputs.Span[0].Input], inputs.Span[0].Options, singleResults, cancellationToken);
            outputs.Span[0] = singleResults[0];
            return;
        }

        if (AllShareWaitProposalOptions(inputs.Span))
        {
            await this.ExecuteUniformWaitProposalBatchAsync(inputs, outputs, cancellationToken);
            return;
        }

        await this.ExecuteGroupedWaitProposalBatchAsync(inputs, outputs, cancellationToken);
    }

    private static bool AllShareWaitProposalOptions(ReadOnlySpan<WaitInputProposalBatchItem> items)
    {
        var first = items[0].Options;
        for (int i = 1; i < items.Length; i++)
        {
            if (!WaitProposalOptionsMatch(first, items[i].Options))
            {
                return false;
            }
        }

        return true;
    }

    private static bool WaitProposalOptionsMatch(WaitInputBatchOptions a, WaitInputBatchOptions b) =>
        StringComparer.Ordinal.Equals(a.Pool, b.Pool)
        && a.WaitForLock == b.WaitForLock
        && a.PendingLimits == b.PendingLimits
        && a.AllocationLimits == b.AllocationLimits
        && a.ByteLimit == b.ByteLimit;

    private async ValueTask ExecuteUniformWaitProposalBatchAsync(
        ReadOnlyMemory<WaitInputProposalBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        var batchInputs = new WaitInput[count];
        for (int i = 0; i < count; i++)
        {
            batchInputs[i] = inputs.Span[i].Input;
        }

        var batchResults = new WaitInputResult[count];
        await this.ApplyWaitInputsAsync(batchInputs, inputs.Span[0].Options, batchResults, cancellationToken);
        batchResults.AsSpan().CopyTo(outputs.Span);
    }

    private async ValueTask ExecuteGroupedWaitProposalBatchAsync(
        ReadOnlyMemory<WaitInputProposalBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        var handled = new bool[count];
        for (int start = 0; start < count; start++)
        {
            if (handled[start])
            {
                continue;
            }

            await this.ExecuteWaitProposalGroupAtAsync(inputs, outputs, handled, start, cancellationToken);
        }
    }

    private async ValueTask ExecuteWaitProposalGroupAtAsync(
        ReadOnlyMemory<WaitInputProposalBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        bool[] handled,
        int start,
        CancellationToken cancellationToken)
    {
        var anchorOptions = inputs.Span[start].Options;
        var indexes = new List<int> { start };
        handled[start] = true;
        for (int i = start + 1; i < inputs.Length; i++)
        {
            if (handled[i] || !WaitProposalOptionsMatch(anchorOptions, inputs.Span[i].Options))
            {
                continue;
            }

            handled[i] = true;
            indexes.Add(i);
        }

        var groupInputs = new WaitInput[indexes.Count];
        for (int i = 0; i < indexes.Count; i++)
        {
            groupInputs[i] = inputs.Span[indexes[i]].Input;
        }

        var groupResults = new WaitInputResult[indexes.Count];
        await this.ApplyWaitInputsAsync(groupInputs, anchorOptions, groupResults, cancellationToken);
        for (int i = 0; i < indexes.Count; i++)
        {
            outputs.Span[indexes[i]] = groupResults[i];
        }
    }

    /// <summary>
    /// Reads the oldest unconsumed buffered signal matching <paramref name="signalName"/> without opening a write
    /// transaction, so step completion can fold an early signal directly into its handoff or terminal commit (#770 PR 3.3).
    /// </summary>
    internal async ValueTask<BufferedSignal?> TryReadNextBufferedSignalAsync(
        RunKey run,
        long generation,
        string signalName,
        string? payloadSchema,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(signalName))
        {
            return null;
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(ReadNextBufferedSignalSql, scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(run.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Text(signalName)
            .Text(payloadSchema)
            .BigInt(generation);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new BufferedSignal(
            SignalDeliveryId.From(row.String(0)),
            signalName,
            row.String(2),
            row.StringOrNull(3),
            row.DateTimeOffset(4));
    }

    /// <summary>
    /// Coalesces a no-proposal signal delivery through <see cref="SignalIngressLane"/> into
    /// <c>bifrost_server.deliver_signals_batch_v1</c> when outside a caller transaction.
    /// </summary>
    internal ValueTask<WaitInputResult> EnqueueSignalIngressAsync(
        WaitInput signal,
        WaitInputBatchOptions options,
        CancellationToken cancellationToken)
    {
        if (signal.Kind != WaitInputKindSignal
            || signal.Proposal is not null
            || options.CallerTransaction is not null
            || this.SignalIngressLane is not { } lane)
        {
            return this.ApplySingleWaitInputAsync(signal, options, cancellationToken);
        }

        if (signal.FindFault() is { } fault)
        {
            return ValueTask.FromResult(InvalidInput(fault));
        }

        var item = new SignalIngressBatchItem(signal, options.Pool ?? this.DefaultPool, CheckGeneration: true, WaitForLock: false);
        return this.EnqueueSignalIngressWithBusyFallbackAsync(lane, item, signal, options, cancellationToken);
    }

    private async ValueTask<WaitInputResult> EnqueueSignalIngressWithBusyFallbackAsync(
        GroupCommitLane<SignalIngressBatchItem, WaitInputResult> lane,
        SignalIngressBatchItem item,
        WaitInput signal,
        WaitInputBatchOptions options,
        CancellationToken cancellationToken)
    {
        var result = await lane.EnqueueAsync(item, cancellationToken);
        return result.Code == WaitInputCode.Busy && options.WaitForLock
            ? await this.ApplySingleWaitInputAsync(signal, options, cancellationToken)
            : result;
    }

    private async ValueTask<WaitInputResult> ApplySingleWaitInputAsync(
        WaitInput input,
        WaitInputBatchOptions options,
        CancellationToken cancellationToken)
    {
        var results = new WaitInputResult[1];
        await this.ApplyWaitInputsAsync([input], options, results, cancellationToken);
        return results[0];
    }

    private async ValueTask ExecuteSignalIngressBatchAsync(
        ReadOnlyMemory<SignalIngressBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        CancellationToken cancellationToken)
    {
        this.RequireMatchingGenerationScope();
        int count = inputs.Length;
        bool uniformFlags = AllHaveSameIngressFlags(inputs.Span, out bool checkGeneration, out bool waitForLock);
        if (uniformFlags)
        {
            await this.ExecuteDeliverSignalsSubBatchAsync(inputs, outputs, checkGeneration, waitForLock, cancellationToken);
            return;
        }

        for (int mask = 0; mask < 4; mask++)
        {
            bool checkGen = (mask & 1) != 0;
            bool waitLock = (mask & 2) != 0;
            await this.ExecuteFilteredSignalIngressSubBatchAsync(inputs, outputs, checkGen, waitLock, cancellationToken);
        }
    }

    private static bool AllHaveSameIngressFlags(
        ReadOnlySpan<SignalIngressBatchItem> items,
        out bool checkGeneration,
        out bool waitForLock)
    {
        checkGeneration = items[0].CheckGeneration;
        waitForLock = items[0].WaitForLock;
        for (int i = 1; i < items.Length; i++)
        {
            if (items[i].CheckGeneration != checkGeneration || items[i].WaitForLock != waitForLock)
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask ExecuteFilteredSignalIngressSubBatchAsync(
        ReadOnlyMemory<SignalIngressBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        bool checkGeneration,
        bool waitForLock,
        CancellationToken cancellationToken)
    {
        var indexes = CollectMatchingIngressIndexes(inputs.Span, checkGeneration, waitForLock);
        if (indexes.Count == 0)
        {
            return;
        }

        using var subIn = PooledArrayLease<SignalIngressBatchItem>.Rent(indexes.Count);
        using var subOut = PooledArrayLease<WaitInputResult>.Rent(indexes.Count);
        for (int i = 0; i < indexes.Count; i++)
        {
            subIn.Span[i] = inputs.Span[indexes[i]];
        }

        await this.ExecuteDeliverSignalsSubBatchAsync(
            subIn.Memory[..indexes.Count],
            subOut.Memory[..indexes.Count],
            checkGeneration,
            waitForLock,
            cancellationToken);
        for (int i = 0; i < indexes.Count; i++)
        {
            outputs.Span[indexes[i]] = subOut.Span[i];
        }
    }

    private static List<int> CollectMatchingIngressIndexes(
        ReadOnlySpan<SignalIngressBatchItem> items,
        bool checkGeneration,
        bool waitForLock)
    {
        var indexes = new List<int>();
        for (int i = 0; i < items.Length; i++)
        {
            if (items[i].CheckGeneration == checkGeneration && items[i].WaitForLock == waitForLock)
            {
                indexes.Add(i);
            }
        }

        return indexes;
    }

    private async ValueTask ExecuteDeliverSignalsSubBatchAsync(
        ReadOnlyMemory<SignalIngressBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        bool checkGeneration,
        bool waitForLock,
        CancellationToken cancellationToken)
    {
        PostgresException fault;
        try
        {
            await this.ExecuteDeliverSignalsSubBatchCoreAsync(inputs, outputs, checkGeneration, waitForLock, cancellationToken);
            return;
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            fault = exception;
        }

        if (inputs.Length == 1)
        {
            outputs.Span[0] = InvalidInput($"The database refused the item with SQLSTATE {fault.SqlState}.");
            return;
        }

        for (int i = 0; i < inputs.Length; i++)
        {
            var item = inputs.Span[i];
            var singleOptions = new WaitInputBatchOptions { Pool = item.Pool, WaitForLock = item.WaitForLock };
            var singleResult = await this.ApplySingleWaitInputAsync(item.Signal, singleOptions, cancellationToken);
            outputs.Span[i] = singleResult;
        }
    }

    private async ValueTask ExecuteDeliverSignalsSubBatchCoreAsync(
        ReadOnlyMemory<SignalIngressBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        bool checkGeneration,
        bool waitForLock,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var wfNames = PooledUnnestColumn<string>.Rent(count);
        using var wfVers = PooledUnnestColumn<int>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var expectedGens = PooledUnnestColumn<long?>.Rent(count);
        using var inputIds = PooledUnnestColumn<string?>.Rent(count);
        using var inputNames = PooledUnnestColumn<string?>.Rent(count);
        using var inputSchemas = PooledUnnestColumn<string?>.Rent(count);
        using var inputShas = PooledUnnestColumn<string?>.Rent(count);
        using var inputPayloads = PooledUnnestColumn<string?>.Rent(count);
        using var actors = PooledUnnestColumn<string?>.Rent(count);
        using var adapterDigests = PooledUnnestColumn<string?>.Rent(count);
        using var stores = PooledUnnestColumn<bool>.Rent(count);
        using var expectedDeps = PooledUnnestColumn<string?>.Rent(count);
        using var expectedDigests = PooledUnnestColumn<string?>.Rent(count);

        PopulateSignalIngressArrays(
            inputs.Span,
            ords.Span,
            tenants.Span,
            wfNames.Span,
            wfVers.Span,
            scopes.Span,
            expectedGens.Span,
            inputIds.Span,
            inputNames.Span,
            inputSchemas.Span,
            inputShas.Span,
            inputPayloads.Span,
            actors.Span,
            adapterDigests.Span,
            stores.Span,
            expectedDeps.Span,
            expectedDigests.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(DeliverSignalsBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, expectedGens)
            .Array(NpgsqlDbType.Text, inputIds)
            .Array(NpgsqlDbType.Text, inputNames)
            .Array(NpgsqlDbType.Text, inputSchemas)
            .Array(NpgsqlDbType.Text, inputShas)
            .Array(NpgsqlDbType.Text, inputPayloads)
            .Array(NpgsqlDbType.Text, actors)
            .Array(NpgsqlDbType.Text, adapterDigests)
            .Array(NpgsqlDbType.Boolean, stores)
            .Bool(checkGeneration)
            .Bool(waitForLock)
            .Text(null)
            .BigInt(null)
            .Array(NpgsqlDbType.Text, expectedDeps)
            .Array(NpgsqlDbType.Text, expectedDigests);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await this.ReadSignalIngressBatchResultsAsync(fenced.Reader, inputs, outputs, cancellationToken);
    }

    private static void PopulateSignalIngressArrays(
        ReadOnlySpan<SignalIngressBatchItem> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long?> expectedGens,
        Span<string?> inputIds,
        Span<string?> inputNames,
        Span<string?> inputSchemas,
        Span<string?> inputShas,
        Span<string?> inputPayloads,
        Span<string?> actors,
        Span<string?> adapterDigests,
        Span<bool> stores,
        Span<string?> expectedDeps,
        Span<string?> expectedDigests)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var input = items[i].Signal;
            ords[i] = i;
            tenants[i] = input.Run.Tenant;
            wfNames[i] = input.Run.WorkflowName;
            wfVers[i] = input.Run.WorkflowVersion;
            scopes[i] = input.Run.Scope;
            expectedGens[i] = input.ExpectedGeneration?.Value;
            inputIds[i] = input.InputId;
            inputNames[i] = input.InputName;
            inputSchemas[i] = input.PayloadSchema;
            inputShas[i] = input.Fingerprint?.Hex;
            inputPayloads[i] = input.PayloadJson;
            actors[i] = input.Actor;
            adapterDigests[i] = input.AdapterDigest;
            stores[i] = input.Store;
            expectedDeps[i] = input.ExpectedDeployment;
            expectedDigests[i] = input.ExpectedGraphDigest;
        }
    }

    private async ValueTask ReadSignalIngressBatchResultsAsync(
        NpgsqlDataReader reader,
        ReadOnlyMemory<SignalIngressBatchItem> inputs,
        Memory<WaitInputResult> outputs,
        CancellationToken cancellationToken)
    {
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            if ((uint)ord >= (uint)outputs.Length)
            {
                continue;
            }

            var item = inputs.Span[ord];
            var result = ReadDeliveredSignalRow(row, item.Signal);
            outputs.Span[ord] = result;
            this.HintWake(item.Pool, result.WakeAt);
        }
    }

    private static StoredWaitInputResult ReadDeliveredSignalRow(PgRowReader row, WaitInput input)
    {
        WaitInputCode code = ReadCode(row.Int16(1));
        RunGeneration? generation = row.Int64OrNull(2) is { } gen ? RunGeneration.From(gen) : null;
        RunRevision? revision = row.Int32OrNull(3) is { } rev ? RunRevision.From(rev) : null;
        DateTimeOffset now = row.DateTimeOffset(4);
        VisitId? visit = row.GuidOrNull(15) is { } v ? VisitId.From(v) : null;
        DateTimeOffset? visitDeadline = row.DateTimeOffsetOrNull(16);
        WakeToken? visitWakeToken = row.GuidOrNull(17) is { } wt ? WakeToken.From(wt) : null;
        var facts = new WaitInputFacts(generation, revision, now, visit, visitDeadline);
        if (code == WaitInputCode.WaitingForDecision)
        {
            WaitSnapshot snapshot = ReadDeliveredSignalSnapshot(row, generation, revision, now, visit, visitDeadline, visitWakeToken);
            return new StoredWaitInputResult(code, facts, null, snapshot, null, null);
        }

        if (code == WaitInputCode.Buffered)
        {
            return new StoredWaitInputResult(code, facts, null, null, null, null) { WakeAt = input.Store ? now : null };
        }

        if (code == WaitInputCode.Invalid)
        {
            return new StoredWaitInputResult(code, facts, null, null, null, new WaitInvalid("The database could not read the signal payload."));
        }

        return new StoredWaitInputResult(code, facts, null, null, null, null);
    }

    private static WaitSnapshot ReadDeliveredSignalSnapshot(
        PgRowReader row,
        RunGeneration? generation,
        RunRevision? revision,
        DateTimeOffset now,
        VisitId? visit,
        DateTimeOffset? visitDeadline,
        WakeToken? visitWakeToken)
    {
        if (row.StringOrNull(5) is not { } status || generation is not { } snapGen || revision is not { } snapRev)
        {
            throw new InvalidOperationException("deliver_signals_batch_v1 returned WaitingForDecision with no snapshot.");
        }

        return new WaitSnapshot(
            snapGen,
            snapRev,
            now,
            status,
            row.StringOrNull(6),
            row.StringOrNull(7),
            row.StringOrNull(8),
            row.StringOrNull(9),
            row.StringOrNull(10),
            row.StringOrNull(11),
            row.StringOrEmpty(12),
            row.StringOrEmpty(13),
            row.Int16OrNull(14) ?? 0,
            visit,
            visitDeadline,
            visitWakeToken,
            null,
            row.BytesOrNull(19))
        {
            VisitOpenedAt = row.DateTimeOffsetOrNull(18),
        };
    }

    internal readonly record struct SignalIngressBatchItem(
        WaitInput Signal,
        string Pool,
        bool CheckGeneration,
        bool WaitForLock);

    internal readonly record struct WaitInputProposalBatchItem(
        WaitInput Input,
        WaitInputBatchOptions Options);

    /// <summary>
    /// Delivers one signal. The signal is acknowledged only after the function stored it or applied it (DR-7, rule 10).
    /// </summary>
    /// <param name="signal">The signal, with no proposal.</param>
    /// <param name="decide">The decision of the host for a run that waits for the signal. It runs between two exchanges, with no lock held.</param>
    /// <param name="options">The pool, its limits and the mode of the calls.</param>
    /// <param name="cancellationToken">A token that cancels the delivery.</param>
    /// <returns>
    /// The result of the last call. <c>Buffered</c> and <c>Applied</c> mean that the signal is committed. <c>Busy</c>
    /// means that the run stayed locked and nothing is stored: the caller can send the signal again.
    /// </returns>
    /// <remarks>
    /// <para>
    /// The first call sends the signal with no proposal, because the host does not know if the run waits. A run that does
    /// not wait for the signal, or that has an older eligible signal, stores it at once: that is one exchange. A run that
    /// waits returns its snapshot. The host decides, and the second call applies the decision: that is two exchanges.
    /// </para>
    /// <para>
    /// A <c>Stale</c> answer to a proposal is a lost race. After <see cref="SignalLostRaceLimit"/> lost races the kernel
    /// asks the function to store the signal with its wake in one commit. A <c>Busy</c> answer is not a lost race: the
    /// kernel sends the same item again, with no new read and no new decision, for <see cref="SignalBusyStoreAfter"/>.
    /// Then it asks the function to store the signal. An expired visit also stores the signal. After a lost race with a
    /// snapshot that does not wait for this signal, the kernel sends the signal again with no proposal, and the function
    /// buffers it or returns a new snapshot.
    /// </para>
    /// </remarks>
    [HotExecutionPath]
    internal async ValueTask<WaitInputResult> DeliverSignalAsync(
        WaitInput signal,
        WaitDecision decide,
        WaitInputBatchOptions options,
        CancellationToken cancellationToken,
        Func<WaitInputBatchOptions?>? proposalOptions = null)
    {
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentNullException.ThrowIfNull(decide);
        ArgumentNullException.ThrowIfNull(options);
        if (signal.Kind != WaitInputKindSignal || signal.Proposal is not null || signal.Store)
        {
            throw new ArgumentException("Deliver a signal with no proposal and no store request.", nameof(signal));
        }

        WaitInput current = signal;
        int lostRaces = 0;
        long? busySince = null;
        TimeSpan pause = TimeSpan.FromMilliseconds(1);
        while (true)
        {
            WaitInputBatchOptions effectiveOptions = current.Proposal is not null && proposalOptions?.Invoke() is { } decidedOptions
                ? decidedOptions
                : options;
            WaitInputResult result = current.Proposal is null && effectiveOptions.CallerTransaction is null
                ? await this.EnqueueSignalIngressAsync(current, effectiveOptions, cancellationToken)
                : (await this.ApplyWaitInputsAsync([current], effectiveOptions, cancellationToken))[0];
            (SignalStep step, WaitSnapshot? snapshot) = ClassifyDeliveredSignalStep(result);
            if (step == SignalStep.Busy)
            {
                if (current.Store)
                {
                    return result;
                }

                (current, busySince, pause) = await this.AdvanceBusySignalRetryAsync(signal, current, busySince, pause, cancellationToken);
                continue;
            }

            busySince = null;
            if (step == SignalStep.LostRace && ++lostRaces >= SignalLostRaceLimit)
            {
                step = SignalStep.Store;
            }

            switch (step)
            {
                case SignalStep.Done:
                    return result;
                case SignalStep.Store:
                    current = signal.StoreRequest();
                    break;
                case SignalStep.Decide or SignalStep.LostRace when snapshot is not null && snapshot.WaitsFor(signal):
                    current = signal.WithProposal(await decide(snapshot, cancellationToken));
                    break;
                case SignalStep.LostRace:
                    current = signal;
                    break;
                case SignalStep.Decide:
                    current = signal.StoreRequest();
                    break;
                default:
                    throw new InvalidOperationException($"The signal step {step} has no handler.");
            }
        }
    }

    private static (SignalStep Step, WaitSnapshot? Snapshot) ClassifyDeliveredSignalStep(WaitInputResult result) =>
        result.Match<(SignalStep, WaitSnapshot?)>(
            applied: static _ => (SignalStep.Done, null),
            duplicate: static _ => (SignalStep.Done, null),
            decidedNotAdvanced: static _ => (SignalStep.Done, null),
            buffered: static _ => (SignalStep.Done, null),
            waitingForDecision: static fresh => (SignalStep.Decide, fresh),
            stale: static fresh => (SignalStep.LostRace, fresh),
            busy: static _ => (SignalStep.Busy, null),
            conflict: static _ => (SignalStep.Done, null),
            forbidden: static _ => (SignalStep.Done, null),
            notFound: static _ => (SignalStep.Done, null),
            superseded: static _ => (SignalStep.Done, null),
            terminal: static _ => (SignalStep.Done, null),
            expired: static _ => (SignalStep.Store, null),
            notDue: static _ => (SignalStep.Done, null),
            invalid: static _ => (SignalStep.Done, null));

    private async ValueTask<(WaitInput NextInput, long BusySince, TimeSpan NextPause)> AdvanceBusySignalRetryAsync(
        WaitInput originalSignal,
        WaitInput current,
        long? busySince,
        TimeSpan pause,
        CancellationToken cancellationToken)
    {
        long started = busySince ?? this.WaitClock.GetTimestamp();
        if (this.WaitClock.GetElapsedTime(started) >= SignalBusyStoreAfter)
        {
            return (originalSignal.StoreRequest(), started, pause);
        }

        await Task.Delay(pause, this.WaitClock, cancellationToken);
        TimeSpan nextPause = pause < TimeSpan.FromMilliseconds(8) ? pause * 2 : pause;
        return (current, started, nextPause);
    }

    /// <summary>
    /// Reads the snapshot of one run with <c>read_workflow_snapshots_v1</c>: one exchange, one statement and no row
    /// lock, so a held run does not delay it. A host decides from this snapshot with no transaction open.
    /// </summary>
    /// <param name="run">The run.</param>
    /// <param name="callerTransaction">The transaction of a caller that must see its own writes, or null.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The snapshot, or null when the run does not exist or its state did not fit the byte limit.</returns>
    internal async ValueTask<RunSnapshot?> ReadRunSnapshotAsync(RunKey run, NpgsqlTransaction? callerTransaction, CancellationToken cancellationToken) =>
        (await this.ReadRunSnapshotsAsync([run], callerTransaction, cancellationToken))[0];

    /// <summary>Reads the snapshots of several runs as <see cref="ReadRunSnapshotAsync"/> reads one: one exchange and one statement.</summary>
    /// <param name="runs">The runs. All of them share the byte limit of the result.</param>
    /// <param name="callerTransaction">The transaction of a caller that must see its own writes, or null.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>
    /// One entry for each run, in the order of <paramref name="runs"/>. It is null when the run does not exist or its state
    /// did not fit the byte limit. Such a run can fit when it is read alone.
    /// </returns>
    internal async ValueTask<RunSnapshot?[]> ReadRunSnapshotsAsync(
        IReadOnlyList<RunKey> runs, NpgsqlTransaction? callerTransaction, CancellationToken cancellationToken)
    {
        await using var connectionScope = callerTransaction is null
            ? await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken)
            : WorkflowConnectionScope.Borrow(
                callerTransaction.Connection ?? throw new InvalidOperationException("Caller transaction has no active connection."));

        int count = runs.Count;
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var wfNames = PooledUnnestColumn<string>.Rent(count);
        using var wfVers = PooledUnnestColumn<int>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        for (int index = 0; index < count; index++)
        {
            RunKey run = runs[index];
            tenants[index] = run.Tenant;
            wfNames[index] = run.WorkflowName;
            wfVers[index] = run.WorkflowVersion;
            scopes[index] = run.Scope;
        }

        await using var cmd = new NpgsqlCommand(ReadSnapshotsCallSql, connectionScope.Connection, callerTransaction);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .TextArray(null)
            .Int(WaitInputByteLimit);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var snapshots = new RunSnapshot?[count];
        var truncated = new bool[count];
        var children = new List<SettledChild>?[count];
        var arms = new List<SettledArm>?[count];
        var ledger = new List<LedgerFact>?[count];
        while (await reader.ReadAsync(cancellationToken))
        {
            AccumulateSnapshotRow(PgRowReader.Over(reader), snapshots, truncated, children, arms, ledger);
        }

        for (int index = 0; index < snapshots.Length; index++)
        {
            snapshots[index] = truncated[index] || snapshots[index] is not { } snapshot
                ? null
                : snapshot with { Children = children[index] ?? [], Arms = arms[index] ?? [], Ledger = ledger[index] ?? [] };
        }

        return snapshots;
    }

    private static void AccumulateSnapshotRow(
        PgRowReader row,
        RunSnapshot?[] snapshots,
        bool[] truncated,
        List<SettledChild>?[] children,
        List<SettledArm>?[] arms,
        List<LedgerFact>?[] ledger)
    {
        short kind = row.Int16(0);
        if (kind == SnapshotKindProgram)
        {
            return;
        }

        int at = row.Int32(1) - 1;
        if (row.Boolean(30) && kind != SnapshotKindLedger)
        {
            truncated[at] = true;
            return;
        }

        switch (kind)
        {
            case SnapshotKindChild:
                (children[at] ??= []).Add(ReadSnapshotChildRow(row));
                return;
            case SnapshotKindArm:
                (arms[at] ??= []).Add(ReadSnapshotArmRow(row));
                return;
            case SnapshotKindLedger:
                (ledger[at] ??= []).Add(ReadSnapshotLedgerRow(row));
                return;
            case SnapshotKindRun:
                snapshots[at] = ReadSnapshotRunRow(row);
                return;
            default:
                throw new InvalidOperationException($"read_workflow_snapshots_v1 returned the unknown row kind {kind}.");
        }
    }

    private static SettledChild ReadSnapshotChildRow(PgRowReader row) =>
        new(
            ChildCallId.From(row.Guid(17)),
            row.StringOrNull(21),
            row.StringOrNull(27),
            row.GuidOrNull(3),
            row.Int32OrNull(5),
            row.StringOrNull(13))
        {
            CanWin = row.IsNull(6) || string.Equals(row.String(6), "Eligible", StringComparison.Ordinal),
        };

    private static SettledArm ReadSnapshotArmRow(PgRowReader row) =>
        new(
            VisitId.From(row.Guid(17)),
            row.Int32(2),
            row.Guid(3),
            row.String(27),
            row.StringOrNull(13));

    private static LedgerFact ReadSnapshotLedgerRow(PgRowReader row)
    {
        string? fork = row.StringOrNull(22);
        return new LedgerFact(
            row.Guid(3),
            row.Int64(4),
            row.Int32OrNull(5) ?? 0,
            row.StringOrEmpty(7),
            row.StringOrEmpty(8),
            row.Guid(17),
            row.Guid(20),
            fork is null ? null : Guid.Parse(fork),
            row.Int32OrNull(2),
            row.DateTimeOffset(26),
            string.Equals(row.String(27), "RolledBack", StringComparison.Ordinal));
    }

    private static RunSnapshot ReadSnapshotRunRow(PgRowReader row)
    {
        short visitKind = row.Int16OrNull(16) ?? 0;
        (BufferedSignal? signal, WaitSavedDecisionFacts? saved) = ReadSnapshotPendingInput(row, visitKind);
        return new RunSnapshot(
            RunGeneration.From(row.Int64(4)),
            row.Int32(5),
            row.String(6),
            row.StringOrNull(7),
            row.StringOrNull(9),
            row.String(10),
            row.String(11),
            row.Int16(12),
            row.StringOrNull(13),
            row.StringOrNull(14),
            row.StringOrNull(15),
            visitKind,
            row.GuidOrNull(17),
            row.StringOrNull(18),
            row.DateTimeOffsetOrNull(19),
            row.GuidOrNull(20),
            row.StringOrNull(21),
            signal,
            saved,
            row.DateTimeOffset(29),
            row.DateTimeOffset(31));
    }

    private static (BufferedSignal? Signal, WaitSavedDecisionFacts? Saved) ReadSnapshotPendingInput(
        PgRowReader row,
        short visitKind)
    {
        if (row.StringOrNull(22) is not { } inputId)
        {
            return (null, null);
        }

        string? actor = row.StringOrNull(25);
        DateTimeOffset? inputAt = row.DateTimeOffsetOrNull(26);
        if (visitKind == WaitKindSignal)
        {
            var signal = new BufferedSignal(
                SignalDeliveryId.From(inputId),
                row.StringOrEmpty(23),
                row.StringOrNull(24) ?? "null",
                actor,
                inputAt ?? default);
            return (signal, null);
        }

        if (visitKind == WaitKindApproval && Guid.TryParse(inputId, out Guid decision) && decision != Guid.Empty)
        {
            return (null, new WaitSavedDecisionFacts(DecisionId.From(decision), actor, inputAt));
        }

        return (null, null);
    }

    private static WaitInputResult InvalidInput(string reason) =>
        new StoredWaitInputResult(WaitInputCode.Invalid, default, null, null, null, new WaitInvalid(reason));

    /// <summary>
    /// The SQLSTATE that <c>kernel_advance_waiting_v1</c> and <c>start_children_v1</c> raise when the pool of a carried
    /// successor refuses its intent, as the allocator refuses a reservation (task 4.1, DR-8). Nothing commits.
    /// </summary>
    internal const string CarrierRefusedSqlState = "BFK05";

    /// <summary>
    /// The result of an item whose carried successor the pool refused (another configuration, a pending ceiling or the same
    /// operation key). Nothing is written, as for a run that another session holds, so the result is <c>Busy</c>: the input
    /// stays, its wake row stays, and the host sends the item again later.
    /// </summary>
    private static WaitInputResult CarrierRefusedInput() =>
        new StoredWaitInputResult(WaitInputCode.Busy, default, null, null, null, null);

    private static bool IsItemFault(PostgresException exception) =>
        exception.SqlState.StartsWith("22", StringComparison.Ordinal) || exception.SqlState == "BFK02";

    private static WaitInputCode ReadCode(short code) =>
        Enum.IsDefined((WaitInputCode)code)
            ? (WaitInputCode)code
            : throw new InvalidOperationException($"The kernel function returned the unknown result code {code}.");

    /// <summary>
    /// Adds the two recovery epoch arguments of a kernel function call, and marks the first of them so that
    /// <see cref="FencedCall.BindEpochArguments"/> finds the pair wherever it stands in the call. Some functions take more
    /// arguments after the epoch, so the pair is not always last.
    /// </summary>
    private static void AddRecoveryEpoch(NpgsqlCommand cmd, RecoveryEpochClaim? epoch)
    {
        PgParamBuilder.For(cmd.Parameters).Text(epoch?.Installation);
        cmd.Parameters[cmd.Parameters.Count - 1].SourceColumn = RecoveryEpochArgumentTag;
        PgParamBuilder.For(cmd.Parameters).BigInt(epoch?.Epoch);
    }

    private static Guid RequireId(Guid value, string name) =>
        value == Guid.Empty ? throw new ArgumentException("An identity is not the empty id.", name) : value;

    private static VisitId RequireVisit(VisitId visit)
    {
        RequireId(visit.Value, nameof(visit));
        return visit;
    }

    private static string RequireText(string value, string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(value, name);
        return value.Contains('\0', StringComparison.Ordinal)
            ? throw new ArgumentException("An identity has no NUL character.", name)
            : value;
    }

    private static bool HasNul(string? text) => text is not null && text.Contains('\0', StringComparison.Ordinal);

    /// <summary>
    /// Tells if PostgreSQL can store the text as <c>jsonb</c>, as far as the host can know: the text is JSON, and it has
    /// no NUL character and no <c>\u0000</c> escape.
    /// </summary>
    private static bool IsStorableJson(string json)
    {
        if (HasNul(json))
        {
            return false;
        }

        for (int index = 0; index < json.Length - 1; index++)
        {
            if (json[index] != '\\')
            {
                continue;
            }

            if (json.AsSpan(index + 1).StartsWith("u0000", StringComparison.Ordinal))
            {
                return false;
            }

            index++;
        }

        try
        {
            using JsonDocument document = JsonDocument.Parse(json);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// Fails when the generation scope of this host does not follow from its service schema. The wait functions derive
    /// the scope of the generation row from the service schema: an empty schema has the prefixed scope.
    /// </summary>
    private void RequireMatchingGenerationScope()
    {
        if ((this.ServiceSchema.Length == 0) != this.PrefixGenerationScope)
        {
            throw new InvalidOperationException(
                "The wait functions take the prefixed generation scope for an empty service schema and the plain scope for a named one. This host uses the other form.");
        }
    }

    /// <summary>Tells the host that a wake can be due at the given time in the pool. It is a hint: the queue row is the durable wake.</summary>
    private void HintWake(string pool, DateTimeOffset? wakeAt)
    {
        if (wakeAt is not { } due)
        {
            return;
        }

        this.RecordTimedWaitParked();
        this.OnTimedWaitScheduled(pool, due);
    }

    private async ValueTask<WaitRegistrationResult> ReadSingleRegistrationAsync(
        NpgsqlDataReader reader,
        WaitTarget wait,
        string pool,
        CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("register_waits_batch_v1 returned no row.");
        }

        return this.ReadRegistrationRow(PgRowReader.Over(reader), wait, pool);
    }

    private async ValueTask ReadRegisterWaitsBatchAsync(
        NpgsqlDataReader reader,
        ReadOnlyMemory<WaitRegistration> inputs,
        Memory<WaitRegistrationResult> outputs,
        CancellationToken cancellationToken)
    {
        int received = 0;
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            WaitRegistration registration = inputs.Span[ord];
            outputs.Span[ord] = this.ReadRegistrationRow(row, registration.Wait, registration.Pool ?? this.DefaultPool);
            received++;
        }

        if (received != inputs.Length)
        {
            throw new InvalidOperationException($"register_waits_batch_v1 returned {received} rows for {inputs.Length} registrations.");
        }
    }

    private WaitRegistrationResult ReadRegistrationRow(PgRowReader row, WaitTarget wait, string pool)
    {
        WaitInputCode code = ReadCode(row.Int16(1));
        RunRevision? revision = row.Int32OrNull(2) is { } rev ? RunRevision.From(rev) : null;
        DateTimeOffset now = row.DateTimeOffsetOrNull(3) ?? default;
        var facts = new WaitInputFacts(null, revision, now, null, null);
        if (code != WaitInputCode.Applied)
        {
            return new StoredWaitRegistrationResult(
                code,
                facts,
                null,
                code == WaitInputCode.Invalid ? new WaitInvalid("The database could not read the registration.") : null);
        }

        DateTimeOffset? deadline = row.DateTimeOffsetOrNull(4);
        BufferedSignal? signal = row.StringOrNull(5) is { } signalId
            ? new BufferedSignal(
                SignalDeliveryId.From(signalId),
                wait.SignalName ?? string.Empty,
                row.String(7),
                row.StringOrNull(8),
                row.DateTimeOffset(9))
            : null;

        if (revision is not { } applied)
        {
            throw new InvalidOperationException("register_waits_batch_v1 applied a wait and returned no revision.");
        }

        this.HintWake(pool, signal is not null ? now : deadline);
        return new StoredWaitRegistrationResult(code, facts, new RegisteredWait(applied, now, deadline, signal), null);
    }

    private async Task ApplyChunkAsync(
        IReadOnlyList<WaitInput> inputs,
        List<int> chunk,
        WaitInputBatchOptions options,
        WaitInputResult?[] results,
        CancellationToken cancellationToken)
    {
        PostgresException fault;
        try
        {
            await this.CallApplyAsync(inputs, chunk, options, results, cancellationToken);
            return;
        }
        catch (PostgresException exception) when (IsItemFault(exception) || exception.SqlState == CarrierRefusedSqlState)
        {
            fault = exception;
        }

        if (chunk.Count == 1)
        {
            results[chunk[0]] = fault.SqlState == CarrierRefusedSqlState
                ? CarrierRefusedInput()
                : InvalidInput($"The database refused the item with SQLSTATE {fault.SqlState}.");
            return;
        }

        foreach (int index in chunk)
        {
            await this.ApplyIsolatedInputAsync(inputs, index, options, results, cancellationToken);
        }
    }

    private async Task ApplyIsolatedInputAsync(
        IReadOnlyList<WaitInput> inputs,
        int index,
        WaitInputBatchOptions options,
        WaitInputResult?[] results,
        CancellationToken cancellationToken)
    {
        try
        {
            await this.CallApplyAsync(inputs, [index], options, results, cancellationToken);
        }
        catch (PostgresException exception) when (exception.SqlState == CarrierRefusedSqlState)
        {
            results[index] = CarrierRefusedInput();
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            results[index] = InvalidInput($"The database refused the item with SQLSTATE {exception.SqlState}.");
        }
    }

    private async Task CallApplyAsync(
        IReadOnlyList<WaitInput> inputs,
        IReadOnlyList<int> chunk,
        WaitInputBatchOptions options,
        WaitInputResult?[] results,
        CancellationToken cancellationToken)
    {
        int count = chunk.Count;
        string pool = options.Pool ?? this.DefaultPool;
        using var ord = PooledUnnestColumn<int>.Rent(count);
        using var tenant = PooledUnnestColumn<string>.Rent(count);
        using var name = PooledUnnestColumn<string>.Rent(count);
        using var version = PooledUnnestColumn<int>.Rent(count);
        using var scope = PooledUnnestColumn<string>.Rent(count);
        using var expectedGeneration = PooledUnnestColumn<long?>.Rent(count);
        using var expectedRevision = PooledUnnestColumn<int?>.Rent(count);
        expectedRevision.Span.Clear();
        using var kind = PooledUnnestColumn<short>.Rent(count);
        using var visit = PooledUnnestColumn<Guid?>.Rent(count);
        using var inputId = PooledUnnestColumn<string?>.Rent(count);
        using var inputName = PooledUnnestColumn<string?>.Rent(count);
        using var inputSchema = PooledUnnestColumn<string?>.Rent(count);
        using var inputSha = PooledUnnestColumn<string?>.Rent(count);
        using var inputPayload = PooledUnnestColumn<string?>.Rent(count);
        using var actor = PooledUnnestColumn<string?>.Rent(count);
        using var adapterDigest = PooledUnnestColumn<string?>.Rent(count);
        using var store = PooledUnnestColumn<bool>.Rent(count);
        var grantOrd = new List<int>();
        var grant = new List<string>();
        using var nextStatus = PooledUnnestColumn<string?>.Rent(count);
        nextStatus.Span.Clear();
        using var nextNode = PooledUnnestColumn<string?>.Rent(count);
        nextNode.Span.Clear();
        using var nextEffectScope = PooledUnnestColumn<string?>.Rent(count);
        nextEffectScope.Span.Clear();
        using var state = PooledUnnestColumn<string?>.Rent(count);
        state.Span.Clear();
        using var loops = PooledUnnestColumn<string?>.Rent(count);
        loops.Span.Clear();
        using var staged = PooledUnnestColumn<string?>.Rent(count);
        staged.Span.Clear();
        using var waitKind = PooledUnnestColumn<short?>.Rent(count);
        waitKind.Span.Clear();
        using var waitId = PooledUnnestColumn<Guid?>.Rent(count);
        waitId.Span.Clear();
        using var waitName = PooledUnnestColumn<string?>.Rent(count);
        waitName.Span.Clear();
        using var waitSchema = PooledUnnestColumn<string?>.Rent(count);
        waitSchema.Span.Clear();
        using var waitGrant = PooledUnnestColumn<string?>.Rent(count);
        waitGrant.Span.Clear();
        using var waitPrompt = PooledUnnestColumn<string?>.Rent(count);
        waitPrompt.Span.Clear();
        using var waitDelay = PooledUnnestColumn<TimeSpan?>.Rent(count);
        waitDelay.Span.Clear();
        using var waitDeadline = PooledUnnestColumn<DateTimeOffset?>.Rent(count);
        waitDeadline.Span.Clear();
        using var wakeToken = PooledUnnestColumn<Guid?>.Rent(count);
        wakeToken.Span.Clear();
        using var nextInvocation = PooledUnnestColumn<Guid?>.Rent(count);
        nextInvocation.Span.Clear();
        using var nextWork = PooledUnnestColumn<Guid?>.Rent(count);
        nextWork.Span.Clear();
        using var nextLease = PooledUnnestColumn<Guid?>.Rent(count);
        nextLease.Span.Clear();
        using var reserved = PooledUnnestColumn<bool>.Rent(count);
        reserved.Span.Clear();
        using var nextPool = PooledUnnestColumn<string?>.Rent(count);
        nextPool.Span.Clear();
        using var nextCarrier = PooledUnnestColumn<string?>.Rent(count);
        nextCarrier.Span.Clear();
        using var expectedDeployment = PooledUnnestColumn<string?>.Rent(count);
        using var expectedGraphDigest = PooledUnnestColumn<string?>.Rent(count);
        bool anyCarrier = false;
        var sides = new KernelSideArrays();
        for (int position = 0; position < count; position++)
        {
            WaitInput input = inputs[chunk[position]];
            ord[position] = position;
            tenant[position] = input.Run.Tenant;
            name[position] = input.Run.WorkflowName;
            version[position] = input.Run.WorkflowVersion;
            scope[position] = input.Run.Scope;
            expectedGeneration[position] = input.ExpectedGeneration?.Value;
            kind[position] = input.Kind;
            visit[position] = input.Visit?.Value;
            inputId[position] = input.InputId;
            inputName[position] = input.InputName;
            inputSchema[position] = input.PayloadSchema;
            inputSha[position] = input.Fingerprint?.Hex;
            inputPayload[position] = input.PayloadJson;
            actor[position] = input.Actor;
            adapterDigest[position] = input.AdapterDigest;
            store[position] = input.Store;
            expectedDeployment[position] = input.ExpectedDeployment;
            expectedGraphDigest[position] = input.ExpectedGraphDigest;
            foreach (string held in input.Grants)
            {
                grantOrd.Add(position);
                grant.Add(held);
            }

            if (input.Proposal is not { } proposal)
            {
                continue;
            }

            WaitSuccessor successor = proposal.Successor;
            if (options.CallerTransaction is not null && successor.ReservedSlot is not null)
            {
                throw new InvalidOperationException(
                    "A call in a caller-owned transaction passes no reserved slot, so that it locks no pool row and no tenant count.");
            }

            expectedRevision[position] = proposal.ExpectedRevision.Value;
            nextStatus[position] = successor.Status;
            nextNode[position] = successor.Node;
            nextEffectScope[position] = successor.EffectScope;
            state[position] = proposal.StateJson;
            loops[position] = proposal.LoopsJson;
            staged[position] = successor.StagedJson;
            nextInvocation[position] = successor.Invocation?.Value;
            nextWork[position] = successor.ReservedSlot?.Work.Value;
            nextLease[position] = successor.ReservedSlot?.Lease.Value;
            reserved[position] = successor.ReservedSlot is not null;
            nextPool[position] = successor.Pool;
            nextCarrier[position] = successor.Carrier?.Json;
            anyCarrier |= successor.Carrier is not null;
            if (successor.Wait is { } wait)
            {
                waitKind[position] = wait.Kind;
                waitId[position] = wait.Visit.Value;
                waitName[position] = wait.SignalName;
                waitSchema[position] = wait.PayloadSchema;
                waitGrant[position] = wait.RequiredGrant;
                waitPrompt[position] = wait.Prompt;
                waitDelay[position] = wait.Deadline?.Delay;
                waitDeadline[position] = wait.Deadline?.Instant?.ToUniversalTime();
                wakeToken[position] = wait.WakeToken?.Value;
            }
            else if (!successor.QueueInKernel)
            {
                waitKind[position] = -1;
            }

            foreach (KernelSideRecord record in proposal.SideRecords)
            {
                sides.Add(position, record);
            }

            if (successor.Failure is { } failure)
            {
                sides.Add(position, KernelSideRecord.DecisionFailed(failure));
            }
        }

        using var grantOrdCol = PooledUnnestColumn<int>.CopyFrom(grantOrd);
        using var grantCol = PooledUnnestColumn<string>.CopyFrom(grant);
        using var heldDigestsCol = PooledUnnestColumn<string>.CopyFrom(options.HeldDigests);

        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand(ApplyWaitInputsCallSql);
        var p = PgParamBuilder.For(cmd.Parameters);
        p.Text(this.ServiceSchema)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ord)
            .Array(NpgsqlDbType.Text, tenant)
            .Array(NpgsqlDbType.Text, name)
            .Array(NpgsqlDbType.Integer, version)
            .Array(NpgsqlDbType.Text, scope)
            .Array(NpgsqlDbType.Bigint, expectedGeneration)
            .Array(NpgsqlDbType.Integer, expectedRevision)
            .Array(NpgsqlDbType.Smallint, kind)
            .Array(NpgsqlDbType.Uuid, visit)
            .Array(NpgsqlDbType.Text, inputId)
            .Array(NpgsqlDbType.Text, inputName)
            .Array(NpgsqlDbType.Text, inputSchema)
            .Array(NpgsqlDbType.Text, inputSha)
            .Array(NpgsqlDbType.Text, inputPayload)
            .Array(NpgsqlDbType.Text, actor)
            .Array(NpgsqlDbType.Text, adapterDigest)
            .Array(NpgsqlDbType.Boolean, store);
        AddOptionalUnnestColumn(cmd, NpgsqlDbType.Integer, grantOrdCol, grantOrdCol.Count > 0);
        AddOptionalUnnestColumn(cmd, NpgsqlDbType.Text, grantCol, grantCol.Count > 0);
        p.Array(NpgsqlDbType.Text, nextStatus)
            .Array(NpgsqlDbType.Text, nextNode)
            .Array(NpgsqlDbType.Text, nextEffectScope)
            .Array(NpgsqlDbType.Text, state)
            .Array(NpgsqlDbType.Text, loops)
            .Array(NpgsqlDbType.Text, staged)
            .Array(NpgsqlDbType.Smallint, waitKind)
            .Array(NpgsqlDbType.Uuid, waitId)
            .Array(NpgsqlDbType.Text, waitName)
            .Array(NpgsqlDbType.Text, waitSchema)
            .Array(NpgsqlDbType.Text, waitGrant)
            .Array(NpgsqlDbType.Text, waitPrompt)
            .Array(NpgsqlDbType.Interval, waitDelay)
            .Array(NpgsqlDbType.TimestampTz, waitDeadline)
            .Array(NpgsqlDbType.Uuid, wakeToken)
            .Array(NpgsqlDbType.Uuid, nextInvocation)
            .Array(NpgsqlDbType.Uuid, nextWork)
            .Array(NpgsqlDbType.Uuid, nextLease)
            .Array(NpgsqlDbType.Boolean, reserved)
            .Array(NpgsqlDbType.Text, nextPool)
            .Int(options.PendingLimits?.Pool ?? 0)
            .Int(options.PendingLimits?.PerTenant ?? 0)
            .Int(options.AllocationLimits?.Pool ?? 0)
            .Int(options.AllocationLimits?.PerTenant ?? 0)
            .Interval(this.StepLeaseDuration)
            .Text(this.VirtualPolicy)
            .Bool(true)
            .Bool(options.WaitForLock || (options.CallerTransaction is not null && !options.InternallyOwnedTransaction));
        AddOptionalUnnestColumn(cmd, NpgsqlDbType.Text, heldDigestsCol, heldDigestsCol.Count > 0);
        p.Int(options.ByteLimit);

        sides.AddTo(cmd, columns);
        AddRecoveryEpoch(cmd, options.RecoveryEpoch);
        AddOptionalUnnestColumn(cmd, NpgsqlDbType.Jsonb, nextCarrier, anyCarrier);
        p.Array(NpgsqlDbType.Text, expectedDeployment)
            .Array(NpgsqlDbType.Text, expectedGraphDigest);

        HashSet<string>? targetBuckets = null;
        if (this.IsBucketFencingActive)
        {
            targetBuckets = new HashSet<string>(count, StringComparer.Ordinal);
            for (int position = 0; position < count; position++)
            {
                targetBuckets.Add(this.BucketIdFor(tenant[position], scope[position]));
            }
        }

        StoredWaitInputResult?[] chunkResults = await this.CallAsync(
            cmd,
            options.CallerTransaction,
            (inputs, chunk, count),
            static (state, reader, token) => ReadApplyChunkResultsAsync(reader, state.inputs, state.chunk, state.count, token),
            cancellationToken,
            targetBuckets);

        for (int position = 0; position < count; position++)
        {
            StoredWaitInputResult result = chunkResults[position]
                ?? throw new InvalidOperationException($"apply_wait_inputs_v1 returned no result for the item {position}.");
            results[chunk[position]] = result;
            this.HintWake(inputs[chunk[position]].Proposal?.Successor.Pool ?? pool, result.WakeAt);
            if (result.QueuedDispatch)
            {
                this.RecordQueuedWaiterAdded();
            }
        }
    }

    private static void AddOptionalUnnestColumn<T>(
        NpgsqlCommand cmd,
        NpgsqlDbType elementDbType,
        PooledUnnestColumn<T> column,
        bool present)
    {
        if (present)
        {
            PgParamBuilder.For(cmd.Parameters).Array(elementDbType, column);
            return;
        }

        PgParamBuilder.For(cmd.Parameters).NullArray(elementDbType);
    }

    private static async ValueTask<StoredWaitInputResult?[]> ReadApplyChunkResultsAsync(
        NpgsqlDataReader reader,
        IReadOnlyList<WaitInput> inputs,
        IReadOnlyList<int> chunk,
        int count,
        CancellationToken token)
    {
        var read = new StoredWaitInputResult?[count];
        while (await reader.ReadAsync(token))
        {
            var row = PgRowReader.Over(reader);
            int position = row.Int32(0);
            if ((uint)position >= (uint)count || read[position] is not null)
            {
                throw new InvalidOperationException($"apply_wait_inputs_v1 returned the ordinal {position}, which is not one item of the call.");
            }

            read[position] = ReadResult(row, inputs[chunk[position]]);
        }

        return read;
    }

    private static StoredWaitInputResult ReadResult(PgRowReader row, WaitInput input)
    {
        WaitInputCode code = ReadCode(row.Int16(1));
        RunGeneration? generation = row.Int64OrNull(2) is { } gen ? RunGeneration.From(gen) : null;
        RunRevision? revision = row.Int32OrNull(3) is { } rev ? RunRevision.From(rev) : null;
        DateTimeOffset now = row.DateTimeOffset(4);
        VisitId? visit = row.GuidOrNull(17) is { } v ? VisitId.From(v) : null;
        DateTimeOffset? visitDeadline = row.DateTimeOffsetOrNull(18);
        WakeToken? visitWakeToken = row.GuidOrNull(19) is { } wt ? WakeToken.From(wt) : null;
        string? resultInputId = row.StringOrNull(20);
        string? resultInputName = row.StringOrNull(21);
        string? resultInputPayload = row.StringOrNull(22);
        string? resultInputActor = row.StringOrNull(23);
        DateTimeOffset? resultInputAt = row.DateTimeOffsetOrNull(24);
        var facts = new WaitInputFacts(generation, revision, now, visit, visitDeadline);
        BufferedSignal? signal = resultInputId is not null && resultInputPayload is not null && resultInputAt is { } recordedAt
            ? new BufferedSignal(SignalDeliveryId.From(resultInputId), resultInputName ?? string.Empty, resultInputPayload, resultInputActor, recordedAt)
            : null;

        WaitSnapshot? snapshot = ReadOptionalWaitSnapshot(
            row,
            generation,
            revision,
            now,
            visit,
            visitDeadline,
            visitWakeToken,
            signal);

        switch (code)
        {
            case WaitInputCode.Applied:
                return BuildAppliedWaitInputResult(row, input, code, facts, generation, revision, now, signal);
            case WaitInputCode.DecidedNotAdvanced:
                if (snapshot is null || resultInputName is null)
                {
                    throw new InvalidOperationException("apply_wait_inputs_v1 returned a saved decision with no outcome or no snapshot.");
                }

                DecisionId? decision = Guid.TryParse(resultInputId, out Guid decisionId) && decisionId != Guid.Empty ? DecisionId.From(decisionId) : null;
                return new StoredWaitInputResult(code, facts, null, snapshot, new WaitSavedDecision(decision, resultInputName, resultInputActor, resultInputAt, snapshot), null);
            case WaitInputCode.WaitingForDecision or WaitInputCode.Stale:
                return snapshot is null
                    ? throw new InvalidOperationException($"apply_wait_inputs_v1 returned {code} with no snapshot.")
                    : new StoredWaitInputResult(code, facts, null, snapshot, null, null);
            case WaitInputCode.Buffered:
                return new StoredWaitInputResult(code, facts, null, null, null, null) { WakeAt = input.Store ? now : null };
            case WaitInputCode.Invalid:
                return new StoredWaitInputResult(code, facts, null, null, null, new WaitInvalid("The database could not read the payload or the proposal of the item."));
            case WaitInputCode.Duplicate or WaitInputCode.Busy or WaitInputCode.Conflict or WaitInputCode.Forbidden or WaitInputCode.NotFound
                or WaitInputCode.Superseded or WaitInputCode.Terminal or WaitInputCode.Expired or WaitInputCode.NotDue:
                return new StoredWaitInputResult(code, facts, null, null, null, null);
            default:
                throw new InvalidOperationException($"The result code {code} has no reader.");
        }
    }

    private static WaitSnapshot? ReadOptionalWaitSnapshot(
        PgRowReader row,
        RunGeneration? generation,
        RunRevision? revision,
        DateTimeOffset now,
        VisitId? visit,
        DateTimeOffset? visitDeadline,
        WakeToken? visitWakeToken,
        BufferedSignal? signal)
    {
        if (row.StringOrNull(7) is not { } status)
        {
            return null;
        }

        if (generation is not { } snapshotGeneration || revision is not { } snapshotRevision)
        {
            throw new InvalidOperationException("apply_wait_inputs_v1 returned a snapshot with no generation or no revision.");
        }

        return new WaitSnapshot(
            snapshotGeneration,
            snapshotRevision,
            now,
            status,
            row.StringOrNull(8),
            row.StringOrNull(9),
            row.StringOrNull(10),
            row.StringOrNull(11),
            row.StringOrNull(12),
            row.StringOrNull(13),
            row.StringOrEmpty(14),
            row.StringOrEmpty(15),
            row.Int16OrNull(16) ?? 0,
            visit,
            visitDeadline,
            visitWakeToken,
            signal,
            row.BytesOrNull(25))
        {
            VisitOpenedAt = row.DateTimeOffsetOrNull(26),
        };
    }

    private static StoredWaitInputResult BuildAppliedWaitInputResult(
        PgRowReader row,
        WaitInput input,
        WaitInputCode code,
        WaitInputFacts facts,
        RunGeneration? generation,
        RunRevision? revision,
        DateTimeOffset now,
        BufferedSignal? signal)
    {
        if (generation is not { } appliedGeneration || revision is not { } appliedRevision)
        {
            throw new InvalidOperationException("apply_wait_inputs_v1 applied an item and returned no generation or no revision.");
        }

        WaitSuccessor? successor = input.Proposal?.Successor;
        GrantedStepLease? lease = null;
        if (row.Boolean(5))
        {
            if (successor?.ReservedSlot is not { } slot || row.DateTimeOffsetOrNull(6) is not { } leaseExpiresAt)
            {
                throw new InvalidOperationException("apply_wait_inputs_v1 granted a lease to an item that reserved no slot, or gave no expiry.");
            }

            lease = new GrantedStepLease(slot, now, leaseExpiresAt);
        }

        WaitTarget? next = successor?.Wait;
        DateTimeOffset? nextDeadline = next?.Deadline is { } due ? due.Instant ?? AddDelayClamped(now, due.Delay) : null;
        BufferedSignal? ready = next?.Kind == WaitKindSignal ? signal : null;
        return new StoredWaitInputResult(
            code,
            facts,
            new WaitApplied(appliedGeneration, appliedRevision, now, lease, next?.Visit, nextDeadline, ready),
            null,
            null,
            null)
        {
            WakeAt = ready is not null ? now : nextDeadline,
            QueuedDispatch = successor?.Invocation is not null && successor.Carrier is null && lease is null,
        };
    }

    /// <summary>The decision of a host for a run that waits for an input. It gets the fresh snapshot and returns the proposal.</summary>
    /// <param name="snapshot">The snapshot that the function returned.</param>
    /// <param name="cancellationToken">A token that cancels the decision.</param>
    /// <returns>The proposal for the revision of the snapshot.</returns>
    internal delegate ValueTask<WaitProposal> WaitDecision(WaitSnapshot snapshot, CancellationToken cancellationToken);

    /// <summary>The 15 result codes of the kernel functions that return <c>o_code</c>. The values are those of the store.</summary>
    [ClosedOutcome]
    internal enum WaitInputCode : short
    {
        /// <summary>The input and the successor are committed.</summary>
        Applied = 1,

        /// <summary>The input is recorded and the run left the visit.</summary>
        Duplicate = 2,

        /// <summary>A decision is saved and the run still waits.</summary>
        DecidedNotAdvanced = 3,

        /// <summary>The signal is stored.</summary>
        Buffered = 4,

        /// <summary>The run waits for this input, and nothing is stored.</summary>
        WaitingForDecision = 5,

        /// <summary>The run moved, or the lease ended.</summary>
        Stale = 6,

        /// <summary>Another session holds the run or the generation row.</summary>
        Busy = 7,

        /// <summary>The same identity came with other content.</summary>
        Conflict = 8,

        /// <summary>The actor has not the required grant.</summary>
        Forbidden = 9,

        /// <summary>The run or the visit does not exist.</summary>
        NotFound = 10,

        /// <summary>The generation moved.</summary>
        Superseded = 11,

        /// <summary>The run is in a final state.</summary>
        Terminal = 12,

        /// <summary>The deadline of the visit is at or before the clock sample.</summary>
        Expired = 13,

        /// <summary>The timer or the parent input is not ready.</summary>
        NotDue = 14,

        /// <summary>The payload or the proposal cannot be read.</summary>
        Invalid = 15,
    }

    /// <summary>
    /// Why the store refused the carrier intent of a successor. Each case writes nothing, as the admission of the allocator
    /// writes nothing when it refuses.
    /// </summary>
    internal enum CarrierRefusal
    {
        /// <summary>The target pool row is absent or configured with other limits, ordering or fairness than the intent.</summary>
        PoolMismatch,

        /// <summary>The pool, the tenant or the fairness key of the target has its pending ceiling.</summary>
        PendingOverloaded,

        /// <summary>An intent with the operation key of the successor exists already in the target pool.</summary>
        Conflict,
    }

    /// <summary>The outcome of an approval decision.</summary>
    [Bifrost.Conventions.ClosedOutcome]
    internal enum ApprovalOutcome
    {
        /// <summary>The actor approved.</summary>
        Approved,

        /// <summary>The actor rejected.</summary>
        Rejected,
    }

    /// <summary>The timer that a timer input fires.</summary>
    internal enum TimerInput
    {
        /// <summary>A sleep that is due.</summary>
        Sleep,

        /// <summary>The timeout of a signal wait.</summary>
        SignalTimeout,

        /// <summary>The timeout of an approval.</summary>
        ApprovalTimeout,
    }

    /// <summary>The final status of a run.</summary>
    internal enum RunEnd
    {
        /// <summary>The run completed.</summary>
        Completed,

        /// <summary>The run failed.</summary>
        Failed,

        /// <summary>The run was cancelled.</summary>
        Cancelled,
    }

    /// <summary>The kind of the input whose decision failed. The values are those of <c>workflow_decision_failure.input_kind</c>.</summary>
    internal enum DecisionInputKind : short
    {
        /// <summary>The result of a job.</summary>
        Job = 0,

        /// <summary>An approval decision.</summary>
        Approval = 1,

        /// <summary>A signal.</summary>
        Signal = 2,

        /// <summary>A timer.</summary>
        Timer = 3,

        /// <summary>A settled child.</summary>
        Child = 4,

        /// <summary>The settled arms of a fork.</summary>
        Arm = 5,

        /// <summary>No input: the plan of a run at the position that it rests at, for example a child at its first position.</summary>
        Position = 6,
    }

    private enum SignalStep
    {
        Done,
        Decide,
        LostRace,
        Busy,
        Store,
    }

    /// <summary>The key of one run: tenant, workflow name, workflow version and scope (U-13).</summary>
    internal readonly record struct RunKey
    {
        private RunKey(string tenant, string workflowName, int workflowVersion, string scope)
        {
            this.Tenant = tenant;
            this.WorkflowName = workflowName;
            this.WorkflowVersion = workflowVersion;
            this.Scope = scope;
        }

        /// <summary>Gets the tenant.</summary>
        internal string Tenant { get; }

        /// <summary>Gets the workflow name.</summary>
        internal string WorkflowName { get; }

        /// <summary>Gets the workflow version.</summary>
        internal int WorkflowVersion { get; }

        /// <summary>Gets the scope of the run.</summary>
        internal string Scope { get; }

        /// <summary>Makes a run key from stored or received values. It refuses an empty part.</summary>
        internal static RunKey From(string tenant, string workflowName, int workflowVersion, string scope)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(workflowVersion);
            return new(RequireText(tenant, nameof(tenant)), RequireText(workflowName, nameof(workflowName)), workflowVersion, RequireText(scope, nameof(scope)));
        }
    }

    /// <summary>The generation of a run. A control transition that ends the present authority makes a new one.</summary>
    internal readonly record struct RunGeneration
    {
        private RunGeneration(long value) => this.Value = value;

        /// <summary>Gets the number.</summary>
        internal long Value { get; }

        /// <summary>Makes a generation. It refuses a number below one.</summary>
        internal static RunGeneration From(long value)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            return new(value);
        }
    }

    /// <summary>The revision of a run. Each committed transition makes the next one.</summary>
    internal readonly record struct RunRevision
    {
        private RunRevision(int value) => this.Value = value;

        /// <summary>Gets the number.</summary>
        internal int Value { get; }

        /// <summary>Makes a revision. It refuses a number below one.</summary>
        internal static RunRevision From(int value)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            return new(value);
        }

        /// <summary>
        /// The revision of a run that its start seeded in the same transaction and that has no first checkpoint yet.
        /// Only a registration in the transaction of that start takes it.
        /// </summary>
        internal static RunRevision Seeded => new(0);
    }

    /// <summary>The work id of one dispatch of a run.</summary>
    internal readonly record struct WorkId
    {
        private WorkId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a work id. It refuses the empty id.</summary>
        internal static WorkId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The id of one lease: one interval in which one owner holds a step.</summary>
    internal readonly record struct LeaseId
    {
        private LeaseId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a lease id. It refuses the empty id.</summary>
        internal static LeaseId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The id of one visit: a timer, a signal cursor, an approval, a child wait or a join barrier.</summary>
    internal readonly record struct VisitId
    {
        private VisitId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a visit id. It refuses the empty id.</summary>
        internal static VisitId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The id of one logical invocation of a node.</summary>
    internal readonly record struct InvocationId
    {
        private InvocationId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes an invocation id. It refuses the empty id.</summary>
        internal static InvocationId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The wake token of a visit: the identity of its automatic timeout decision.</summary>
    internal readonly record struct WakeToken
    {
        private WakeToken(Guid value) => this.Value = value;

        /// <summary>Gets the token.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a wake token. It refuses the empty id.</summary>
        internal static WakeToken From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The id of one approval decision.</summary>
    internal readonly record struct DecisionId
    {
        private DecisionId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a decision id. It refuses the empty id.</summary>
        internal static DecisionId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The call id of one child of a parent run.</summary>
    internal readonly record struct ChildCallId
    {
        private ChildCallId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a child call id. It refuses the empty id.</summary>
        internal static ChildCallId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The delivery id of a signal. With the run and the signal name it is the identity of the signal (U-17).</summary>
    internal readonly record struct SignalDeliveryId
    {
        private SignalDeliveryId(string value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal string Value { get; }

        /// <summary>Makes a delivery id. It refuses an empty id.</summary>
        internal static SignalDeliveryId From(string value) => new(RequireText(value, nameof(value)));
    }

    /// <summary>
    /// The fingerprint of the payload of a signal. A signal is content-checked: the same identity with another
    /// fingerprint or another name is a conflict (U-17).
    /// </summary>
    internal readonly record struct SignalFingerprint
    {
        private SignalFingerprint(string hex) => this.Hex = hex;

        /// <summary>Gets the digest as text.</summary>
        internal string Hex { get; }

        /// <summary>Makes a fingerprint from the digest that the codec of the host computed. It refuses an empty digest.</summary>
        internal static SignalFingerprint From(string hex) => new(RequireText(hex, nameof(hex)));
    }

    /// <summary>The step lease that the caller holds or reserves: the work and the lease (U-10).</summary>
    /// <param name="Work">The work id of the dispatch.</param>
    /// <param name="Lease">The lease id.</param>
    internal readonly record struct StepLeaseClaim(WorkId Work, LeaseId Lease);

    /// <summary>
    /// The work id of an allocator intent row that carries a step: the physical carrier. It is a different type from
    /// <see cref="WorkId"/>, the dispatch of a run, so a step id in place of a carrier id does not compile.
    /// </summary>
    internal readonly record struct CarrierWorkId
    {
        private CarrierWorkId(Guid value) => this.Value = value;

        /// <summary>Gets the id.</summary>
        internal Guid Value { get; }

        /// <summary>Makes a carrier work id. It refuses the empty id.</summary>
        internal static CarrierWorkId From(Guid value) => new(RequireId(value, nameof(value)));
    }

    /// <summary>The carrier lease that the caller holds: the intent work and its lease (U-10).</summary>
    /// <param name="Work">The work id of the intent row.</param>
    /// <param name="Lease">The lease id of the intent row.</param>
    internal readonly record struct CarrierLeaseClaim(CarrierWorkId Work, LeaseId Lease);

    /// <summary>
    /// The expected claim of the source of a hand-off: a kernel lease on the run, or a carrier lease on an open allocator
    /// intent row. The set is closed: a caller handles each case through <see cref="Match{TResult}"/>.
    /// </summary>
    [ClosedOutcome]
    internal abstract class HandOffSource
    {
        private HandOffSource()
        {
        }

        /// <summary>Makes the claim of a step that holds a kernel lease.</summary>
        internal static HandOffSource Kernel(StepLeaseClaim claim) => new KernelSource(claim);

        /// <summary>Makes the claim of a step that holds a carrier lease.</summary>
        internal static HandOffSource Carrier(CarrierLeaseClaim claim) => new CarrierSource(claim);

        /// <summary>Calls the function of the case.</summary>
        internal abstract TResult Match<TResult>(Func<StepLeaseClaim, TResult> kernel, Func<CarrierLeaseClaim, TResult> carrier);

        private sealed class KernelSource(StepLeaseClaim claim) : HandOffSource
        {
            internal override TResult Match<TResult>(Func<StepLeaseClaim, TResult> kernel, Func<CarrierLeaseClaim, TResult> carrier) =>
                kernel(claim);
        }

        private sealed class CarrierSource(CarrierLeaseClaim claim) : HandOffSource
        {
            internal override TResult Match<TResult>(Func<StepLeaseClaim, TResult> kernel, Func<CarrierLeaseClaim, TResult> carrier) =>
                carrier(claim);
        }
    }

    /// <summary>The recovery epoch that the caller saw. A call commits nothing when the epoch moved.</summary>
    /// <param name="Installation">The installation that owns the epoch.</param>
    /// <param name="Epoch">The epoch that the caller saw.</param>
    internal readonly record struct RecoveryEpochClaim(string Installation, long Epoch);

    private static DateTimeOffset? AddDelayClamped(DateTimeOffset origin, TimeSpan? delay)
    {
        if (delay is not { } span)
        {
            return null;
        }

        return span >= DateTimeOffset.MaxValue - origin
            ? DateTimeOffset.MaxValue
            : origin + span;
    }

    /// <summary>
    /// The deadline of a wait: a duration that the function adds to its clock sample, or an instant that the state of
    /// the run recorded. The host never sends its current time (U-16).
    /// </summary>
    internal readonly record struct WaitDeadline
    {
        private static readonly TimeSpan MaxDelay = TimeSpan.FromDays(2_500_000);

        private WaitDeadline(TimeSpan? delay, DateTimeOffset? instant)
        {
            this.Delay = delay;
            this.Instant = instant;
        }

        /// <summary>Gets the duration, or null for an instant.</summary>
        internal TimeSpan? Delay { get; }

        /// <summary>Gets the recorded instant, or null for a duration.</summary>
        internal DateTimeOffset? Instant { get; }

        /// <summary>A deadline that is the clock sample of the function plus <paramref name="delay"/>.</summary>
        internal static WaitDeadline After(TimeSpan delay)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
            return new(delay > MaxDelay ? MaxDelay : delay, null);
        }

        /// <summary>A deadline that the state of the run recorded.</summary>
        internal static WaitDeadline At(DateTimeOffset recordedInstant) => new(null, recordedInstant);
    }

    /// <summary>The evidence of a decision that failed for a deterministic reason (DR-5). It commits with the move to review.</summary>
    /// <param name="InputKind">The kind of the input.</param>
    /// <param name="Reason">The reason, for example the limit that the program passed.</param>
    /// <param name="Node">The node at which the decision failed.</param>
    /// <param name="InputIdentity">The identity of the input, which stays stored.</param>
    /// <param name="EvidenceJson">More evidence as JSON, or null.</param>
    internal sealed record DecisionFailure(DecisionInputKind InputKind, string Reason, string Node, string InputIdentity, string? EvidenceJson = null)
    {
        /// <summary>The longest reason that a failure keeps. A longer message is cut at this length.</summary>
        internal const int ReasonLimit = 1024;

        /// <summary>
        /// Describes the exception of a decision as its evidence. The reason is the type and the message of the exception,
        /// cut at <see cref="ReasonLimit"/> characters and with no NUL character, so PostgreSQL can always store it.
        /// </summary>
        /// <param name="error">The exception that the decision raised.</param>
        /// <param name="inputKind">The kind of the input.</param>
        /// <param name="node">The node at which the decision failed.</param>
        /// <param name="inputIdentity">The identity of the input.</param>
        /// <param name="evidenceJson">More evidence as JSON, for example the result of a job, or null.</param>
        /// <returns>The evidence.</returns>
        internal static DecisionFailure Of(Exception error, DecisionInputKind inputKind, string node, string inputIdentity, string? evidenceJson = null)
        {
            ArgumentNullException.ThrowIfNull(error);
            return Of("DecisionFailed: " + error.GetType().Name + ": " + error.Message, inputKind, node, inputIdentity, evidenceJson);
        }

        /// <summary>Describes a decision that failed for a reason with no exception, with the same limits as the other form.</summary>
        /// <param name="reason">The reason.</param>
        /// <param name="inputKind">The kind of the input.</param>
        /// <param name="node">The node at which the decision failed.</param>
        /// <param name="inputIdentity">The identity of the input.</param>
        /// <param name="evidenceJson">More evidence as JSON, or null.</param>
        /// <returns>The evidence.</returns>
        internal static DecisionFailure Of(string reason, DecisionInputKind inputKind, string node, string inputIdentity, string? evidenceJson = null)
        {
            string clean = reason.Replace('\0', ' ');
            return new(
                inputKind,
                clean.Length > ReasonLimit ? clean[..ReasonLimit] : clean,
                node.Replace('\0', ' '),
                inputIdentity.Replace('\0', ' '),
                evidenceJson is { Length: > 0 } json && IsStorableJson(json) ? json : null);
        }
    }

    /// <summary>
    /// What the host does after a decision fails (DR-5). The set is closed: a case is made only by the factories of this
    /// type, and each consumer handles every case through <see cref="Match{T}"/>. Each case carries the evidence that
    /// commits with it.
    /// </summary>
    [ClosedOutcome]
    internal abstract class DecisionFailureOutcome
    {
        private DecisionFailureOutcome(DecisionFailure evidence)
        {
            ArgumentNullException.ThrowIfNull(evidence);
            this.Evidence = evidence;
        }

        /// <summary>Gets the evidence that commits with the outcome.</summary>
        internal DecisionFailure Evidence { get; }

        /// <summary>
        /// A limit, an overflow or a fault of the program. The input stays stored and is not consumed, the run goes to
        /// <c>ReviewRequired</c>, and its slot is released in the same commit.
        /// </summary>
        /// <param name="evidence">The evidence.</param>
        /// <returns>The outcome.</returns>
        internal static DecisionFailureOutcome Review(DecisionFailure evidence) => new ReviewCase(evidence);

        /// <summary>
        /// The result of a job does not fit its schema. The result is stored as evidence, the step has a final failed
        /// outcome, and the authored retry does not run.
        /// </summary>
        /// <param name="evidence">The evidence, with the result.</param>
        /// <returns>The outcome.</returns>
        internal static DecisionFailureOutcome InvalidResult(DecisionFailure evidence) => new InvalidResultCase(evidence);

        /// <summary>
        /// A fault before a run exists, for example in the projection of a schedule input. No run is written, and a
        /// schedule occurrence is settled as failed with the evidence as its reason.
        /// </summary>
        /// <param name="evidence">The evidence.</param>
        /// <returns>The outcome.</returns>
        internal static DecisionFailureOutcome NoRun(DecisionFailure evidence) => new NoRunCase(evidence);

        /// <summary>Selects the result for the case of this outcome. Each case is required.</summary>
        /// <typeparam name="T">The type of the result.</typeparam>
        /// <param name="review">The result for a move to review.</param>
        /// <param name="invalidResult">The result for a job result that does not fit.</param>
        /// <param name="noRun">The result for a fault before a run exists.</param>
        /// <returns>The result of the case.</returns>
        internal T Match<T>(Func<DecisionFailure, T> review, Func<DecisionFailure, T> invalidResult, Func<DecisionFailure, T> noRun)
        {
            ArgumentNullException.ThrowIfNull(review);
            ArgumentNullException.ThrowIfNull(invalidResult);
            ArgumentNullException.ThrowIfNull(noRun);
            return this.Select(review, invalidResult, noRun);
        }

        private protected abstract T Select<T>(Func<DecisionFailure, T> review, Func<DecisionFailure, T> invalidResult, Func<DecisionFailure, T> noRun);

        private sealed class ReviewCase(DecisionFailure evidence) : DecisionFailureOutcome(evidence)
        {
            private protected override T Select<T>(Func<DecisionFailure, T> review, Func<DecisionFailure, T> invalidResult, Func<DecisionFailure, T> noRun) =>
                review(this.Evidence);
        }

        private sealed class InvalidResultCase(DecisionFailure evidence) : DecisionFailureOutcome(evidence)
        {
            private protected override T Select<T>(Func<DecisionFailure, T> review, Func<DecisionFailure, T> invalidResult, Func<DecisionFailure, T> noRun) =>
                invalidResult(this.Evidence);
        }

        private sealed class NoRunCase(DecisionFailure evidence) : DecisionFailureOutcome(evidence)
        {
            private protected override T Select<T>(Func<DecisionFailure, T> review, Func<DecisionFailure, T> invalidResult, Func<DecisionFailure, T> noRun) =>
                noRun(this.Evidence);
        }
    }

    /// <summary>The wait that a run enters: a sleep, a signal wait, an approval, more children, or review.</summary>
    internal sealed class WaitTarget
    {
        private WaitTarget(short kind, VisitId visit)
        {
            RequireId(visit.Value, nameof(visit));
            this.Kind = kind;
            this.Visit = visit;
        }

        /// <summary>Gets the wait kind of the store.</summary>
        internal short Kind { get; }

        /// <summary>Gets the id of the new visit.</summary>
        internal VisitId Visit { get; }

        /// <summary>Gets the due time of a sleep, or the timeout of a signal wait or of an approval.</summary>
        internal WaitDeadline? Deadline { get; private init; }

        /// <summary>Gets the wake token of the timeout.</summary>
        internal WakeToken? WakeToken { get; private init; }

        /// <summary>Gets the signal name of a signal wait.</summary>
        internal string? SignalName { get; private init; }

        /// <summary>Gets the payload schema of a signal wait.</summary>
        internal string? PayloadSchema { get; private init; }

        /// <summary>Gets the grant that an approval requires.</summary>
        internal string? RequiredGrant { get; private init; }

        /// <summary>Gets the prompt of an approval.</summary>
        internal string? Prompt { get; private init; }

        /// <summary>Gets the evidence of a move to review.</summary>
        internal DecisionFailure? Failure { get; private init; }

        /// <summary>A sleep that is due at <paramref name="due"/>.</summary>
        internal static WaitTarget Sleep(VisitId visit, WaitDeadline due) => new(WaitKindSleep, visit) { Deadline = due };

        /// <summary>A wait for the signal <paramref name="signalName"/>.</summary>
        internal static WaitTarget Signal(VisitId visit, string signalName, WakeToken? wakeToken, string? payloadSchema = null, WaitDeadline? timeout = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(signalName);
            return new(WaitKindSignal, visit) { SignalName = signalName, PayloadSchema = payloadSchema, Deadline = timeout, WakeToken = wakeToken };
        }

        /// <summary>A wait for an approval decision.</summary>
        internal static WaitTarget Approval(VisitId visit, WakeToken? wakeToken, string? requiredGrant = null, string? prompt = null, WaitDeadline? timeout = null) =>
            new(WaitKindApproval, visit) { RequiredGrant = requiredGrant, Prompt = prompt, Deadline = timeout, WakeToken = wakeToken };

        /// <summary>A step that goes to review with the evidence of its failed decision. Only a registration takes it.</summary>
        internal static WaitTarget Review(VisitId review, DecisionFailure failure)
        {
            ArgumentNullException.ThrowIfNull(failure);
            return new(WaitKindReview, review) { Failure = failure };
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the wait, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.SignalName) || HasNul(this.PayloadSchema) || HasNul(this.RequiredGrant) || HasNul(this.Prompt))
            {
                return "The wait has text with the NUL character.";
            }

            return this.Failure is { } failure
                ? KernelSideRecord.DecisionFailed(failure).FindFault()
                : null;
        }
    }

    /// <summary>What a waiting run does after an input: it ends, it dispatches a node, it waits again, or it goes to review.</summary>
    internal sealed class WaitSuccessor
    {
        private WaitSuccessor(string status, string? node)
        {
            this.Status = status;
            this.Node = node;
        }

        /// <summary>Gets the next status of the run.</summary>
        internal string Status { get; }

        /// <summary>Gets the next node, or null for a final state.</summary>
        internal string? Node { get; }

        /// <summary>Gets the effect scope of the dispatch.</summary>
        internal string? EffectScope { get; private init; }

        /// <summary>Gets the staged dispatch as JSON.</summary>
        internal string? StagedJson { get; private init; }

        /// <summary>Gets the invocation of the dispatch.</summary>
        internal InvocationId? Invocation { get; private init; }

        /// <summary>Gets the pool of the dispatch, or null for the pool of the call.</summary>
        internal string? Pool { get; private init; }

        /// <summary>Gets the slot that the host reserved. With it and with room, the dispatch gets its lease in the same commit.</summary>
        internal StepLeaseClaim? ReservedSlot { get; private init; }

        /// <summary>
        /// Gets the allocator intent of the dispatch when its pool needs a carrier, or null (task 4.1, DR-8). The successor
        /// then gets the intent and its pending row in the commit, and never a queue row or a lease.
        /// </summary>
        internal CarrierIntent? Carrier { get; private init; }

        /// <summary>Gets the next wait.</summary>
        internal WaitTarget? Wait { get; private init; }

        /// <summary>Gets the evidence of a decision failure.</summary>
        internal DecisionFailure? Failure { get; private init; }

        /// <summary>Gets a value indicating whether an unadmitted dispatch queues in the kernel rather than waiting for external allocator admission.</summary>
        internal bool QueueInKernel { get; private init; } = true;

        /// <summary>
        /// The run ends. The status of a completed run is <c>Succeeded</c>, the word that both hosts write and read for a
        /// run. A failed or cancelled run has the name of its end.
        /// </summary>
        internal static WaitSuccessor Finish(RunEnd end) => new(end == RunEnd.Completed ? "Succeeded" : end.ToString(), null);

        /// <summary>
        /// A run of the server host that ends with success. The server host stores that status as <c>Succeeded</c>,
        /// and the embedded host stores it as <c>Completed</c>.
        /// </summary>
        /// <returns>The successor.</returns>
        internal static WaitSuccessor FinishSucceeded() => new("Succeeded", null);

        /// <summary>
        /// The run dispatches <paramref name="node"/>. With <paramref name="reservedSlot"/> and room in the pool of the
        /// call, the function grants the lease in the same commit. If not, it writes a queue row when <paramref name="queueInKernel"/> is true.
        /// </summary>
        internal static WaitSuccessor Dispatch(
            string node, InvocationId invocation, StepLeaseClaim? reservedSlot, string? effectScope = null, string? stagedJson = null, string? pool = null, bool queueInKernel = true)
        {
            ArgumentException.ThrowIfNullOrEmpty(node);
            RequireId(invocation.Value, nameof(invocation));
            if (reservedSlot is { } slot)
            {
                RequireId(slot.Work.Value, nameof(reservedSlot));
                RequireId(slot.Lease.Value, nameof(reservedSlot));
            }

            return new("Running", node) { Invocation = invocation, EffectScope = effectScope, StagedJson = stagedJson, Pool = pool, ReservedSlot = reservedSlot, QueueInKernel = queueInKernel };
        }

        /// <summary>
        /// The run dispatches <paramref name="node"/> in <paramref name="pool"/>, a pool that needs a carrier (task 4.1,
        /// DR-8). The commit writes the allocator intent <paramref name="carrier"/> of the dispatch and its pending row, and
        /// the allocator grants the carrier after the commit. No slot is reserved, so no lease is granted in the commit.
        /// </summary>
        internal static WaitSuccessor CarriedDispatch(
            string node, InvocationId invocation, string pool, CarrierIntent carrier, string? effectScope = null, string? stagedJson = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(node);
            ArgumentException.ThrowIfNullOrEmpty(pool);
            ArgumentNullException.ThrowIfNull(carrier);
            RequireId(invocation.Value, nameof(invocation));
            if (carrier.Request.InvocationId != invocation.Value || carrier.Request.Pool != pool)
            {
                throw new ArgumentException("The carrier of a dispatch is the intent of its invocation in its pool.", nameof(carrier));
            }

            return new("Running", node) { Invocation = invocation, EffectScope = effectScope, StagedJson = stagedJson, Pool = pool, Carrier = carrier };
        }

        /// <summary>
        /// The run leaves its wait and holds no node. Use it only in the transaction that also sends the composition
        /// command (<see cref="StartChildrenAsync"/>) from the next revision: the run then waits for its children in the
        /// same commit. The function writes no queue row for this successor.
        /// </summary>
        internal static WaitSuccessor PassToComposition() => new("Running", null);

        /// <summary>The run waits again at <paramref name="node"/>.</summary>
        internal static WaitSuccessor WaitAt(string node, WaitTarget wait, string? stagedJson = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(node);
            ArgumentNullException.ThrowIfNull(wait);
            return wait.Kind == WaitKindReview
                ? throw new ArgumentException("A waiting run goes to review with the review successor.", nameof(wait))
                : new("Waiting", node) { Wait = wait, StagedJson = stagedJson };
        }

        /// <summary>
        /// The decision failed for a deterministic reason. The run goes to review, and the input stays stored: a signal
        /// stays buffered and a decision stays saved (DR-5).
        /// </summary>
        internal static WaitSuccessor Review(DecisionFailure failure)
        {
            ArgumentNullException.ThrowIfNull(failure);
            return new("ReviewRequired", failure.Node) { Failure = failure };
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the successor, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.Node) || HasNul(this.EffectScope) || HasNul(this.StagedJson) || HasNul(this.Pool))
            {
                return "The successor has text with the NUL character.";
            }

            if (this.Wait?.FindFault() is { } waitFault)
            {
                return waitFault;
            }

            return this.Failure is { } failure
                ? KernelSideRecord.DecisionFailed(failure).FindFault()
                : null;
        }
    }

    /// <summary>The decision of the host for one input: the revision that it read, the successor and the new checkpoint.</summary>
    /// <param name="ExpectedRevision">The revision of the snapshot from which the host decided.</param>
    /// <param name="Successor">What the run does next.</param>
    /// <param name="StateJson">The state of the new checkpoint.</param>
    internal sealed record WaitProposal(RunRevision ExpectedRevision, WaitSuccessor Successor, string StateJson)
    {
        /// <summary>Gets the loop counters of the new checkpoint.</summary>
        internal string LoopsJson { get; init; } = "{}";

        /// <summary>Gets the rows that commit with the transition.</summary>
        internal IReadOnlyList<KernelSideRecord> SideRecords { get; init; } = [];

        /// <summary>Returns the reason for which PostgreSQL cannot store the proposal, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.StateJson) || HasNul(this.LoopsJson))
            {
                return "The proposal has text with the NUL character.";
            }

            foreach (KernelSideRecord record in this.SideRecords)
            {
                if (record.FindFault() is { } fault)
                {
                    return fault;
                }
            }

            return this.Successor.FindFault();
        }
    }

    /// <summary>One input for a waiting run: an approval decision, a signal, a timer, a parent wake, or the discard of a buffered signal.</summary>
    internal sealed class WaitInput
    {
        private WaitInput(short kind, RunKey run)
        {
            this.Kind = kind;
            this.Run = run.Tenant is null ? throw new ArgumentException("The run key has no value.", nameof(run)) : run;
        }

        private WaitInput(WaitInput source, WaitProposal? proposal, bool store)
        {
            this.Kind = source.Kind;
            this.Run = source.Run;
            this.ExpectedGeneration = source.ExpectedGeneration;
            this.Visit = source.Visit;
            this.InputId = source.InputId;
            this.InputName = source.InputName;
            this.PayloadSchema = source.PayloadSchema;
            this.Fingerprint = source.Fingerprint;
            this.PayloadJson = source.PayloadJson;
            this.Actor = source.Actor;
            this.AdapterDigest = source.AdapterDigest;
            this.ExpectedDeployment = source.ExpectedDeployment;
            this.ExpectedGraphDigest = source.ExpectedGraphDigest;
            this.Grants = source.Grants;
            this.Proposal = proposal;
            this.Store = store;
        }

        /// <summary>Gets the input kind of the store.</summary>
        internal short Kind { get; }

        /// <summary>Gets the run.</summary>
        internal RunKey Run { get; }

        /// <summary>Gets the generation that the caller expects, or null.</summary>
        internal RunGeneration? ExpectedGeneration { get; private init; }

        /// <summary>Gets the visit of the input.</summary>
        internal VisitId? Visit { get; private init; }

        /// <summary>Gets the identity of the input as the store reads it.</summary>
        internal string? InputId { get; private init; }

        /// <summary>Gets the name of the input as the store reads it.</summary>
        internal string? InputName { get; private init; }

        /// <summary>Gets the payload schema of a signal.</summary>
        internal string? PayloadSchema { get; private init; }

        /// <summary>Gets the fingerprint of a signal.</summary>
        internal SignalFingerprint? Fingerprint { get; private init; }

        /// <summary>Gets the payload of a signal as JSON.</summary>
        internal string? PayloadJson { get; private init; }

        /// <summary>Gets the actor of a decision or of a signal.</summary>
        internal string? Actor { get; private init; }

        /// <summary>Gets the digest of the adapter that the host applied to the payload.</summary>
        internal string? AdapterDigest { get; private init; }

        /// <summary>Gets the deployment or activation pin that the caller expects on the stored run, or null.</summary>
        internal string? ExpectedDeployment { get; private init; }

        /// <summary>Gets the graph digest that the caller expects on the stored run, or null.</summary>
        internal string? ExpectedGraphDigest { get; private init; }

        /// <summary>Gets the grants of the actor of an approval decision.</summary>
        internal IReadOnlyList<string> Grants { get; private init; } = [];

        /// <summary>Gets the decision of the host, or null for an input with no proposal.</summary>
        internal WaitProposal? Proposal { get; }

        /// <summary>Gets a value indicating whether the proposal ends the run and settles it on its parent.</summary>
        internal bool SettlesOnParent => this.Proposal?.SideRecords.Any(static record => record.IsSettlement) ?? false;

        /// <summary>Gets a value indicating whether the function stores the signal with its wake and decides nothing.</summary>
        internal bool Store { get; }

        /// <summary>Gets the number of payload and state bytes, as the byte limit of the function counts them.</summary>
        internal long ByteCount =>
            (this.PayloadJson is null ? 0 : Encoding.UTF8.GetByteCount(this.PayloadJson))
            + (this.Proposal is null ? 0 : Encoding.UTF8.GetByteCount(this.Proposal.StateJson));

        /// <summary>
        /// An approval decision. It is identified by its visit and its decision id, and another outcome for a decided
        /// approval is a conflict. A call that applies a saved decision names the saved decision id and the saved outcome.
        /// </summary>
        internal static WaitInput Approval(
            RunKey run,
            VisitId visit,
            DecisionId decision,
            ApprovalOutcome outcome,
            string? actor,
            RunGeneration? expectedGeneration,
            IReadOnlyList<string>? grants = null,
            WaitProposal? proposal = null) =>
            new(new WaitInput(WaitInputKindApproval, run)
            {
                Visit = RequireVisit(visit),
                InputId = RequireId(decision.Value, nameof(decision)).ToString("D"),
                InputName = outcome.ToString(),
                Actor = actor,
                Grants = grants ?? [],
                ExpectedGeneration = expectedGeneration,
            },
            proposal,
            false);

        /// <summary>
        /// A signal. Its identity is the run, the name and the delivery id, and it is content-checked by its fingerprint
        /// (U-17). Send it first with no proposal, because the host does not know if the run waits.
        /// </summary>
        internal static WaitInput Signal(
            RunKey run,
            SignalDeliveryId delivery,
            string signalName,
            string payloadJson,
            SignalFingerprint fingerprint,
            RunGeneration? expectedGeneration,
            string? payloadSchema = null,
            string? actor = null,
            string? adapterDigest = null,
            string? expectedDeployment = null,
            string? expectedGraphDigest = null)
        {
            ArgumentException.ThrowIfNullOrEmpty(signalName);
            ArgumentNullException.ThrowIfNull(payloadJson);
            RequireText(fingerprint.Hex, nameof(fingerprint));
            return new(WaitInputKindSignal, run)
            {
                InputId = RequireText(delivery.Value, nameof(delivery)),
                InputName = signalName,
                PayloadJson = payloadJson,
                Fingerprint = fingerprint,
                PayloadSchema = payloadSchema,
                Actor = actor,
                AdapterDigest = adapterDigest,
                ExpectedGeneration = expectedGeneration,
                ExpectedDeployment = expectedDeployment,
                ExpectedGraphDigest = expectedGraphDigest,
            };
        }

        /// <summary>A timer that is due: a sleep, or the timeout of a signal wait or of an approval.</summary>
        internal static WaitInput Timer(RunKey run, TimerInput timer, VisitId visit, WakeToken? wakeToken, WaitProposal? proposal = null) =>
            new(new WaitInput(WaitInputKindTimer, run)
            {
                Visit = RequireVisit(visit),
                InputId = wakeToken?.Value.ToString("D"),
                InputName = timer.ToString(),
            },
            proposal,
            false);

        /// <summary>The wake of a parent by a settled child. With <paramref name="call"/> it consumes that child only.</summary>
        internal static WaitInput ChildWake(RunKey run, VisitId wait, ChildCallId? call, WaitProposal? proposal = null) =>
            new(new WaitInput(WaitInputKindParentWake, run)
            {
                Visit = RequireVisit(wait),
                InputId = call?.Value.ToString("D"),
                InputName = "Child",
            },
            proposal,
            false);

        /// <summary>The wake of a parent by a join barrier that has no arm left.</summary>
        internal static WaitInput JoinWake(RunKey run, VisitId barrier, WaitProposal? proposal = null) =>
            new(new WaitInput(WaitInputKindParentWake, run) { Visit = RequireVisit(barrier), InputName = "Join" }, proposal, false);

        /// <summary>Discards a buffered signal that fits neither the schema of the run nor an adapter. The signal keeps its row as the receipt.</summary>
        internal static WaitInput DiscardSignal(RunKey run, SignalDeliveryId delivery) =>
            new(WaitInputKindDiscardSignal, run) { InputId = RequireText(delivery.Value, nameof(delivery)) };

        /// <summary>Returns this input with the decision of the host.</summary>
        internal WaitInput WithProposal(WaitProposal proposal)
        {
            ArgumentNullException.ThrowIfNull(proposal);
            return this.Kind == WaitInputKindDiscardSignal
                ? throw new InvalidOperationException("A discard takes no proposal.")
                : new(this, proposal, false);
        }

        /// <summary>Returns this signal as a request to store it with its wake, with no decision.</summary>
        internal WaitInput StoreRequest() =>
            this.Kind == WaitInputKindSignal
                ? new(this, null, true)
                : throw new InvalidOperationException("Only a signal can be stored.");

        /// <summary>Returns the reason for which the kernel does not send the input, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.InputId) || HasNul(this.InputName) || HasNul(this.PayloadSchema) || HasNul(this.PayloadJson)
                || HasNul(this.Actor) || HasNul(this.AdapterDigest))
            {
                return "The input has text with the NUL character.";
            }

            foreach (string held in this.Grants)
            {
                if (held is null || HasNul(held))
                {
                    return "A grant is null or has the NUL character.";
                }
            }

            return this.Proposal?.FindFault();
        }
    }

    /// <summary>The command of <see cref="RegisterWaitAsync"/>: the run, the expected claim, the wait and the new checkpoint.</summary>
    internal sealed record WaitRegistration
    {
        /// <summary>Gets the run.</summary>
        internal required RunKey Run { get; init; }

        /// <summary>Gets the generation that the caller expects.</summary>
        internal required RunGeneration Generation { get; init; }

        /// <summary>Gets the revision that the caller expects.</summary>
        internal required RunRevision Revision { get; init; }

        /// <summary>Gets the step lease that the caller holds, or null for a run that holds no lease.</summary>
        internal StepLeaseClaim? Claim { get; init; }

        /// <summary>
        /// Gets the carrier lease that the caller holds for a carried step, or null (task 4.1, DR-8). With it, the claim is
        /// the open allocator intent of the generation scope with that work and lease, and the run holds no kernel lease;
        /// the commit completes that intent. It excludes <see cref="Claim"/>.
        /// </summary>
        internal CarrierLeaseClaim? CarrierClaim { get; init; }

        /// <summary>Gets the lapsed carrier invocation settled atomically with this wait registration, or null.</summary>
        internal InvocationId? LapsedCarrier { get; init; }

        /// <summary>Gets the wait.</summary>
        internal required WaitTarget Wait { get; init; }

        /// <summary>Gets the node at which the run waits.</summary>
        internal required string Node { get; init; }

        /// <summary>Gets the state of the new checkpoint.</summary>
        internal required string StateJson { get; init; }

        /// <summary>Gets the loop counters of the new checkpoint.</summary>
        internal string LoopsJson { get; init; } = "{}";

        /// <summary>Gets the staged dispatch as JSON, or null.</summary>
        internal string? StagedJson { get; init; }

        /// <summary>Gets the pool of the queue row, or null for the pool of this kernel.</summary>
        internal string? Pool { get; init; }

        /// <summary>Gets a value indicating whether the call waits for a locked row. If not, a locked row gives <c>Busy</c>.</summary>
        internal bool WaitForLock { get; init; } = true;

        /// <summary>Gets the rows that commit with the transition.</summary>
        internal IReadOnlyList<KernelSideRecord> SideRecords { get; init; } = [];

        /// <summary>Gets the recovery epoch that the caller saw, or null.</summary>
        internal RecoveryEpochClaim? RecoveryEpoch { get; init; }

        /// <summary>
        /// Gets the transaction of a caller that owns the commit, or null for a call that is its own transaction. The call
        /// then runs inside a savepoint of that transaction, and its locks last until the caller commits.
        /// </summary>
        internal NpgsqlTransaction? CallerTransaction { get; init; }

        /// <summary>Fails for a command that no caller can mean: a default identity or a wait that a registration does not take.</summary>
        internal void Validate()
        {
            ArgumentNullException.ThrowIfNull(this.Wait);
            ArgumentException.ThrowIfNullOrEmpty(this.Node);
            ArgumentNullException.ThrowIfNull(this.StateJson);
            if (this.Run.Tenant is null || this.Generation.Value < 1 || this.Revision.Value < 0)
            {
                throw new ArgumentException("A registration needs a run key, a generation and a revision.");
            }

            if (this.Revision.Value == 0 && (this.CallerTransaction is null || this.Claim is not null || this.CarrierClaim is not null || this.LapsedCarrier is not null))
            {
                throw new ArgumentException("Only the transaction that seeded a run registers its first wait, and it holds no lease.");
            }

            if (this.LapsedCarrier is { } lapsed)
            {
                if (this.Claim is not null || this.CarrierClaim is not null)
                {
                    throw new ArgumentException("A lapsed carrier holds no active lease claim.");
                }

                RequireId(lapsed.Value, nameof(this.LapsedCarrier));
            }

            if (this.CarrierClaim is { } carrier)
            {
                if (this.Claim is not null)
                {
                    throw new ArgumentException("A step holds a kernel lease or a carrier lease, not both.");
                }

                RequireId(carrier.Work.Value, nameof(this.CarrierClaim));
                RequireId(carrier.Lease.Value, nameof(this.CarrierClaim));
            }

            if (this.Claim is { } claim)
            {
                RequireId(claim.Work.Value, nameof(this.Claim));
                RequireId(claim.Lease.Value, nameof(this.Claim));
            }

            if (this.Wait.Kind == WaitKindSleep && this.Wait.Deadline is null)
            {
                throw new ArgumentException("A sleep needs its due time.");
            }
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the registration, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.Node) || HasNul(this.StateJson) || HasNul(this.LoopsJson) || HasNul(this.StagedJson) || HasNul(this.Pool))
            {
                return "The registration has text with the NUL character.";
            }

            foreach (KernelSideRecord record in this.SideRecords)
            {
                if (record.FindFault() is { } fault)
                {
                    return fault;
                }
            }

            return this.Wait.FindFault();
        }
    }

    /// <summary>The pool, the limits and the mode of one call of <see cref="ApplyWaitInputsAsync"/>.</summary>
    internal sealed record WaitInputBatchOptions
    {
        /// <summary>Gets the pool of the call, or null for the pool of this kernel. A reserved slot is in this pool.</summary>
        internal string? Pool { get; init; }

        /// <summary>Gets the pending limits of the pool. A call with a reserved slot needs them.</summary>
        internal WorkflowPendingLimits? PendingLimits { get; init; }

        /// <summary>Gets the active limits of the pool. A call with a reserved slot needs them.</summary>
        internal AllocationLimits? AllocationLimits { get; init; }

        /// <summary>
        /// Gets a value indicating whether the call waits for a locked run. The default is false: a locked run or
        /// generation row gives <c>Busy</c> for that item only. Wait only in a call that no other tenant shares.
        /// </summary>
        internal bool WaitForLock { get; init; }

        /// <summary>Gets the digests of the programs that the host holds. A snapshot brings the bytes of another program.</summary>
        internal IReadOnlyList<string> HeldDigests { get; init; } = [];

        /// <summary>Gets the limit of the payload and state bytes of one call.</summary>
        internal int ByteLimit { get; init; } = WaitInputByteLimit;

        /// <summary>Gets the recovery epoch that the caller saw, or null.</summary>
        internal RecoveryEpochClaim? RecoveryEpoch { get; init; }

        /// <summary>
        /// Gets the transaction of a caller that owns the commit, or null for a call that is its own transaction. The call
        /// then runs inside a savepoint of that transaction, and its locks last until the caller commits.
        /// </summary>
        internal NpgsqlTransaction? CallerTransaction { get; init; }

        /// <summary>Gets a value indicating whether <see cref="CallerTransaction"/> was opened internally by the kernel wait host rather than by an external caller.</summary>
        internal bool InternallyOwnedTransaction { get; init; }
    }

    /// <summary>The facts that each result carries: the generation and the revision of the run after the call, the clock sample and the visit.</summary>
    /// <param name="Generation">The generation of the run, or null when the function did not read the run.</param>
    /// <param name="Revision">The revision of the run, or null when the function did not read the run.</param>
    /// <param name="Now">The clock sample of the function.</param>
    /// <param name="Visit">The visit of the input, or null.</param>
    /// <param name="VisitDeadline">The deadline of that visit, or null.</param>
    internal readonly record struct WaitInputFacts(RunGeneration? Generation, RunRevision? Revision, DateTimeOffset Now, VisitId? Visit, DateTimeOffset? VisitDeadline);

    /// <summary>A signal that waits for the run, with the content that the host needs to decide.</summary>
    /// <param name="Delivery">The delivery id.</param>
    /// <param name="Name">The signal name.</param>
    /// <param name="PayloadJson">The payload.</param>
    /// <param name="Actor">The actor, or null.</param>
    /// <param name="RecordedAt">The time at which the store recorded the signal.</param>
    internal sealed record BufferedSignal(SignalDeliveryId Delivery, string Name, string PayloadJson, string? Actor, DateTimeOffset RecordedAt);

    /// <summary>A lease that the function granted in the commit of the transition.</summary>
    /// <param name="Claim">The work and the lease that the host reserved.</param>
    /// <param name="TakenAt">The clock sample at which the lease starts.</param>
    /// <param name="ExpiresAt">The instant at which the lease ends.</param>
    internal sealed record GrantedStepLease(StepLeaseClaim Claim, DateTimeOffset TakenAt, DateTimeOffset ExpiresAt);

    /// <summary>The data of an applied input.</summary>
    /// <param name="Generation">The generation of the run.</param>
    /// <param name="Revision">The revision of the run after the transition.</param>
    /// <param name="Now">The clock sample of the function.</param>
    /// <param name="Lease">The lease of the successor, or null when the function granted none.</param>
    /// <param name="NextVisit">The visit of the next wait, or null.</param>
    /// <param name="NextDeadline">The deadline of the next wait, or null.</param>
    /// <param name="BufferedSignal">
    /// The oldest eligible buffered signal of a next signal wait, or null. The host holds the new state, so it decides and
    /// applies this signal with no read.
    /// </param>
    internal sealed record WaitApplied(
        RunGeneration Generation,
        RunRevision Revision,
        DateTimeOffset Now,
        GrantedStepLease? Lease,
        VisitId? NextVisit,
        DateTimeOffset? NextDeadline,
        BufferedSignal? BufferedSignal);

    /// <summary>The data of a registered wait.</summary>
    /// <param name="Revision">The revision of the run after the registration.</param>
    /// <param name="Now">The clock sample of the function.</param>
    /// <param name="Deadline">The deadline of the visit, or null.</param>
    /// <param name="BufferedSignal">The oldest eligible buffered signal of a signal wait, or null.</param>
    internal sealed record RegisteredWait(RunRevision Revision, DateTimeOffset Now, DateTimeOffset? Deadline, BufferedSignal? BufferedSignal);

    /// <summary>The snapshot of a run that a result carries, so the host decides with no read.</summary>
    /// <param name="Generation">The generation of the run.</param>
    /// <param name="Revision">The revision of the run.</param>
    /// <param name="Now">The clock sample of the function.</param>
    /// <param name="Status">The status of the run.</param>
    /// <param name="Node">The current node.</param>
    /// <param name="EffectScope">The current effect scope.</param>
    /// <param name="StateJson">The state of the newest checkpoint.</param>
    /// <param name="LoopsJson">The loop counters of the newest checkpoint.</param>
    /// <param name="StagedJson">The staged dispatch.</param>
    /// <param name="OriginJson">The origin of the run.</param>
    /// <param name="DeploymentId">The pinned deployment.</param>
    /// <param name="GraphDigest">The pinned program digest.</param>
    /// <param name="Format">The format of the pinned program.</param>
    /// <param name="Visit">The visit of the input, or null when the run does not wait for it.</param>
    /// <param name="VisitDeadline">The deadline of that visit.</param>
    /// <param name="VisitWakeToken">The wake token of that visit.</param>
    /// <param name="NextSignal">The oldest eligible buffered signal of that visit, or null.</param>
    /// <param name="Program">The bytes of the pinned program when the host does not hold its digest, or null.</param>
    internal sealed record WaitSnapshot(
        RunGeneration Generation,
        RunRevision Revision,
        DateTimeOffset Now,
        string Status,
        string? Node,
        string? EffectScope,
        string? StateJson,
        string? LoopsJson,
        string? StagedJson,
        string? OriginJson,
        string DeploymentId,
        string GraphDigest,
        short Format,
        VisitId? Visit,
        DateTimeOffset? VisitDeadline,
        WakeToken? VisitWakeToken,
        BufferedSignal? NextSignal,
        byte[]? Program)
    {
        /// <summary>Gets the time at which the signal visit of the snapshot opened, or null when the snapshot has no signal visit.</summary>
        internal DateTimeOffset? VisitOpenedAt { get; init; }

        /// <summary>
        /// Tells if the run waits for <paramref name="signal"/> and this signal is the next one: the run has a pending
        /// visit, and no older eligible signal is buffered.
        /// </summary>
        internal bool WaitsFor(WaitInput signal) =>
            this.Status == "Waiting" && this.Visit is not null && (this.NextSignal is null || this.NextSignal.Delivery.Value == signal.InputId);
    }

    /// <summary>The decision that is saved on the approval of a snapshot.</summary>
    /// <param name="Decision">The saved decision id.</param>
    /// <param name="Actor">The actor of the saved decision.</param>
    /// <param name="DecidedAt">The time of the saved decision.</param>
    internal sealed record WaitSavedDecisionFacts(DecisionId Decision, string? Actor, DateTimeOffset? DecidedAt);

    /// <summary>
    /// The committed position of one run as <c>read_workflow_snapshots_v1</c> returns it: the run, its newest checkpoint,
    /// its visit, and the next eligible signal or the saved decision of that visit.
    /// </summary>
    /// <param name="Generation">The generation of the run.</param>
    /// <param name="Revision">The revision of the run. A run that its start seeded has revision 0.</param>
    /// <param name="Status">The status of the run.</param>
    /// <param name="Node">The node of the run, or null for a run with no next node.</param>
    /// <param name="OriginJson">The origin of the run as JSON.</param>
    /// <param name="DeploymentId">The activation that the run pins.</param>
    /// <param name="GraphDigest">The program that the run pins.</param>
    /// <param name="Format">The format of the pinned program.</param>
    /// <param name="StateJson">The state of the newest checkpoint.</param>
    /// <param name="LoopsJson">The loop counters of the newest checkpoint.</param>
    /// <param name="StagedJson">The staged dispatch of the run.</param>
    /// <param name="VisitKind">The wait kind of the visit (2, 4, 5, 7 or 8), or 0 for a run with no visit.</param>
    /// <param name="Visit">The id of the visit.</param>
    /// <param name="VisitStatus">The status of the visit.</param>
    /// <param name="VisitDeadline">The deadline of the visit.</param>
    /// <param name="VisitWakeToken">The wake token of the deadline.</param>
    /// <param name="VisitName">The signal name, the required grant, the join node or the parent node of the visit.</param>
    /// <param name="NextSignal">The oldest eligible buffered signal of a signal wait.</param>
    /// <param name="SavedDecision">The saved decision of an approval.</param>
    /// <param name="Now">The database time of the read. It is a recorded instant for the plan and proves no ownership.</param>
    /// <param name="UpdatedAt">The time of the last transition of the run, which opened its visit.</param>
    internal sealed record RunSnapshot(
        RunGeneration Generation,
        int Revision,
        string Status,
        string? Node,
        string? OriginJson,
        string DeploymentId,
        string GraphDigest,
        short Format,
        string? StateJson,
        string? LoopsJson,
        string? StagedJson,
        short VisitKind,
        Guid? Visit,
        string? VisitStatus,
        DateTimeOffset? VisitDeadline,
        Guid? VisitWakeToken,
        string? VisitName,
        BufferedSignal? NextSignal,
        WaitSavedDecisionFacts? SavedDecision,
        DateTimeOffset Now,
        DateTimeOffset UpdatedAt)
    {
        /// <summary>
        /// Gets the children that the parent did not consume: the settled ones in settlement order, then the members of
        /// a child set that still run. A parent that waits for children (visit kind 7) folds them from this one snapshot.
        /// </summary>
        internal IReadOnlyList<SettledChild> Children { get; init; } = [];

        /// <summary>Gets the settled arms of the open barrier, by arm index. A parent at a join (visit kind 8) merges them from this one snapshot.</summary>
        internal IReadOnlyList<SettledArm> Arms { get; init; } = [];

        /// <summary>Gets the ledger entries of the run and of its settled arms, for a join or a rollback.</summary>
        internal IReadOnlyList<LedgerFact> Ledger { get; init; } = [];
    }

    /// <summary>
    /// A child that its parent did not consume (snapshot kind 3): a settled child, or a member of a child set that still
    /// runs.
    /// </summary>
    /// <param name="Call">The call id of the child.</param>
    /// <param name="ItemKey">The item key of a member of a child set, or null.</param>
    /// <param name="Outcome">The terminal outcome of the child, or null for a member of a child set that still runs.</param>
    /// <param name="RunId">The run id of the child, or null when the run is gone.</param>
    /// <param name="FinalRevision">The final revision of the child, or null.</param>
    /// <param name="StateJson">The last state of a settled child, or null.</param>
    internal sealed record SettledChild(ChildCallId Call, string? ItemKey, string? Outcome, Guid? RunId, int? FinalRevision, string? StateJson)
    {
        /// <summary>Gets a value indicating whether the child can win its wait: a single child, or a member that the wait row names as eligible.</summary>
        internal bool CanWin { get; init; } = true;
    }

    /// <summary>A settled arm of a barrier (snapshot kind 4). Its state stays in its own final checkpoint and is not copied.</summary>
    /// <param name="Barrier">The barrier id.</param>
    /// <param name="ArmIndex">The index of the arm.</param>
    /// <param name="RunId">The run id of the arm.</param>
    /// <param name="Outcome">The terminal outcome of the arm.</param>
    /// <param name="StateJson">The final state of the arm, or null.</param>
    internal sealed record SettledArm(VisitId Barrier, int ArmIndex, Guid RunId, string Outcome, string? StateJson);

    /// <summary>A ledger entry of a join or a rollback (snapshot kind 5).</summary>
    /// <param name="RunId">The run that did the job.</param>
    /// <param name="StepOrdinal">The ordinal of the entry in the ledger of that run.</param>
    /// <param name="OutcomeRevision">The revision of the outcome.</param>
    /// <param name="Node">The node of the job.</param>
    /// <param name="EffectId">The effect id.</param>
    /// <param name="Invocation">The invocation of the job.</param>
    /// <param name="Work">The work of the job.</param>
    /// <param name="Fork">The fork of an arm entry, or null.</param>
    /// <param name="ArmIndex">The arm index of an arm entry, or null.</param>
    /// <param name="RecordedAt">The time of the entry.</param>
    /// <param name="RolledBack">A value indicating whether a rollback step compensated the entry.</param>
    internal sealed record LedgerFact(
        Guid RunId, long StepOrdinal, int OutcomeRevision, string Node, string EffectId, Guid Invocation, Guid Work, Guid? Fork, int? ArmIndex,
        DateTimeOffset RecordedAt, bool RolledBack);

    /// <summary>A decision that is saved while the run still waits, with the snapshot of the run.</summary>
    /// <param name="Decision">The saved decision id, or null for a saved timeout with no id.</param>
    /// <param name="Outcome">The saved outcome: <c>Approved</c>, <c>Rejected</c> or <c>TimedOut</c>.</param>
    /// <param name="Actor">The actor of the saved decision.</param>
    /// <param name="DecidedAt">The time of the saved decision.</param>
    /// <param name="Snapshot">The snapshot of the run. The host evaluates the saved outcome and applies it with the saved id.</param>
    internal sealed record WaitSavedDecision(DecisionId? Decision, string Outcome, string? Actor, DateTimeOffset? DecidedAt, WaitSnapshot Snapshot);

    /// <summary>The reason for which an item cannot be read.</summary>
    /// <param name="Reason">The reason.</param>
    internal sealed record WaitInvalid(string Reason);

    /// <summary>
    /// The result of one wait input: one of 15 cases (DR-7, U-19). A consumer handles each case through
    /// <see cref="Match{T}"/>, so a new case does not compile until each consumer handles it.
    /// </summary>
    [ClosedOutcome]
    internal abstract class WaitInputResult
    {
        private protected WaitInputResult()
        {
        }

        /// <summary>Gets the result code, for logs and tests. Decide with <see cref="Match{T}"/>.</summary>
        internal abstract WaitInputCode Code { get; }

        /// <summary>Gets the facts that each case carries.</summary>
        internal abstract WaitInputFacts Facts { get; }

        /// <summary>Calls the function of the case of this result. Each case has one function, and none is optional.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <returns>The answer of the function of the case.</returns>
        internal abstract T Match<T>(
            Func<WaitApplied, T> applied,
            Func<WaitInputFacts, T> duplicate,
            Func<WaitSavedDecision, T> decidedNotAdvanced,
            Func<WaitInputFacts, T> buffered,
            Func<WaitSnapshot, T> waitingForDecision,
            Func<WaitSnapshot, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> conflict,
            Func<WaitInputFacts, T> forbidden,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInputFacts, T> expired,
            Func<WaitInputFacts, T> notDue,
            Func<WaitInvalid, T> invalid);
    }

    /// <summary>
    /// The result of a registration: one of seven cases (U-19). A consumer handles each case through
    /// <see cref="Match{T}"/>.
    /// </summary>
    [ClosedOutcome]
    internal abstract class WaitRegistrationResult
    {
        private protected WaitRegistrationResult()
        {
        }

        /// <summary>Gets the result code, for logs and tests. Decide with <see cref="Match{T}"/>.</summary>
        internal abstract WaitInputCode Code { get; }

        /// <summary>Calls the function of the case of this result. Each case has one function, and none is optional.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <returns>The answer of the function of the case.</returns>
        internal abstract T Match<T>(
            Func<RegisteredWait, T> applied,
            Func<WaitInputFacts, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInvalid, T> invalid);
    }

    /// <summary>The one implementation of <see cref="WaitInputResult"/>. It is private, so only the kernel makes a result.</summary>
    private sealed class StoredWaitInputResult(
        WaitInputCode code, WaitInputFacts facts, WaitApplied? applied, WaitSnapshot? snapshot, WaitSavedDecision? saved, WaitInvalid? invalid) : WaitInputResult
    {
        /// <summary>Gets the time at which a wake of the run can be due, as a hint for the host. The queue row is the durable wake.</summary>
        internal DateTimeOffset? WakeAt { get; init; }

        /// <summary>Gets a value indicating whether the item got a queue row for a dispatch and no lease, as a hint for the host.</summary>
        internal bool QueuedDispatch { get; init; }

        internal override WaitInputCode Code => code;

        internal override WaitInputFacts Facts => facts;

        internal override T Match<T>(
            Func<WaitApplied, T> applied,
            Func<WaitInputFacts, T> duplicate,
            Func<WaitSavedDecision, T> decidedNotAdvanced,
            Func<WaitInputFacts, T> buffered,
            Func<WaitSnapshot, T> waitingForDecision,
            Func<WaitSnapshot, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> conflict,
            Func<WaitInputFacts, T> forbidden,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInputFacts, T> expired,
            Func<WaitInputFacts, T> notDue,
            Func<WaitInvalid, T> invalid) => code switch
            {
                WaitInputCode.Applied => applied(this.Require(this.AppliedData)),
                WaitInputCode.Duplicate => duplicate(facts),
                WaitInputCode.DecidedNotAdvanced => decidedNotAdvanced(this.Require(saved)),
                WaitInputCode.Buffered => buffered(facts),
                WaitInputCode.WaitingForDecision => waitingForDecision(this.Require(snapshot)),
                WaitInputCode.Stale => stale(this.Require(snapshot)),
                WaitInputCode.Busy => busy(facts),
                WaitInputCode.Conflict => conflict(facts),
                WaitInputCode.Forbidden => forbidden(facts),
                WaitInputCode.NotFound => notFound(facts),
                WaitInputCode.Superseded => superseded(facts),
                WaitInputCode.Terminal => terminal(facts),
                WaitInputCode.Expired => expired(facts),
                WaitInputCode.NotDue => notDue(facts),
                WaitInputCode.Invalid => invalid(this.Require(this.InvalidData)),
                _ => throw new InvalidOperationException($"The result code {code} has no case."),
            };

        private WaitApplied? AppliedData => applied;

        private WaitInvalid? InvalidData => invalid;

        private TData Require<TData>(TData? data)
            where TData : class =>
            data ?? throw new InvalidOperationException($"The result {code} has not the data of its case.");
    }

    /// <summary>The one implementation of <see cref="WaitRegistrationResult"/>. It is private, so only the kernel makes a result.</summary>
    private sealed class StoredWaitRegistrationResult(WaitInputCode code, WaitInputFacts facts, RegisteredWait? registered, WaitInvalid? invalid)
        : WaitRegistrationResult
    {
        internal override WaitInputCode Code => code;

        internal override T Match<T>(
            Func<RegisteredWait, T> applied,
            Func<WaitInputFacts, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInvalid, T> invalid) => code switch
            {
                WaitInputCode.Applied => applied(registered ?? throw new InvalidOperationException("An applied registration has no data.")),
                WaitInputCode.Stale => stale(facts),
                WaitInputCode.Busy => busy(facts),
                WaitInputCode.NotFound => notFound(facts),
                WaitInputCode.Superseded => superseded(facts),
                WaitInputCode.Terminal => terminal(facts),
                WaitInputCode.Invalid => invalid(this.InvalidData ?? throw new InvalidOperationException("An invalid registration has no reason.")),
                WaitInputCode.Duplicate or WaitInputCode.DecidedNotAdvanced or WaitInputCode.Buffered or WaitInputCode.WaitingForDecision
                    or WaitInputCode.Conflict or WaitInputCode.Forbidden or WaitInputCode.Expired or WaitInputCode.NotDue =>
                    throw new InvalidOperationException($"register_wait_v1 does not return the result {code}."),
                _ => throw new InvalidOperationException($"The result code {code} has no case."),
            };

        private WaitInvalid? InvalidData => invalid;
    }
}
