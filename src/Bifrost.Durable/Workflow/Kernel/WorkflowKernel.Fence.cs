// -----------------------------------------------------------------------
// <copyright file="WorkflowKernel.Fence.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The recovery fence of the kernel calls (DR-10, task 4.2). A call on a data source with no enrolled fence runs as
/// before: the same statement, the same exchange. See <see cref="KernelRecoveryFence"/> for the two gates.
/// </summary>
internal abstract partial class WorkflowKernel
{
    /// <summary>The tag of the installation argument of a kernel function call whose epoch pair is positional.</summary>
    private const string RecoveryEpochArgumentTag = "p_recovery_installation";

    /// <summary>The SQLSTATE of <c>require_recovery_epoch_v1</c> when the managed epoch moved.</summary>
    internal const string RecoveryEpochMovedSqlState = "BFR01";

    /// <summary>The SQLSTATE of <c>require_bucket_epoch_v1</c> when a local bucket gate is stale or sealed.</summary>
    internal const string BucketEpochMovedSqlState = "BFR02";

    /// <summary>
    /// The epoch check of a statement that is not a kernel function. It goes in the same batch as the statement, so the
    /// statement keeps its exchange; only a host with a managed recovery session sends it.
    /// </summary>
    private const string RequireRecoveryEpochSql = "SELECT bifrost_server.require_recovery_epoch_v1($1, $2)";

    /// <summary>
    /// The database-level bucket ownership epoch fence prepended in the same <see cref="NpgsqlBatch"/> when the host
    /// serves bucketed multi-cell traffic.
    /// </summary>
    private const string RequireBucketEpochSql = "SELECT bifrost_recovery_control.require_bucket_epoch_v1($1, $2, $3)";

    private BucketEpochDirectoryCache? bucketDirectoryCache;

    /// <summary>Gets or sets the optional bucket ownership directory cache for zero-extra-RTT kernel batch fencing.</summary>
    internal BucketEpochDirectoryCache? BucketDirectoryCache
    {
        get => this.bucketDirectoryCache;
        set
        {
            this.bucketDirectoryCache = value;
            this.RequireBucketOwnership = value is not null;
        }
    }

    /// <summary>Gets or sets the local cell identifier paired with <see cref="BucketDirectoryCache"/>.</summary>
    internal string? LocalCellId { get; set; }

    /// <summary>Gets or sets a value indicating whether explicitly configured bucket fencing fails closed when local ownership is absent.</summary>
    internal bool RequireBucketOwnership { get; set; }

    /// <summary>Gets or sets the default execution domain used when deriving bucket identifiers for unprefixed workflow scopes.</summary>
    internal string DefaultExecutionDomain { get; set; } = "default";

    /// <summary>Gets or sets the logical bucket count modulus used when deriving bucket identifiers.</summary>
    internal int BucketCount { get; set; } = 256;

    /// <summary>Gets a value indicating whether bucket ownership fencing is active on this kernel.</summary>
    internal bool IsBucketFencingActive => this.bucketDirectoryCache is not null || this.RequireBucketOwnership;

    /// <summary>Gets the recovery fence of the data source of this kernel, or null.</summary>
    private protected KernelRecoveryFence? RecoveryFence => KernelRecoveryFence.Of(this.FencedDataSource);

    /// <summary>
    /// Gets the data source whose enrolled fence guards the calls of this kernel, or null for a kernel that only runs in
    /// the transaction of its caller. That transaction is fenced by its owner.
    /// </summary>
    protected virtual NpgsqlDataSource? FencedDataSource => this.DataSource;

    /// <summary>Attaches an ambient server directory cache that enforces bucket epoch gates for registered buckets without blocking unbucketed single-cell hosts.</summary>
    internal void AttachAmbientBucketDirectoryCache(BucketEpochDirectoryCache cache, string cellId)
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentException.ThrowIfNullOrEmpty(cellId);
        this.bucketDirectoryCache = cache;
        this.LocalCellId = cellId;
        this.RequireBucketOwnership = false;
    }

    /// <summary>Derives the logical bucket identifier for <paramref name="tenant"/> and <paramref name="scope"/>.</summary>
    internal string BucketIdFor(string tenant, string scope) =>
        ComputeLogicalBucketId(tenant, DeriveExecutionDomain(scope, this.DefaultExecutionDomain), this.BucketCount);

    /// <summary>Opens the fence of one kernel call of this kernel.</summary>
    private protected ValueTask<FencedCall> EnterFenceAsync(CancellationToken cancellationToken) =>
        EnterFenceAsync(
            this.RecoveryFence,
            cancellationToken,
            this.IsBucketFencingActive ? this.ResolveBucketFenceClaim(targetBucketIds: null) : null);

    /// <summary>Opens the fence of one kernel call scoped to a single workflow run's <paramref name="tenant"/> and <paramref name="scope"/>.</summary>
    private protected ValueTask<FencedCall> EnterFenceAsync(
        CancellationToken cancellationToken,
        string tenant,
        string scope) =>
        !this.IsBucketFencingActive
            ? EnterFenceAsync(this.RecoveryFence, cancellationToken)
            : EnterFenceAsync(
                this.RecoveryFence,
                cancellationToken,
                this.ResolveSingleBucketFenceClaim(this.BucketIdFor(tenant, scope)));

    /// <summary>Opens the fence of one batched kernel call scoped to <paramref name="tenants"/> and <paramref name="scopes"/>.</summary>
    private protected ValueTask<FencedCall> EnterFenceAsync(
        CancellationToken cancellationToken,
        IReadOnlyList<string> tenants,
        IReadOnlyList<string> scopes) =>
        !this.IsBucketFencingActive
            ? EnterFenceAsync(this.RecoveryFence, cancellationToken)
            : EnterFenceAsync(
                this.RecoveryFence,
                cancellationToken,
                this.ResolveBatchBucketFenceClaim(tenants, scopes));

    /// <summary>Opens the fence of one kernel call scoped to explicit <paramref name="targetBucketIds"/>.</summary>
    private protected ValueTask<FencedCall> EnterFenceAsync(
        CancellationToken cancellationToken,
        IReadOnlyCollection<string>? targetBucketIds) =>
        !this.IsBucketFencingActive
            ? EnterFenceAsync(this.RecoveryFence, cancellationToken)
            : EnterFenceAsync(
                this.RecoveryFence,
                cancellationToken,
                this.ResolveBucketFenceClaim(targetBucketIds));

    private BucketEpochDirectoryCache EnsureBucketFenceConfigured(out string localCellId)
    {
        if (this.bucketDirectoryCache is null || string.IsNullOrEmpty(this.LocalCellId))
        {
            throw new BucketEpochFenceException("Bucket fencing is enabled without a directory cache or local cell identifier.");
        }

        localCellId = this.LocalCellId;
        return this.bucketDirectoryCache;
    }

    private BucketEpochFenceClaim? ResolveSingleBucketFenceClaim(string bucketId)
    {
        BucketEpochDirectoryCache cache = this.EnsureBucketFenceConfigured(out string localCellId);
        if (cache.TryGet(bucketId, out BucketDirectoryEntry? entry))
        {
            if (!string.Equals(entry.OwnerCell, localCellId, StringComparison.Ordinal))
            {
                throw new BucketEpochFenceException(
                    $"Bucket '{bucketId}' is owned by cell '{entry.OwnerCell}', not local cell '{localCellId}'.");
            }

            return new BucketEpochFenceClaim(localCellId, [entry.BucketId], [entry.Epoch]);
        }

        return this.RequireBucketOwnership
            ? throw new BucketEpochFenceException($"Bucket '{bucketId}' is not owned by local cell '{localCellId}'.")
            : null;
    }

    private BucketEpochFenceClaim? ResolveBatchBucketFenceClaim(
        IReadOnlyList<string> tenants,
        IReadOnlyList<string> scopes)
    {
        int count = Math.Min(tenants.Count, scopes.Count);
        if (count == 0)
        {
            return this.ResolveBucketFenceClaim(targetBucketIds: null);
        }

        if (count == 1)
        {
            return this.ResolveSingleBucketFenceClaim(this.BucketIdFor(tenants[0], scopes[0]));
        }

        var bucketIds = new HashSet<string>(count, StringComparer.Ordinal);
        for (int i = 0; i < count; i++)
        {
            bucketIds.Add(this.BucketIdFor(tenants[i], scopes[i]));
        }

        return this.ResolveBucketFenceClaim(bucketIds);
    }

    private BucketEpochFenceClaim? ResolveBucketFenceClaim(IReadOnlyCollection<string>? targetBucketIds)
    {
        BucketEpochDirectoryCache cache = this.EnsureBucketFenceConfigured(out string localCellId);
        if (targetBucketIds is not { Count: > 0 })
        {
            BucketEpochFenceClaim? active = cache.GetActiveLocalFenceClaim(localCellId);
            if (active is null && this.RequireBucketOwnership)
            {
                throw new BucketEpochFenceException($"Local cell '{localCellId}' owns no active buckets.");
            }

            return active;
        }

        var matched = new List<BucketDirectoryEntry>(targetBucketIds.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (string bucketId in targetBucketIds)
        {
            if (!seen.Add(bucketId))
            {
                continue;
            }

            this.AppendTargetBucketEntry(cache, localCellId, bucketId, matched);
        }

        if (matched.Count == 0)
        {
            return this.RequireBucketOwnership
                ? throw new BucketEpochFenceException($"Local cell '{localCellId}' owns no active buckets for this call.")
                : null;
        }

        matched.Sort(CompareBucketEntries);
        var ids = new string[matched.Count];
        var epochs = new long[matched.Count];
        for (int i = 0; i < matched.Count; i++)
        {
            ids[i] = matched[i].BucketId;
            epochs[i] = matched[i].Epoch;
        }

        return new BucketEpochFenceClaim(localCellId, ids, epochs);
    }

    private void AppendTargetBucketEntry(
        BucketEpochDirectoryCache cache,
        string localCellId,
        string bucketId,
        List<BucketDirectoryEntry> matched)
    {
        if (!cache.TryGet(bucketId, out BucketDirectoryEntry? entry))
        {
            if (this.RequireBucketOwnership)
            {
                throw new BucketEpochFenceException(
                    $"Bucket '{bucketId}' is not owned by local cell '{localCellId}'.");
            }

            return;
        }

        if (!string.Equals(entry.OwnerCell, localCellId, StringComparison.Ordinal))
        {
            throw new BucketEpochFenceException(
                $"Bucket '{bucketId}' is owned by cell '{entry.OwnerCell}', not local cell '{localCellId}'.");
        }

        matched.Add(entry);
    }

    private static int CompareBucketEntries(BucketDirectoryEntry a, BucketDirectoryEntry b) =>
        string.CompareOrdinal(a.BucketId, b.BucketId);

    /// <summary>
    /// Opens the fence of one kernel call: nothing for no fence, the epoch claim for the managed gate, and one permit on
    /// the control cluster for the independent gate. A host whose independent epoch moved gets no permit and sends nothing.
    /// </summary>
    internal static ValueTask<FencedCall> EnterFenceAsync(
        KernelRecoveryFence? fence,
        CancellationToken cancellationToken,
        BucketEpochFenceClaim? bucketClaim = null)
    {
        if (fence is null || fence.EnforcesNothing)
        {
            return bucketClaim is null
                ? ValueTask.FromResult(FencedCall.None)
                : ValueTask.FromResult(new FencedCall(null, null, null, bucketClaim));
        }

        return fence.Match(
            managed => ValueTask.FromResult(new FencedCall(managed, managed.Claim, permit: null, bucketClaim)),
            independent => EnterIndependentAsync(independent, bucketClaim, cancellationToken));
    }

    private static async ValueTask<FencedCall> EnterIndependentAsync(
        KernelRecoveryFence.IndependentFence fence,
        BucketEpochFenceClaim? bucketClaim,
        CancellationToken cancellationToken) =>
        new(fence, claim: null, await fence.EnterBatchAsync(Guid.CreateVersion7(), cancellationToken), bucketClaim);

    /// <summary>
    /// The fence of one kernel call: the managed epoch that the call carries, or the permit of the independent gate.
    /// Dispose it after the call; a permit that was not settled is recorded as uncertain.
    /// </summary>
    internal sealed class FencedCall : IAsyncDisposable
    {
        private readonly KernelRecoveryFence? fence;
        private readonly RecoveryEpochClaim? claim;
        private readonly IRecoveryMutationPermit? permit;
        private readonly BucketEpochFenceClaim? bucketClaim;
        private bool settled;
        private NpgsqlTransaction? staged;

        internal FencedCall(
            KernelRecoveryFence? fence,
            RecoveryEpochClaim? claim,
            IRecoveryMutationPermit? permit,
            BucketEpochFenceClaim? bucketClaim = null)
        {
            this.fence = fence;
            this.claim = claim;
            this.permit = permit;
            this.bucketClaim = bucketClaim;
        }

        /// <summary>Gets the call of a data source with no fence. It sends each command as it is.</summary>
        internal static FencedCall None { get; } = new(null, null, null);

        /// <summary>Gets the managed epoch that a kernel function takes in its own arguments, or null.</summary>
        internal RecoveryEpochClaim? Claim => this.claim;

        /// <summary>Gets the bucket epoch claim attached to this call, or null.</summary>
        internal BucketEpochFenceClaim? BucketClaim => this.bucketClaim;

        /// <summary>
        /// Runs a call of a kernel function that takes <c>p_recovery_installation</c> and <c>p_recovery_epoch</c> as its
        /// last arguments, and returns its rows. The managed epoch goes into the call as two named arguments.
        /// </summary>
        internal ValueTask<FencedReader> ReadFunctionAsync(NpgsqlCommand command, CancellationToken cancellationToken) =>
            this.ReadAsync(command, function: true, pinned: false, cancellationToken);

        /// <summary>Runs a statement that is not a kernel function, and returns its rows.</summary>
        internal ValueTask<FencedReader> ReadStatementAsync(NpgsqlCommand command, CancellationToken cancellationToken) =>
            this.ReadAsync(command, function: false, pinned: false, cancellationToken);

        /// <summary>
        /// Runs a call of a kernel function whose last two positional arguments are the recovery epoch, and returns its
        /// rows. The managed epoch fills those two arguments when the caller left them null.
        /// </summary>
        internal async ValueTask<FencedReader> ReadEpochArgumentFunctionAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(command);
            if (this.claim is not { } managed)
            {
                return await this.ReadAsync(command, function: false, pinned: false, cancellationToken);
            }

            RecoveryEpochClaim carried = this.BindEpochArguments(command) ?? managed;
            if (this.bucketClaim is not null)
            {
                return await this.ReadAsync(command, function: false, pinned: false, cancellationToken);
            }

            try
            {
                return new FencedReader(await command.ExecuteReaderAsync(cancellationToken), batch: null, owner: null, body: 0);
            }
            catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState)
            {
                throw await this.RefuseAsync(carried, cancellationToken);
            }
        }

        /// <summary>
        /// Fills the positional epoch arguments of a kernel function call with the managed epoch when both are null. The
        /// pair is the argument that <see cref="AddRecoveryEpoch"/> tagged and the one after it, wherever it stands: some
        /// functions take more arguments after the epoch. Returns the epoch that the call carries, or null when it carries
        /// none. A call with no tagged pair is refused on a host with a managed fence, so it cannot go out unfenced.
        /// </summary>
        internal RecoveryEpochClaim? BindEpochArguments(NpgsqlCommand command)
        {
            ArgumentNullException.ThrowIfNull(command);
            int at = -1;
            for (int index = 0; index < command.Parameters.Count - 1; index++)
            {
                if (command.Parameters[index].SourceColumn == RecoveryEpochArgumentTag)
                {
                    at = index;
                }
            }

            if (at < 0)
            {
                return this.claim is null
                    ? null
                    : throw new InvalidOperationException("A kernel function call on a fenced host has no recovery epoch arguments.");
            }

            NpgsqlParameter installation = command.Parameters[at];
            NpgsqlParameter epoch = command.Parameters[at + 1];
            if (installation.Value is string carriedInstallation && epoch.Value is long carriedEpoch)
            {
                return new RecoveryEpochClaim(carriedInstallation, carriedEpoch);
            }

            if (this.claim is not { } managed || installation.Value is not (null or DBNull) || epoch.Value is not (null or DBNull))
            {
                return null;
            }

            installation.Value = managed.Installation;
            epoch.Value = managed.Epoch;
            return managed;
        }

        /// <summary>
        /// Runs a statement that is not a kernel function behind the planner pin of <see cref="PlannerPinnedCommand"/>,
        /// and returns its rows. With no fence this is the batch of <see cref="PlannerPinnedCommand"/>: the pin and the
        /// statement in one exchange.
        /// </summary>
        internal ValueTask<FencedReader> ReadPinnedStatementAsync(NpgsqlCommand command, CancellationToken cancellationToken) =>
            this.ReadAsync(command, function: false, pinned: true, cancellationToken);

        /// <summary>Runs a statement that is not a kernel function and returns the number of rows that it changed.</summary>
        internal async ValueTask<int> ExecuteStatementAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            int changed;
            await using (var fenced = await this.ReadAsync(command, function: false, pinned: false, cancellationToken))
            {
                while (await fenced.Reader.ReadAsync(cancellationToken))
                {
                }

                changed = fenced.Changed;
            }

            return changed;
        }

        /// <summary>Runs a kernel function call and returns the first column of its first row, or null.</summary>
        internal async ValueTask<object?> ScalarFunctionAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            await using var fenced = await this.ReadAsync(command, function: true, pinned: false, cancellationToken);
            if (!await fenced.Reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            var row = PgRowReader.Over(fenced.Reader);
            return row.IsNull(0) ? null : fenced.Reader.GetValue(0);
        }

        /// <summary>Runs a statement that is not a kernel function and returns the first column of its first row, or null.</summary>
        internal async ValueTask<object?> ScalarStatementAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            await using var fenced = await this.ReadAsync(command, function: false, pinned: false, cancellationToken);
            if (!await fenced.Reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            var row = PgRowReader.Over(fenced.Reader);
            return row.IsNull(0) ? null : fenced.Reader.GetValue(0);
        }

        /// <summary>
        /// Fences an explicit transaction that runs statements that are not kernel functions: the managed epoch check, or
        /// the receipt of the independent permit, as one statement in <paramref name="transaction"/>. Call it after the
        /// transaction begins and before its first statement. The fence statement then goes in the same batch as the first
        /// statement that the caller sends through <see cref="ScalarInTransactionAsync"/>, so it adds no exchange. Commit
        /// through <see cref="CommitAsync"/>, which refuses a transaction whose fence statement was never sent.
        /// </summary>
        /// <remarks>
        /// A managed fence made with <see cref="KernelRecoveryFence.ManagedFence.StagesSeparately"/> sends the check in an
        /// exchange of its own. Only a test makes such a fence: it is the broken control of the exchange count.
        /// </remarks>
        internal async ValueTask StageAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(transaction);
            if (this.fence is null && this.bucketClaim is null)
            {
                return;
            }

            if (this.fence is not KernelRecoveryFence.ManagedFence { StagesSeparately: true })
            {
                this.staged = transaction;
                return;
            }

            NpgsqlConnection connection = transaction.Connection
                ?? throw new InvalidOperationException("The transaction of a fenced kernel call has ended.");
            await using var batch = new NpgsqlBatch(connection, transaction);
            batch.BatchCommands.Add(this.StagedCommand());
            if (this.bucketClaim is { } buckets)
            {
                batch.BatchCommands.Add(BucketEpochCommand(buckets));
            }

            try
            {
                await batch.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (PostgresException error) when (error.SqlState == BucketEpochMovedSqlState)
            {
                throw new BucketEpochFenceException(error.MessageText, error);
            }
            catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState && this.claim is { } moved)
            {
                throw await this.RefuseAsync(moved, cancellationToken);
            }
        }

        /// <summary>
        /// Runs a statement of a transaction that <see cref="StageAsync"/> fenced, and returns the first column of its first
        /// row, or null when it returns no row. The first statement of the transaction carries the fence statement in its
        /// own batch, so the pair is one exchange; every later statement is sent as it is.
        /// </summary>
        internal async ValueTask<object?> ScalarInTransactionAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(command);
            if (this.staged is null || !ReferenceEquals(command.Transaction, this.staged))
            {
                return await command.ExecuteScalarAsync(cancellationToken);
            }

            NpgsqlConnection connection = command.Connection
                ?? throw new InvalidOperationException("A fenced kernel call needs a connection.");
            await using var batch = new NpgsqlBatch(connection, this.staged);
            int prefixCount = 0;
            if (this.fence is not null)
            {
                batch.BatchCommands.Add(this.StagedCommand());
                prefixCount++;
            }

            if (this.bucketClaim is { } buckets)
            {
                batch.BatchCommands.Add(BucketEpochCommand(buckets));
                prefixCount++;
            }

            batch.BatchCommands.Add(MoveToBatch(command));
            this.staged = null;
            try
            {
                await using NpgsqlDataReader reader = await batch.ExecuteReaderAsync(cancellationToken);
                for (int skipped = 0; skipped < prefixCount; skipped++)
                {
                    await reader.NextResultAsync(cancellationToken);
                }

                return await reader.ReadAsync(cancellationToken) ? reader.GetValue(0) : null;
            }
            catch (PostgresException error) when (error.SqlState == BucketEpochMovedSqlState)
            {
                throw new BucketEpochFenceException(error.MessageText, error);
            }
            catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState && this.claim is { } moved)
            {
                throw await this.RefuseAsync(moved, cancellationToken);
            }
        }

        /// <summary>
        /// Commits a transaction that <see cref="StageAsync"/> fenced, and records the commit. A transaction whose fence
        /// statement was never sent is refused before its commit, so no write of it escapes unfenced.
        /// </summary>
        internal async ValueTask CommitAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(transaction);
            if (this.staged is not null)
            {
                this.staged = null;
                await transaction.RollbackAsync(cancellationToken);
                throw new InvalidOperationException("A fenced kernel transaction sent no statement with its fence, so it was rolled back.");
            }

            await transaction.CommitAsync(cancellationToken);
            await this.CommittedAsync();
        }

        /// <summary>
        /// Records that the transaction of the call committed. A call with no transaction of its own records it when its
        /// reader closes; a call in an explicit transaction records it here, after the commit.
        /// </summary>
        internal async ValueTask CommittedAsync()
        {
            if (this.permit is null || this.settled)
            {
                return;
            }

            this.settled = true;
            await this.permit.RecordCommittedAsync(CancellationToken.None);
        }

        /// <summary>Records that the transaction of the call rolled back, so the call changed nothing.</summary>
        internal async ValueTask NoMutationAsync()
        {
            if (this.permit is null || this.settled)
            {
                return;
            }

            this.settled = true;
            await this.permit.RecordNoMutationAsync(CancellationToken.None);
        }

        public async ValueTask DisposeAsync()
        {
            if (this.permit is not null)
            {
                await this.permit.DisposeAsync();
            }
        }

        private async ValueTask<FencedReader> ReadAsync(NpgsqlCommand command, bool function, bool pinned, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(command);
            if (!pinned && this.fence is null && this.bucketClaim is null)
            {
                return new FencedReader(await command.ExecuteReaderAsync(cancellationToken), batch: null, owner: null, body: 0);
            }

            if (!pinned && this.claim is { } managed && function && this.bucketClaim is null)
            {
                BindClaim(command, managed);
                try
                {
                    return new FencedReader(await command.ExecuteReaderAsync(cancellationToken), batch: null, owner: null, body: 0);
                }
                catch (PostgresException error) when (error.SqlState == RecoveryEpochMovedSqlState)
                {
                    throw await this.RefuseAsync(managed, cancellationToken);
                }
            }

            NpgsqlConnection connection = command.Connection
                ?? throw new InvalidOperationException("A fenced kernel call needs a connection.");
            bool implicitTransaction = command.Transaction is null;
            var batch = new NpgsqlBatch(connection, command.Transaction);
            try
            {
                int body = this.PopulateFencedBatch(batch, command, function, pinned);
                NpgsqlDataReader reader = await batch.ExecuteReaderAsync(cancellationToken);
                await SkipPrefixResultSetsAsync(reader, body, cancellationToken);
                return new FencedReader(reader, batch, this.permit is not null && implicitTransaction ? this : null, body);
            }
            catch (PostgresException error)
            {
                await batch.DisposeAsync();
                await this.HandleFencedBatchPostgresErrorAsync(error, implicitTransaction, cancellationToken);
                throw;
            }
            catch
            {
                await batch.DisposeAsync();
                throw;
            }
        }

        private int PopulateFencedBatch(NpgsqlBatch batch, NpgsqlCommand command, bool function, bool pinned)
        {
            if (pinned)
            {
                PlannerPinnedCommand.AddPin(batch);
            }

            this.AttachEpochCheck(batch, command, function);
            if (this.bucketClaim is { } buckets)
            {
                batch.BatchCommands.Add(BucketEpochCommand(buckets));
            }

            int body = batch.BatchCommands.Count;
            batch.BatchCommands.Add(MoveToBatch(command));
            if (this.permit is not null)
            {
                batch.BatchCommands.Add(PostgresRecoveryRuntimeGate.CreateWorkloadReceiptCommand(this.permit));
            }

            return body;
        }

        private void AttachEpochCheck(NpgsqlBatch batch, NpgsqlCommand command, bool function)
        {
            if (this.claim is not { } epoch)
            {
                return;
            }

            if (function)
            {
                BindClaim(command, epoch);
                return;
            }

            batch.BatchCommands.Add(EpochCommand(epoch));
        }

        private static async ValueTask SkipPrefixResultSetsAsync(NpgsqlDataReader reader, int count, CancellationToken cancellationToken)
        {
            try
            {
                for (int skipped = 0; skipped < count; skipped++)
                {
                    await reader.NextResultAsync(cancellationToken);
                }
            }
            catch
            {
                await reader.DisposeAsync();
                throw;
            }
        }

        private async ValueTask HandleFencedBatchPostgresErrorAsync(
            PostgresException error,
            bool implicitTransaction,
            CancellationToken cancellationToken)
        {
            if (error.SqlState == BucketEpochMovedSqlState)
            {
                if (implicitTransaction)
                {
                    await this.NoMutationAsync();
                }

                throw new BucketEpochFenceException(error.MessageText, error);
            }

            if (error.SqlState == RecoveryEpochMovedSqlState && this.claim is { } moved)
            {
                throw await this.RefuseAsync(moved, cancellationToken);
            }

            if (implicitTransaction)
            {
                await this.NoMutationAsync();
            }
        }

        internal Task<RecoveryGateException> RefuseAsync(RecoveryEpochClaim observed, CancellationToken cancellationToken)
        {
            if (this.fence is not { } activeFence)
            {
                return Task.FromResult(new RecoveryGateException("The recovery epoch moved before the kernel call committed."));
            }

            return activeFence.Match(
                managed => managed.RefuseAsync(observed, cancellationToken),
                _ => Task.FromResult(new RecoveryGateException("The recovery epoch moved before the kernel call committed.")));
        }

        /// <summary>
        /// Adds the managed epoch to a kernel function call as the named arguments <c>p_recovery_installation</c> and
        /// <c>p_recovery_epoch</c>, before the closing parenthesis of the call. The call text must end with it.
        /// </summary>
        private static void BindClaim(NpgsqlCommand command, RecoveryEpochClaim claim)
        {
            string text = command.CommandText.TrimEnd();
            if (text.Length == 0 || text[^1] != ')')
            {
                throw new InvalidOperationException("A fenced kernel function call must end with the closing parenthesis of the call.");
            }

            int installation = command.Parameters.Count + 1;
            command.CommandText = string.Concat(
                text.AsSpan(0, text.Length - 1),
                string.Create(
                    System.Globalization.CultureInfo.InvariantCulture,
                    $", p_recovery_installation => ${installation}, p_recovery_epoch => ${installation + 1})"));
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = claim.Installation });
            command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = claim.Epoch });
        }

        private NpgsqlBatchCommand StagedCommand()
        {
            if (this.claim is { } epoch)
            {
                return EpochCommand(epoch);
            }

            IRecoveryMutationPermit activePermit = this.permit
                ?? throw new InvalidOperationException("A staged fenced call requires an epoch claim or mutation permit.");
            return PostgresRecoveryRuntimeGate.CreateWorkloadReceiptCommand(activePermit);
        }

        private static NpgsqlBatchCommand EpochCommand(RecoveryEpochClaim claim)
        {
            var check = new NpgsqlBatchCommand(RequireRecoveryEpochSql);
            check.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = claim.Installation });
            check.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = claim.Epoch });
            return check;
        }

        internal static NpgsqlBatchCommand BucketEpochCommand(BucketEpochFenceClaim claim)
        {
            var check = new NpgsqlBatchCommand(RequireBucketEpochSql);
            check.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = claim.CellId });
            check.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = claim.BucketIds });
            check.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = claim.ExpectedEpochs });
            return check;
        }

        internal static NpgsqlBatchCommand MoveToBatch(NpgsqlCommand command)
        {
            var body = new NpgsqlBatchCommand(command.CommandText);
            var parameters = new NpgsqlParameter[command.Parameters.Count];
            command.Parameters.CopyTo(parameters, 0);
            command.Parameters.Clear();
            foreach (NpgsqlParameter parameter in parameters)
            {
                body.Parameters.Add(parameter);
            }

            return body;
        }
    }

    /// <summary>
    /// The rows of one fenced kernel call. Dispose it to close the reader and the batch.
    /// </summary>
    /// <remarks>
    /// When the independent gate fenced a call that has no transaction of its own, the receipt statement comes last in
    /// the batch and returns one row. The close reads that row: it exists only when the call ran with no error, and the
    /// close then reads the end of the implicit transaction, so a clean close confirms the permit. A call that failed,
    /// or whose rows the caller left after an error, confirms nothing, and its permit stays uncertain.
    /// </remarks>
    internal readonly struct FencedReader : IAsyncDisposable
    {
        private readonly NpgsqlBatch? batch;
        private readonly FencedCall? owner;
        private readonly int body;

        internal FencedReader(NpgsqlDataReader reader, NpgsqlBatch? batch, FencedCall? owner, int body)
        {
            this.Reader = reader;
            this.batch = batch;
            this.owner = owner;
            this.body = body;
        }

        /// <summary>Gets the reader, at the rows of the call.</summary>
        internal NpgsqlDataReader Reader { get; }

        /// <summary>Gets the number of rows that the statement of the call changed, after its rows are read.</summary>
        internal int Changed => this.batch is null ? this.Reader.RecordsAffected : this.batch.BatchCommands[this.body].RecordsAffected;

        public async ValueTask DisposeAsync()
        {
            bool receipt = false;
            try
            {
                receipt = await this.DrainReceiptRowsAsync();
                await this.Reader.DisposeAsync();
            }
            finally
            {
                if (this.batch is not null)
                {
                    await this.batch.DisposeAsync();
                }
            }

            if (receipt && this.owner is { } committedOwner)
            {
                await committedOwner.CommittedAsync();
            }
        }

        private async ValueTask<bool> DrainReceiptRowsAsync()
        {
            if (this.owner is null)
            {
                return false;
            }

            bool receipt = false;
            while (await this.Reader.NextResultAsync(CancellationToken.None))
            {
                receipt |= await this.Reader.ReadAsync(CancellationToken.None);
            }

            return receipt;
        }
    }
}
