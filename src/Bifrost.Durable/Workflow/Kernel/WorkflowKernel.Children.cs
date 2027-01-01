// =============================================================================
// <copyright file="WorkflowKernel.Children.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The composition command of the kernel protocol (DR-8): one call of <c>start_children_v1</c> commits the state of the
/// parent, its child links or its join barrier, the new runs and their start queue rows.
/// </summary>
/// <remarks>
/// The host plans each child before the call, with no transaction open: the input of each child, its first node and
/// its pool. The function makes the ownership decision. It locks the generation and the run of the parent, samples the
/// clock one time and writes only when the expected claim holds. The new runs are inserted, not locked, so the
/// transition locks one existing run.
/// </remarks>
internal abstract partial class WorkflowKernel
{
    /// <summary>The wait kind of a parent that waits for a join of fork arms in <c>start_children_v1</c>.</summary>
    internal const short WaitKindFork = 8;

    /// <summary>The SQLSTATE that <c>start_children_v1</c> raises when a run with the key of a child appears after its check.</summary>
    private const string ChildExistsSqlState = "BFK03";

    /// <summary>The SQLSTATE that <c>start_children_v1</c> raises when the child that a refill consumes is not a settled member of the open set.</summary>
    private const string ChildNotSettledSqlState = "BFK04";

    /// <summary>
    /// Starts the children of a subworkflow node or the arms of a fork in one exchange.
    /// </summary>
    /// <param name="start">The parent, the expected claim, the composition and the planned children.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed result. Only <c>Applied</c> wrote.</returns>
    /// <remarks>
    /// A child whose key exists already is <c>Conflict</c>, and nothing is written, also when that run appears between
    /// the check of the function and its insert. A start that PostgreSQL cannot store is <c>Invalid</c>. A refill of a
    /// child set (<see cref="ChildrenStart.Consumed"/>) whose child is not a settled member of the open set is
    /// <c>Stale</c>, and nothing is written: the host reads the snapshot again. A start under a step lease can share its
    /// commit with the starts of other parents that wait at the same time; its result is its own.
    /// </remarks>
    internal async ValueTask<ChildrenStartResult> StartChildrenAsync(ChildrenStart start, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(start);
        start.Validate();
        this.RequireMatchingGenerationScope();
        if (start.FindFault() is { } fault)
        {
            return new StoredChildrenStartResult(WaitInputCode.Invalid, default, null, new WaitInvalid(fault));
        }

        return this.CanShareCommit(start)
            ? await this.EnqueueChildrenStartAsync(start, cancellationToken)
            : await this.SendChildrenStartAsync(start, cancellationToken);
    }

    /// <summary>Builds one <c>start_children_batch_v1</c> command for one or more parent compositions.</summary>
    private NpgsqlCommand CreateChildrenStartBatchCommand(
        ReadOnlySpan<ChildrenStart> items,
        bool waitForLock,
        RecoveryEpochClaim? recoveryEpoch,
        PooledUnnestBatch columns)
    {
        int parentCount = items.Length;
        CountFlattenedChildren(items, out int eligibleCount, out int childCount);

        using var ords = columns.Rent<int>(parentCount);
        using var tenants = columns.Rent<string>(parentCount);
        using var wfNames = columns.Rent<string>(parentCount);
        using var wfVers = columns.Rent<int>(parentCount);
        using var scopes = columns.Rent<string>(parentCount);
        using var gens = columns.Rent<long>(parentCount);
        using var revs = columns.Rent<int>(parentCount);
        using var workIds = columns.Rent<Guid?>(parentCount);
        using var leaseIds = columns.Rent<Guid?>(parentCount);
        using var waitKinds = columns.Rent<short>(parentCount);
        using var waitIds = columns.Rent<Guid>(parentCount);
        using var nodes = columns.Rent<string>(parentCount);
        using var states = columns.Rent<string>(parentCount);
        using var loops = columns.Rent<string>(parentCount);
        using var staged = columns.Rent<string>(parentCount);
        using var pools = columns.Rent<string>(parentCount);
        using var joinNodes = columns.Rent<string?>(parentCount);
        using var consumedIds = columns.Rent<Guid?>(parentCount);
        using var members = columns.Rent<string?>(parentCount);
        using var lapsedInvocations = columns.Rent<Guid?>(parentCount);

        using var eligibleOrds = columns.Rent<int>(eligibleCount);
        using var eligibleIds = columns.Rent<Guid>(eligibleCount);

        using var childOrds = columns.Rent<int>(childCount);
        using var childCallIds = columns.Rent<Guid?>(childCount);
        using var childIndexes = columns.Rent<int?>(childCount);
        using var childItemKeys = columns.Rent<string?>(childCount);
        using var childNames = columns.Rent<string>(childCount);
        using var childVersions = columns.Rent<int>(childCount);
        using var childScopes = columns.Rent<string>(childCount);
        using var childRunIds = columns.Rent<Guid>(childCount);
        using var childDeployments = columns.Rent<string>(childCount);
        using var childDigests = columns.Rent<string>(childCount);
        using var childFormats = columns.Rent<short>(childCount);
        using var childNodes = columns.Rent<string?>(childCount);
        using var childEffectScopes = columns.Rent<string?>(childCount);
        using var childStates = columns.Rent<string>(childCount);
        using var childStaged = columns.Rent<string?>(childCount);
        using var childOrigins = columns.Rent<string?>(childCount);
        using var childInvocations = columns.Rent<Guid>(childCount);
        using var childPools = columns.Rent<string>(childCount);
        using var childSchemas = columns.Rent<string>(childCount);
        using var childLoops = columns.Rent<string?>(childCount);
        using var childCarriers = columns.Rent<string?>(childCount);
        var sides = new KernelSideArrays();

        this.PopulateChildrenParentColumns(
            items, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            workIds.Span, leaseIds.Span, waitKinds.Span, waitIds.Span, nodes.Span, states.Span, loops.Span,
            staged.Span, pools.Span, joinNodes.Span, consumedIds.Span, members.Span, lapsedInvocations.Span, sides);
        bool anyEligible = PopulateEligibleColumns(items, eligibleOrds.Span, eligibleIds.Span);
        bool anyCarrier = this.PopulateFlattenedChildColumns(
            items, childOrds.Span, childCallIds.Span, childIndexes.Span, childItemKeys.Span, childNames.Span,
            childVersions.Span, childScopes.Span, childRunIds.Span, childDeployments.Span, childDigests.Span,
            childFormats.Span, childNodes.Span, childEffectScopes.Span, childStates.Span, childStaged.Span,
            childOrigins.Span, childInvocations.Span, childPools.Span, childSchemas.Span, childLoops.Span, childCarriers.Span);

        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(StartChildrenBatchCallSql));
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
            .Array(NpgsqlDbType.Text, joinNodes)
            .Array(NpgsqlDbType.Uuid, consumedIds)
            .Array(NpgsqlDbType.Text, members)
            .Array(NpgsqlDbType.Uuid, lapsedInvocations)
            .OptionalArray(NpgsqlDbType.Integer, eligibleOrds, anyEligible)
            .OptionalArray(NpgsqlDbType.Uuid, eligibleIds, anyEligible)
            .Array(NpgsqlDbType.Integer, childOrds)
            .Array(NpgsqlDbType.Uuid, childCallIds)
            .Array(NpgsqlDbType.Integer, childIndexes)
            .Array(NpgsqlDbType.Text, childItemKeys)
            .Array(NpgsqlDbType.Text, childNames)
            .Array(NpgsqlDbType.Integer, childVersions)
            .Array(NpgsqlDbType.Text, childScopes)
            .Array(NpgsqlDbType.Uuid, childRunIds)
            .Array(NpgsqlDbType.Text, childDeployments)
            .Array(NpgsqlDbType.Text, childDigests)
            .Array(NpgsqlDbType.Smallint, childFormats)
            .Array(NpgsqlDbType.Text, childNodes)
            .Array(NpgsqlDbType.Text, childEffectScopes)
            .Array(NpgsqlDbType.Text, childStates)
            .Array(NpgsqlDbType.Text, childStaged)
            .Array(NpgsqlDbType.Text, childOrigins)
            .Array(NpgsqlDbType.Uuid, childInvocations)
            .Array(NpgsqlDbType.Text, childPools)
            .Array(NpgsqlDbType.Text, childSchemas)
            .Array(NpgsqlDbType.Text, childLoops)
            .OptionalArray(NpgsqlDbType.Jsonb, childCarriers, anyCarrier)
            .Bool(true)
            .Bool(waitForLock);
        sides.AddTo(cmd, columns);
        AddRecoveryEpoch(cmd, recoveryEpoch);
        return setup.Transfer();
    }

    private static void CountFlattenedChildren(
        ReadOnlySpan<ChildrenStart> items,
        out int eligibleCount,
        out int childCount)
    {
        eligibleCount = 0;
        childCount = 0;
        for (int i = 0; i < items.Length; i++)
        {
            if (items[i].Composition.Eligible is { } eligible)
            {
                eligibleCount += eligible.Count;
            }

            childCount += items[i].Children.Count;
        }
    }

    private void PopulateChildrenParentColumns(
        ReadOnlySpan<ChildrenStart> items,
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
        Span<string?> joinNodes,
        Span<Guid?> consumedIds,
        Span<string?> members,
        Span<Guid?> lapsedInvocations,
        KernelSideArrays sides)
    {
        for (int i = 0; i < items.Length; i++)
        {
            ChildrenStart start = items[i];
            ords[i] = i;
            tenants[i] = start.Parent.Tenant;
            wfNames[i] = start.Parent.WorkflowName;
            wfVers[i] = start.Parent.WorkflowVersion;
            scopes[i] = start.Parent.Scope;
            gens[i] = start.Generation.Value;
            revs[i] = start.Revision.Value;
            workIds[i] = start.Claim?.Work.Value ?? start.CarrierClaim?.Work.Value;
            leaseIds[i] = start.Claim?.Lease.Value ?? start.CarrierClaim?.Lease.Value;
            waitKinds[i] = start.Composition.Kind;
            waitIds[i] = start.Composition.Visit.Value;
            nodes[i] = start.Node;
            states[i] = start.StateJson;
            loops[i] = start.LoopsJson;
            staged[i] = start.StagedJson ?? string.Empty;
            pools[i] = start.Pool ?? this.DefaultPool;
            joinNodes[i] = start.Composition.JoinNode;
            consumedIds[i] = start.Consumed?.Value;
            members[i] = start.MembersJson;
            lapsedInvocations[i] = start.LapsedCarrier?.Value;
            sides.Add(i, start.SideRecords);
        }
    }

    private static bool PopulateEligibleColumns(
        ReadOnlySpan<ChildrenStart> items,
        Span<int> eligibleOrds,
        Span<Guid> eligibleIds)
    {
        bool anyEligible = false;
        int cursor = 0;
        for (int i = 0; i < items.Length; i++)
        {
            if (items[i].Composition.Eligible is not { } eligible)
            {
                continue;
            }

            anyEligible = true;
            cursor = WriteParentEligibleIds(i, eligible, eligibleOrds, eligibleIds, cursor);
        }

        return anyEligible;
    }

    private static int WriteParentEligibleIds(
        int parentOrd,
        IReadOnlyList<ChildCallId> eligible,
        Span<int> eligibleOrds,
        Span<Guid> eligibleIds,
        int cursor)
    {
        for (int j = 0; j < eligible.Count; j++)
        {
            eligibleOrds[cursor] = parentOrd;
            eligibleIds[cursor] = eligible[j].Value;
            cursor++;
        }

        return cursor;
    }

    private bool PopulateFlattenedChildColumns(
        ReadOnlySpan<ChildrenStart> items,
        Span<int> childOrds,
        Span<Guid?> callIds,
        Span<int?> indexes,
        Span<string?> itemKeys,
        Span<string> names,
        Span<int> versions,
        Span<string> scopes,
        Span<Guid> runIds,
        Span<string> deployments,
        Span<string> digests,
        Span<short> formats,
        Span<string?> nodes,
        Span<string?> effectScopes,
        Span<string> states,
        Span<string?> staged,
        Span<string?> origins,
        Span<Guid> invocations,
        Span<string> pools,
        Span<string> schemas,
        Span<string?> loops,
        Span<string?> carriers)
    {
        bool anyCarrier = false;
        int cursor = 0;
        for (int i = 0; i < items.Length; i++)
        {
            string parentPool = items[i].Pool ?? this.DefaultPool;
            cursor = WriteParentChildrenRows(
                i, parentPool, items[i].Children, childOrds, callIds, indexes, itemKeys, names, versions,
                scopes, runIds, deployments, digests, formats, nodes, effectScopes, states, staged, origins,
                invocations, pools, schemas, loops, carriers, cursor, ref anyCarrier);
        }

        return anyCarrier;
    }

    private static int WriteParentChildrenRows(
        int parentOrd,
        string parentPool,
        IReadOnlyList<ChildRunStart> runs,
        Span<int> childOrds,
        Span<Guid?> callIds,
        Span<int?> indexes,
        Span<string?> itemKeys,
        Span<string> names,
        Span<int> versions,
        Span<string> scopes,
        Span<Guid> runIds,
        Span<string> deployments,
        Span<string> digests,
        Span<short> formats,
        Span<string?> nodes,
        Span<string?> effectScopes,
        Span<string> states,
        Span<string?> staged,
        Span<string?> origins,
        Span<Guid> invocations,
        Span<string> pools,
        Span<string> schemas,
        Span<string?> loops,
        Span<string?> carriers,
        int cursor,
        ref bool anyCarrier)
    {
        for (int j = 0; j < runs.Count; j++)
        {
            ChildRunStart child = runs[j];
            childOrds[cursor] = parentOrd;
            callIds[cursor] = child.Call?.Value;
            indexes[cursor] = child.ArmIndex;
            itemKeys[cursor] = child.ItemKey;
            names[cursor] = child.Run.WorkflowName;
            versions[cursor] = child.Run.WorkflowVersion;
            scopes[cursor] = child.Run.Scope;
            runIds[cursor] = child.RunId;
            deployments[cursor] = child.DeploymentId;
            digests[cursor] = child.GraphDigest;
            formats[cursor] = child.Format;
            nodes[cursor] = child.Node;
            effectScopes[cursor] = child.EffectScope;
            states[cursor] = child.StateJson;
            staged[cursor] = child.StagedJson;
            origins[cursor] = child.OriginJson;
            invocations[cursor] = child.Invocation.Value;
            pools[cursor] = child.Pool ?? parentPool;
            schemas[cursor] = child.StateSchema;
            loops[cursor] = child.LoopsJson;
            carriers[cursor] = child.Carrier?.Json;
            anyCarrier |= child.Carrier is not null;
            cursor++;
        }

        return cursor;
    }

    /// <summary>Sends one composition as a call and a transaction of its own, or in the transaction of the caller.</summary>
    private async ValueTask<ChildrenStartResult> SendChildrenStartAsync(ChildrenStart start, CancellationToken cancellationToken)
    {
        using var singleLease = Bifrost.Buffers.PooledArrayLease<ChildrenStart>.Rent(1);
        singleLease.Span[0] = start;
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = this.CreateChildrenStartBatchCommand(
            singleLease.Span[..1], start.WaitForLock, start.RecoveryEpoch, columns);
        HashSet<string>? targetBuckets = null;
        if (this.IsBucketFencingActive)
        {
            targetBuckets = new HashSet<string>(start.Children.Count + 1, StringComparer.Ordinal);
            this.AddTargetBuckets(start, targetBuckets);
        }

        try
        {
            return await this.CallAsync(cmd, start.CallerTransaction, ReadSingleChildrenStartAsync, cancellationToken, targetBuckets);
        }
        catch (PostgresException exception) when (exception.SqlState == ChildExistsSqlState)
        {
            return new StoredChildrenStartResult(WaitInputCode.Conflict, default, null, null);
        }
        catch (PostgresException exception) when (exception.SqlState == ChildNotSettledSqlState)
        {
            return new StoredChildrenStartResult(WaitInputCode.Stale, default, null, null);
        }
        catch (PostgresException exception) when (exception.SqlState == CarrierRefusedSqlState)
        {
            return new StoredChildrenStartResult(WaitInputCode.Busy, default, null, null);
        }
        catch (PostgresException exception) when (IsItemFault(exception))
        {
            return new StoredChildrenStartResult(
                WaitInputCode.Invalid, default, null, new WaitInvalid($"The database refused the start of the children with SQLSTATE {exception.SqlState}."));
        }
    }

    private static async ValueTask<ChildrenStartResult> ReadSingleChildrenStartAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("start_children_batch_v1 returned no row.");
        }

        return ReadChildrenStartRow(PgRowReader.Over(reader));
    }

    private static async ValueTask ReadChildrenStartBatchAsync(
        NpgsqlDataReader reader,
        Memory<ChildrenStartResult> outputs,
        CancellationToken cancellationToken)
    {
        int received = 0;
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            outputs.Span[ord] = ReadChildrenStartRow(row);
            received++;
        }

        if (received != outputs.Length)
        {
            throw new InvalidOperationException($"start_children_batch_v1 returned {received} rows for {outputs.Length} parents.");
        }
    }

    private static ChildrenStartResult ReadChildrenStartRow(PgRowReader row)
    {
        WaitInputCode code = ReadCode(row.Int16(1));
        RunRevision? revision = row.Int32OrNull(2) is { } rev ? RunRevision.From(rev) : null;
        DateTimeOffset now = row.DateTimeOffsetOrNull(3) ?? default;
        var facts = new WaitInputFacts(null, revision, now, null, null);
        if (code != WaitInputCode.Applied)
        {
            return new StoredChildrenStartResult(
                code, facts, null, code == WaitInputCode.Invalid ? new WaitInvalid("The database could not read the start of the children.") : null);
        }

        if (revision is not { } applied)
        {
            throw new InvalidOperationException("start_children_batch_v1 started children and returned no revision.");
        }

        return new StoredChildrenStartResult(code, facts, new StartedChildren(applied, now, row.Int32(4)), null);
    }

    /// <summary>
    /// What a parent waits for after <see cref="StartChildrenAsync"/>: its children, or the join of its fork arms. The set
    /// is closed: the constructor is private, and each kind has one factory.
    /// </summary>
    internal sealed class Composition
    {
        private Composition(short kind, VisitId visit)
        {
            this.Kind = kind;
            this.Visit = RequireVisit(visit);
        }

        /// <summary>Gets the wait kind of the function: 7 for children, 8 for a fork.</summary>
        internal short Kind { get; }

        /// <summary>Gets the call id of a single child, the id of a child set, or the barrier id.</summary>
        internal VisitId Visit { get; }

        /// <summary>Gets the join node of a fork, or null.</summary>
        internal string? JoinNode { get; private init; }

        /// <summary>Gets the calls of a child set that can win it, or null for a single child.</summary>
        internal IReadOnlyList<ChildCallId>? Eligible { get; private init; }

        /// <summary>The children of a subworkflow node. A set has a wait id and the calls that can win it.</summary>
        /// <param name="wait">The call id of a single child, or the id of the child set.</param>
        /// <param name="eligible">The calls that can win a child set, or null for a single child.</param>
        internal static Composition Children(VisitId wait, IReadOnlyList<ChildCallId>? eligible = null) =>
            new(WaitKindChildren, wait) { Eligible = eligible };

        /// <summary>The arms of a fork, which the join node merges.</summary>
        internal static Composition Fork(VisitId barrier, string joinNode)
        {
            ArgumentException.ThrowIfNullOrEmpty(joinNode);
            return new(WaitKindFork, barrier) { JoinNode = joinNode };
        }
    }

    /// <summary>
    /// One planned child or arm of <see cref="StartChildrenAsync"/>. A child has its call id; an arm has its index. The
    /// host plans the first node, the state and the pool before the call.
    /// </summary>
    internal sealed record ChildRunStart
    {
        private ChildRunStart()
        {
        }

        /// <summary>Gets the key of the new run. Its tenant is the tenant of the parent.</summary>
        internal RunKey Run { get; private init; }

        /// <summary>Gets the run id of the new run.</summary>
        internal Guid RunId { get; private init; }

        /// <summary>Gets the call id of a child, or null for an arm.</summary>
        internal ChildCallId? Call { get; private init; }

        /// <summary>Gets the index of an arm, or null for a child.</summary>
        internal int? ArmIndex { get; private init; }

        /// <summary>Gets the item key of a member of a child set, or null.</summary>
        internal string? ItemKey { get; private init; }

        /// <summary>Gets the invocation of the start queue row.</summary>
        internal InvocationId Invocation { get; private init; }

        /// <summary>Gets the deployment of the new run.</summary>
        internal required string DeploymentId { get; init; }

        /// <summary>Gets the graph digest of the new run.</summary>
        internal required string GraphDigest { get; init; }

        /// <summary>Gets the program format of the new run.</summary>
        internal short Format { get; init; }

        /// <summary>Gets the first node of the new run, or null.</summary>
        internal string? Node { get; init; }

        /// <summary>Gets the effect scope of the first node, or null.</summary>
        internal string? EffectScope { get; init; }

        /// <summary>Gets the state of the first checkpoint.</summary>
        internal required string StateJson { get; init; }

        /// <summary>Gets the loop counters of the first checkpoint as JSON, or null for none.</summary>
        internal string? LoopsJson { get; init; }

        /// <summary>Gets the staged dispatch of the first node as JSON, or null.</summary>
        internal string? StagedJson { get; init; }

        /// <summary>Gets the origin of the new run as JSON, or null.</summary>
        internal string? OriginJson { get; init; }

        /// <summary>Gets the pool of the start queue row, or null for the pool of the parent.</summary>
        internal string? Pool { get; init; }

        /// <summary>Gets the state schema of a child, which its link records.</summary>
        internal string StateSchema { get; init; } = string.Empty;

        /// <summary>
        /// Gets the allocator intent of the first dispatch of the new run when its pool needs a carrier, or null (task 4.1,
        /// DR-8). The run then gets that intent and its pending row in the commit, and no start queue row.
        /// </summary>
        internal CarrierIntent? Carrier { get; init; }

        /// <summary>
        /// Gets the dispatch of the first position of the new run, or null for a first position that is not a dispatch. The
        /// host builds <see cref="Carrier"/> from it when the pool of that dispatch needs a carrier. It is not sent.
        /// </summary>
        internal Bifrost.Execution.Continuation.DispatchIntent? FirstDispatch { get; init; }

        /// <summary>A child of a subworkflow node.</summary>
        internal static ChildRunStart Child(RunKey run, Guid runId, ChildCallId call, InvocationId invocation, string deploymentId, string graphDigest, string stateJson, string? itemKey = null) =>
            new()
            {
                Run = run,
                RunId = RequireId(runId, nameof(runId)),
                Call = RequireCall(call),
                Invocation = RequireInvocation(invocation),
                ItemKey = itemKey,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                StateJson = stateJson,
            };

        /// <summary>An arm of a fork.</summary>
        internal static ChildRunStart Arm(RunKey run, Guid runId, int armIndex, InvocationId invocation, string deploymentId, string graphDigest, string stateJson)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(armIndex);
            return new()
            {
                Run = run,
                RunId = RequireId(runId, nameof(runId)),
                ArmIndex = armIndex,
                Invocation = RequireInvocation(invocation),
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                StateJson = stateJson,
            };
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the child, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.ItemKey) || HasNul(this.DeploymentId) || HasNul(this.GraphDigest) || HasNul(this.Node) || HasNul(this.EffectScope)
                || HasNul(this.Pool) || HasNul(this.StateSchema))
            {
                return "A child has text with the NUL character.";
            }

            if (!IsStorableJson(this.StateJson)
                || (this.StagedJson is { Length: > 0 } stagedJson && !IsStorableJson(stagedJson))
                || (this.LoopsJson is { Length: > 0 } loopsJson && !IsStorableJson(loopsJson))
                || (this.OriginJson is { Length: > 0 } originJson && !IsStorableJson(originJson)))
            {
                return "A child has JSON that PostgreSQL cannot store.";
            }

            return null;
        }

        private static ChildCallId RequireCall(ChildCallId call)
        {
            RequireId(call.Value, nameof(call));
            return call;
        }

        private static InvocationId RequireInvocation(InvocationId invocation)
        {
            RequireId(invocation.Value, nameof(invocation));
            return invocation;
        }
    }

    /// <summary>The command of <see cref="StartChildrenAsync"/>: the parent, the expected claim, the composition and the children.</summary>
    internal sealed record ChildrenStart
    {
        /// <summary>Gets the parent run.</summary>
        internal required RunKey Parent { get; init; }

        /// <summary>Gets the generation that the caller expects.</summary>
        internal required RunGeneration Generation { get; init; }

        /// <summary>Gets the revision that the caller expects.</summary>
        internal required RunRevision Revision { get; init; }

        /// <summary>Gets the step lease that the caller holds, or null for a run that holds no lease.</summary>
        internal StepLeaseClaim? Claim { get; init; }

        /// <summary>
        /// Gets the carrier lease that the caller holds for a carried step, or null (task 4.1, DR-8). The claim is then the
        /// open allocator intent of the generation scope with that work and lease, and the commit completes that intent.
        /// </summary>
        internal CarrierLeaseClaim? CarrierClaim { get; init; }

        /// <summary>Gets the lapsed carrier invocation settled atomically with this composition start, or null.</summary>
        internal InvocationId? LapsedCarrier { get; init; }

        /// <summary>Gets what the parent waits for.</summary>
        internal required Composition Composition { get; init; }

        /// <summary>Gets the subworkflow or fork node at which the parent waits.</summary>
        internal required string Node { get; init; }

        /// <summary>Gets the state of the new checkpoint of the parent.</summary>
        internal required string StateJson { get; init; }

        /// <summary>Gets the loop counters of the new checkpoint of the parent.</summary>
        internal string LoopsJson { get; init; } = "{}";

        /// <summary>Gets the staged dispatch of the parent as JSON, or null.</summary>
        internal string? StagedJson { get; init; }

        /// <summary>Gets the pool of the parent wake, or null for the pool of this kernel.</summary>
        internal string? Pool { get; init; }

        /// <summary>Gets the planned children or arms. A start has at least one. A refill of a child set can have none.</summary>
        internal required IReadOnlyList<ChildRunStart> Children { get; init; }

        /// <summary>
        /// Gets the settled member that a refill of an open child set consumes, or null for a first start. With it the
        /// call is the transition of a waiting parent: the claim is the expected revision, and the parent holds no lease.
        /// </summary>
        internal ChildCallId? Consumed { get; init; }

        /// <summary>Gets the member list that the wait row of a child set keeps for inspection, as JSON, or null.</summary>
        internal string? MembersJson { get; init; }

        /// <summary>Gets a value indicating whether the call waits for a locked row. If not, a locked row gives <c>Busy</c>.</summary>
        internal bool WaitForLock { get; init; } = true;

        /// <summary>Gets the rows that commit with the transition.</summary>
        internal IReadOnlyList<KernelSideRecord> SideRecords { get; init; } = [];

        /// <summary>Gets the recovery epoch that the caller saw, or null.</summary>
        internal RecoveryEpochClaim? RecoveryEpoch { get; init; }

        /// <summary>Gets the transaction of a caller that owns the commit, or null for a call that is its own transaction.</summary>
        internal NpgsqlTransaction? CallerTransaction { get; init; }

        /// <summary>Fails for a command that no caller can mean.</summary>
        internal void Validate()
        {
            ArgumentNullException.ThrowIfNull(this.Composition);
            ArgumentNullException.ThrowIfNull(this.Children);
            ArgumentException.ThrowIfNullOrEmpty(this.Node);
            ArgumentNullException.ThrowIfNull(this.StateJson);
            if (this.Parent.Tenant is null || this.Generation.Value < 1 || this.Revision.Value < 0)
            {
                throw new ArgumentException("A start of children needs a parent key, a generation and a revision.");
            }

            if (this.Revision.Value == 0 && (this.CallerTransaction is null || this.Claim is not null || this.CarrierClaim is not null || this.LapsedCarrier is not null))
            {
                throw new ArgumentException("Only the transaction that seeded a run starts its first children, and it holds no lease.");
            }

            if (this.LapsedCarrier is { } lapsed)
            {
                if (this.Claim is not null || this.CarrierClaim is not null || this.Consumed is not null)
                {
                    throw new ArgumentException("A lapsed carrier holds no active lease claim and consumes no open child.");
                }

                RequireId(lapsed.Value, nameof(this.LapsedCarrier));
            }

            if (this.CarrierClaim is { } carrier)
            {
                if (this.Claim is not null || this.Consumed is not null)
                {
                    throw new ArgumentException("A step holds a kernel lease or a carrier lease, and a refill of a child set holds neither.");
                }

                RequireId(carrier.Work.Value, nameof(this.CarrierClaim));
                RequireId(carrier.Lease.Value, nameof(this.CarrierClaim));
            }

            foreach (ChildRunStart child in this.Children)
            {
                if (child.Carrier is { } childCarrier &&
                    (child.Node is null || childCarrier.Request.InvocationId != child.Invocation.Value || childCarrier.Request.Tenant != this.Parent.Tenant ||
                     childCarrier.Request.Generation != 1 || childCarrier.Request.Pool != (child.Pool ?? this.Pool)))
                {
                    throw new ArgumentException("The carrier of a child is the intent of its first dispatch: its invocation, the tenant, generation 1 and its pool.");
                }
            }

            if (this.Claim is { } claim)
            {
                RequireId(claim.Work.Value, nameof(this.Claim));
                RequireId(claim.Lease.Value, nameof(this.Claim));
            }

            if (this.Consumed is { } consumed)
            {
                RequireId(consumed.Value, nameof(this.Consumed));
                if (this.Claim is not null || this.Composition.Kind != WaitKindChildren || this.Composition.Eligible is null)
                {
                    throw new ArgumentException("A refill is the transition of a parent that waits for a child set and holds no lease.");
                }
            }
            else if (this.Children.Count == 0)
            {
                throw new ArgumentException("A start of children needs at least one child.");
            }

            foreach (ChildRunStart child in this.Children)
            {
                ArgumentNullException.ThrowIfNull(child);
                if (child.Run.Tenant is null || !string.Equals(child.Run.Tenant, this.Parent.Tenant, StringComparison.Ordinal))
                {
                    throw new ArgumentException("A child runs in the tenant of its parent.");
                }

                if ((this.Composition.Kind == WaitKindFork) != (child.ArmIndex is not null))
                {
                    throw new ArgumentException("A fork starts arms, and a subworkflow node starts children.");
                }
            }
        }

        /// <summary>Returns the reason for which PostgreSQL cannot store the start, or null.</summary>
        internal string? FindFault()
        {
            if (HasNul(this.Node) || HasNul(this.StateJson) || HasNul(this.LoopsJson) || HasNul(this.StagedJson) || HasNul(this.Pool)
                || HasNul(this.Composition.JoinNode))
            {
                return "The start of the children has text with the NUL character.";
            }

            if (this.MembersJson is { Length: > 0 } members && !IsStorableJson(members))
            {
                return "The start of the children has a member list that PostgreSQL cannot store.";
            }

            foreach (KernelSideRecord record in this.SideRecords)
            {
                if (record.FindFault() is { } fault)
                {
                    return fault;
                }
            }

            foreach (ChildRunStart child in this.Children)
            {
                if (child.FindFault() is { } fault)
                {
                    return fault;
                }
            }

            return null;
        }
    }

    /// <summary>The data of children that started.</summary>
    /// <param name="Revision">The revision of the parent after the transition.</param>
    /// <param name="Now">The clock sample of the function.</param>
    /// <param name="Started">The number of new runs.</param>
    internal sealed record StartedChildren(RunRevision Revision, DateTimeOffset Now, int Started);

    /// <summary>
    /// The result of <see cref="StartChildrenAsync"/>: one of eight cases (U-19). A consumer handles each case through
    /// <see cref="Match{T}"/>.
    /// </summary>
    [ClosedOutcome]
    internal abstract class ChildrenStartResult
    {
        private protected ChildrenStartResult()
        {
        }

        /// <summary>Gets the result code, for logs and tests. Decide with <see cref="Match{T}"/>.</summary>
        internal abstract WaitInputCode Code { get; }

        /// <summary>Calls the function of the case of this result. Each case has one function, and none is optional.</summary>
        /// <typeparam name="T">The type of the answer.</typeparam>
        /// <returns>The answer of the function of the case.</returns>
        internal abstract T Match<T>(
            Func<StartedChildren, T> applied,
            Func<WaitInputFacts, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> conflict,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInvalid, T> invalid);
    }

    /// <summary>The one implementation of <see cref="ChildrenStartResult"/>. It is private, so only the kernel makes a result.</summary>
    private sealed class StoredChildrenStartResult(WaitInputCode code, WaitInputFacts facts, StartedChildren? started, WaitInvalid? reason)
        : ChildrenStartResult
    {
        internal override WaitInputCode Code => code;

        internal override T Match<T>(
            Func<StartedChildren, T> applied,
            Func<WaitInputFacts, T> stale,
            Func<WaitInputFacts, T> busy,
            Func<WaitInputFacts, T> conflict,
            Func<WaitInputFacts, T> notFound,
            Func<WaitInputFacts, T> superseded,
            Func<WaitInputFacts, T> terminal,
            Func<WaitInvalid, T> invalid) => code switch
            {
                WaitInputCode.Applied => applied(started ?? throw new InvalidOperationException("An applied start of children has no data.")),
                WaitInputCode.Stale => stale(facts),
                WaitInputCode.Busy => busy(facts),
                WaitInputCode.Conflict => conflict(facts),
                WaitInputCode.NotFound => notFound(facts),
                WaitInputCode.Superseded => superseded(facts),
                WaitInputCode.Terminal => terminal(facts),
                WaitInputCode.Invalid => invalid(reason ?? throw new InvalidOperationException("An invalid start of children has no reason.")),
                WaitInputCode.Duplicate or WaitInputCode.DecidedNotAdvanced or WaitInputCode.Buffered or WaitInputCode.WaitingForDecision
                    or WaitInputCode.Forbidden or WaitInputCode.Expired or WaitInputCode.NotDue =>
                    throw new InvalidOperationException($"start_children_v1 does not return the result {code}."),
                _ => throw new InvalidOperationException($"The result code {code} has no case."),
            };
    }
}
