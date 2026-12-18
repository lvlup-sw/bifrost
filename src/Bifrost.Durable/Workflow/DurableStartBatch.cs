// =============================================================================
// <copyright file="DurableStartBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed record ProducerStartBatchRequest(
    DurableCoordinator Coordinator,
    WorkflowTransactions Transactions,
    RemoteJobPrincipal Principal,
    JobKeyV1 Job,
    VersionedKey Key,
    string StateSchema,
    JsonElement State,
    string DeliveryKey,
    DurableWorkflowStartGrant Grant,
    Guid Delivery,
    string Scope,
    ActivationManifest Activation,
    WorkflowRunIdentity Run,
    Guid RunDocumentId,
    WorkflowProducerOrigin Origin,
    CancellationToken CancellationToken,
    bool FreshOnly = false);

/// <summary>A settled run's carrier allocator row and the pool its slot returns to.</summary>
internal readonly record struct CarrierRelease(CompleteLeaseBatchEntry Entry, string Pool);

internal sealed partial class DurableStartBatch(ILogger<DurableStartBatch>? logger = null)
{
    private const int DefaultMaxBatchSize = 32;

    // Two lanes: one prepares its batch (generations, planning) while the other holds the pool row through its commit.
    private const int StartLanes = 2;
    private static readonly TimeSpan ReleaseRetryBackoff = TimeSpan.FromMilliseconds(25);
    private readonly Lock gate = new();
    private readonly SemaphoreSlim flushConcurrency = new(StartLanes, StartLanes);
    private List<Entry>? collecting;
    private int activeSubmissions;
    private List<CarrierRelease>? pendingReleases;
    private WorkflowTransactions? releaseTransactions;
    private bool releaseFlushQueued;

    /// <summary>
    /// Queues settled runs' carrier rows for release. The next start transaction releases them before it admits, so the one
    /// start lane is the only in-process writer of the pool counters and settlement never waits behind an admission commit.
    /// With no start in flight, a release-only transaction runs.
    /// </summary>
    internal void SubmitCarrierReleases(WorkflowTransactions transactions, List<CarrierRelease> releases)
    {
        lock (this.gate)
        {
            (this.pendingReleases ??= new List<CarrierRelease>(releases.Count)).AddRange(releases);
            this.releaseTransactions = transactions;
        }

        this.KickReleaseFlushIfIdle();
    }

    private void KickReleaseFlushIfIdle()
    {
        bool kick = false;
        lock (this.gate)
        {
            if (this.pendingReleases is { Count: > 0 } && !this.releaseFlushQueued && this.collecting is null)
            {
                this.releaseFlushQueued = true;
                kick = true;
            }
        }

        if (kick)
        {
            _ = this.FlushReleasesAsync();
        }
    }

    private List<CarrierRelease>? TakeReleases()
    {
        lock (this.gate)
        {
            var taken = this.pendingReleases;
            this.pendingReleases = null;
            return taken;
        }
    }

    private void RequeueReleases(List<CarrierRelease> releases)
    {
        lock (this.gate)
        {
            if (this.pendingReleases is { } pending)
            {
                pending.AddRange(releases);
            }
            else
            {
                this.pendingReleases = releases;
            }
        }
    }

    internal static CompleteLeaseBatchEntry[] ReleaseEntries(List<CarrierRelease> releases)
    {
        var entries = new CompleteLeaseBatchEntry[releases.Count];
        for (int i = 0; i < releases.Count; i++)
        {
            entries[i] = releases[i].Entry;
        }

        return entries;
    }

    internal static async Task ReleaseCarriersAsync(
        WorkflowTransactionContext context,
        List<CarrierRelease> releases,
        CancellationToken cancellationToken)
    {
        await PostgresAllocator.CompleteLeaseBatchAsync(context.Transaction, ReleaseEntries(releases), cancellationToken);
        StageReleaseWakes(context, releases);
    }

    internal static void StageReleaseWakes(WorkflowTransactionContext context, List<CarrierRelease> releases)
    {
        context.StagePoolWake(releases[0].Pool);
        for (int i = 1; i < releases.Count; i++)
        {
            if (!string.Equals(releases[i].Pool, releases[i - 1].Pool, StringComparison.Ordinal))
            {
                context.StagePoolWake(releases[i].Pool);
            }
        }
    }

    private async Task FlushReleasesAsync()
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        await this.flushConcurrency.WaitAsync();
        bool ownsPermit = true;
        bool retryDelay = false;
        List<CarrierRelease>? releases = null;
        try
        {
            WorkflowTransactions? transactions;
            lock (this.gate)
            {
                this.releaseFlushQueued = false;
                releases = this.pendingReleases;
                this.pendingReleases = null;
                transactions = this.releaseTransactions;
            }

            if (releases is null || transactions is null)
            {
                return;
            }

            var first = releases[0].Entry.Address;
            await transactions.ExecuteScopedAsync(
                ExecutionTransaction.Outcome,
                first.InvocationId,
                null,
                new(first.Tenant, first.Scope),
                async (context, ct) =>
                {
                    await ReleaseCarriersAsync(context, releases, ct);
                    return true;
                },
                CancellationToken.None);
            releases = null;
        }
        catch (ObjectDisposedException error)
        {
            if (logger is not null)
            {
                LogCarrierReleaseDisposed(logger, error);
            }
        }
        catch (Exception error) when (releases is not null)
        {
            if (logger is not null)
            {
                LogCarrierReleaseFlushFailure(logger, releases.Count, error);
            }

            this.RequeueReleases(releases);
            retryDelay = true;
        }
        finally
        {
            if (ownsPermit)
            {
                ownsPermit = false;
                this.flushConcurrency.Release();
            }

            if (retryDelay)
            {
                await Task.Delay(ReleaseRetryBackoff);
            }

            this.KickReleaseFlushIfIdle();
        }
    }

    public Task<WorkflowStartResult?> SubmitAsync(ProducerStartBatchRequest request)
    {
        if (request.CancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<WorkflowStartResult?>(request.CancellationToken);
        }

        Interlocked.Increment(ref this.activeSubmissions);
        var reply = new TaskCompletionSource<WorkflowStartResult?>(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = reply.Task.ContinueWith(
            _ => Interlocked.Decrement(ref this.activeSubmissions),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        var entry = new Entry(request, reply);
        bool startFlush = false;
        List<Entry>? batchToFlush = null;
        lock (this.gate)
        {
            if (this.collecting is not { } group ||
                !request.Transactions.SharesBoundary(group[0].Request.Transactions) ||
                ContainsScopeOrDelivery(group, request.Principal.TenantId, request.Scope, request.Delivery))
            {
                var nextGroup = new List<Entry>(16) { entry };
                this.collecting = nextGroup;
                batchToFlush = nextGroup;
                startFlush = true;
            }
            else
            {
                group.Add(entry);
                if (group.Count >= DefaultMaxBatchSize)
                {
                    this.collecting = null;
                }
            }
        }

        if (startFlush)
        {
            _ = this.FlushAsync(batchToFlush!);
        }

        return reply.Task;
    }

    private static bool ContainsScopeOrDelivery(List<Entry> group, string tenant, string scope, Guid delivery)
    {
        for (int i = 0; i < group.Count; i++)
        {
            var r = group[i].Request;
            if (r.Delivery == delivery ||
                (string.Equals(r.Principal.TenantId, tenant, StringComparison.Ordinal) &&
                 string.Equals(r.Scope, scope, StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsDeliveryUniqueViolation(Exception error)
    {
        for (Exception? current = error; current is not null; current = current.InnerException)
        {
            if (current is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation } pg &&
                pg.ConstraintName is { } constraint &&
                (constraint.Contains("workflowdeliverydocument", StringComparison.OrdinalIgnoreCase) ||
                 string.Equals(constraint, "workflow_delivery_receipt_pkey", StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static int CompareEntries(Entry left, Entry right)
    {
        int t = StringComparer.Ordinal.Compare(left.Request.Principal.TenantId, right.Request.Principal.TenantId);
        if (t != 0)
        {
            return t;
        }

        int s = StringComparer.Ordinal.Compare(left.Request.Scope, right.Request.Scope);
        if (s != 0)
        {
            return s;
        }

        return left.Request.Delivery.CompareTo(right.Request.Delivery);
    }

    private async Task FlushAsync(List<Entry> entries)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        await this.flushConcurrency.WaitAsync();
        bool ownsPermit = true;
        try
        {
            lock (this.gate)
            {
                if (ReferenceEquals(this.collecting, entries))
                {
                    this.collecting = null;
                }
            }

            for (int i = entries.Count - 1; i >= 0; i--)
            {
                var ct = entries[i].Request.CancellationToken;
                if (ct.IsCancellationRequested)
                {
                    entries[i].Reply.TrySetCanceled(ct);
                    entries.RemoveAt(i);
                }
            }

            if (entries.Count == 0)
            {
                return;
            }

            if (entries.Count > 1)
            {
                entries.Sort(CompareEntries);
            }

            var first = entries[0].Request;
            CancellationToken batchCt = entries.Count == 1 ? first.CancellationToken : CancellationToken.None;
            List<Entry>? splitEntries = null;
            var releases = first.Transactions.FastPathEnabled ? this.TakeReleases() : null;
            try
            {
                var results = await first.Transactions.ExecuteScopedAsync(
                    ExecutionTransaction.Request,
                    first.Delivery,
                    null,
                    new(first.Principal.TenantId, first.Scope),
                    async (context, ct) =>
                    {
                        var staged = await first.Coordinator.StageProducerStartBatchInTransactionAsync(
                            context,
                            entries.Select(e => e.Request).ToArray(),
                            ct,
                            releases);
                        ThrowIfCallerCanceled(entries);
                        return staged;
                    },
                    batchCt);
                releases = null;

                for (int i = 0; i < entries.Count; i++)
                {
                    entries[i].Reply.SetResult(results[i]);
                }
            }
            catch (Exception error)
            {
                if (releases is not null)
                {
                    this.RequeueReleases(releases);
                    releases = null;
                }

                if (entries.Count > 1 && error is not WorkflowCommitUncertainException && error is not OperationCanceledException)
                {
                    splitEntries = entries;
                }
                else if (entries.Count == 1 && IsDeliveryUniqueViolation(error))
                {
                    try
                    {
                        if (first.FreshOnly)
                        {
                            entries[0].Reply.SetResult(null);
                        }
                        else
                        {
                            var fallback = await first.Transactions.ExecuteScopedAsync(
                                ExecutionTransaction.Request,
                                first.Delivery,
                                null,
                                new(first.Principal.TenantId, first.Scope),
                                (ctx, ct) => first.Coordinator.StageProducerStartFromBatchFallbackAsync(ctx, first, ct, allowFastScope: false),
                                batchCt);
                            entries[0].Reply.SetResult(fallback);
                        }
                    }
                    catch (OperationCanceledException canceled)
                    {
                        entries[0].Reply.SetCanceled(canceled.CancellationToken);
                    }
                    catch (Exception fallbackError)
                    {
                        entries[0].Reply.SetException(fallbackError);
                    }
                }
                else
                {
                    foreach (var entry in entries)
                    {
                        if (error is OperationCanceledException canceled)
                        {
                            entry.Reply.SetCanceled(canceled.CancellationToken);
                        }
                        else if (error is WorkflowCommitUncertainException && entry.Request.Delivery != first.Delivery)
                        {
                            entry.Reply.SetException(new WorkflowCommitUncertainException(ExecutionTransaction.Request, entry.Request.Delivery, error));
                        }
                        else
                        {
                            entry.Reply.SetException(error);
                        }
                    }
                }
            }

            if (splitEntries is not null)
            {
                ownsPermit = false;
                this.flushConcurrency.Release();
                foreach (var entry in splitEntries)
                {
                    await this.FlushAsync([entry]);
                }

                return;
            }
        }
        finally
        {
            if (ownsPermit)
            {
                this.flushConcurrency.Release();
            }

            this.KickReleaseFlushIfIdle();
        }
    }

    /// <summary>
    /// Checks every caller's token at the commit point of the shared start transaction. A lone caller gets its
    /// cancellation. In a shared batch the transaction is abandoned and split, so each start is retried alone and a caller
    /// that canceled before commit never receives an accepted start.
    /// </summary>
    private static void ThrowIfCallerCanceled(List<Entry> entries)
    {
        if (entries.Count == 1)
        {
            entries[0].Request.CancellationToken.ThrowIfCancellationRequested();
            return;
        }

        for (int i = 0; i < entries.Count; i++)
        {
            if (entries[i].Request.CancellationToken.IsCancellationRequested)
            {
                throw new BatchCallerCanceledException();
            }
        }
    }

    [LoggerMessage(EventId = 1216, Level = LogLevel.Warning, Message = "Carrier release flush failed for {Count} settled workflow carriers; requeued for retry.")]
    private static partial void LogCarrierReleaseFlushFailure(ILogger logger, int count, Exception error);

    [LoggerMessage(EventId = 1217, Level = LogLevel.Debug, Message = "Carrier release flush stopped because the workflow data source was disposed.")]
    private static partial void LogCarrierReleaseDisposed(ILogger logger, Exception error);

    private sealed class BatchCallerCanceledException() : Exception("A caller canceled before the shared start batch committed.");

    private sealed record Entry(ProducerStartBatchRequest Request, TaskCompletionSource<WorkflowStartResult?> Reply);
}

public sealed partial class DurableCoordinator
{
    private const string DeleteUnusedFreshGenerationsBatchSql = """
        DELETE FROM bifrost_allocation.generation AS g
        USING unnest($1::text[], $2::text[]) AS u(tenant, scope)
        WHERE g.tenant = u.tenant AND g.scope = u.scope AND g.generation = 1
          AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i WHERE i.tenant = g.tenant AND i.scope = g.scope)
        """;

    /// <remarks>Release settled carriers before admitting their replacements in the same round trip. The new run supplies the first continuation.</remarks>
    internal async Task<WorkflowStartResult?[]> StageProducerStartBatchInTransactionAsync(
        WorkflowTransactionContext context,
        IReadOnlyList<ProducerStartBatchRequest> items,
        CancellationToken token,
        List<CarrierRelease>? releases = null)
    {
        int count = items.Count;
        var results = new WorkflowStartResult?[count];
        var acquireInputs = new (string LockKey, string Tenant, string Scope)[count];
        for (int i = 0; i < count; i++)
        {
            acquireInputs[i] = ($"workflow-delivery-{items[i].Delivery:N}", items[i].Principal.TenantId, items[i].Scope);
        }

        var acquiredNows = await PostgresAllocator.BatchAcquireFreshProducerGenerationsAsync(
            context.Transaction,
            acquireInputs,
            token);

        var preparedByPool = new SortedDictionary<string, List<PreparedBatchStart>>(StringComparer.Ordinal);
        var fallbackIndices = new List<int>();
        var currentActivation = activations.Current;
        await WorkflowActivationStore.EnsureActivationRecordedAsync(
            context,
            transactions.DataSource,
            transactions.DocumentStore,
            currentActivation.Manifest,
            token);

        for (int i = 0; i < count; i++)
        {
            var req = items[i];
            if (acquiredNows[i] is not { } now)
            {
                if (!req.FreshOnly)
                {
                    fallbackIndices.Add(i);
                }

                continue;
            }

            var inputs = WorkflowActivationInputs.Capture(now, req.Grant.Facts);
            var execution = this.GetExecution(currentActivation, req.Run, inputs, ingressActor: req.Principal.ActorId, workClass: req.Grant.WorkClass);
            var cursor = ResolveCursor(execution, execution.Table.Entry, req.State, ImmutableDictionary<string, int>.Empty);
            if (cursor.Node is null)
            {
                var terminalReceipt = new WorkflowStartReceipt(
                    req.Run.Tenant,
                    req.Run.Scope,
                    req.Run.Generation,
                    req.Job.Service,
                    req.Run.Workflow.Name,
                    req.Run.Workflow.Version,
                    req.Run.GraphDigest,
                    req.Run.ActivationId!);
                var terminalDoc = new WorkflowRunDocument(
                    req.RunDocumentId,
                    req.Run,
                    inputs,
                    string.Empty,
                    string.Empty,
                    cursor.State,
                    1,
                    null,
                    null,
                    null,
                    null,
                    cursor.Iterations)
                {
                    IngressActor = req.Principal.ActorId,
                    ProducerOrigin = req.Origin,
                    WorkClass = req.Grant.WorkClass,
                    TerminalOutcome = EdgeKind.Success,
                };
                context.Documents.Insert(terminalDoc);
                await this.StageTerminalAsync(context, execution, new CursorEntry(cursor, null), terminalDoc, token);
                await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
                    context,
                    new WorkflowDeliveryDocument(req.Delivery, req.Run, req.DeliveryKey, req.StateSchema, req.Job.Service)
                    {
                        InitialState = req.State.Clone(),
                        AdmissionVersion = 1,
                        AdmissionReceipt = terminalReceipt,
                    },
                    token);
                results[i] = new WorkflowStartResult.Accepted(terminalReceipt, false);
                continue;
            }

            if (execution.Table.Nodes[cursor.Node].Kind != NodeKind.Dispatch)
            {
                fallbackIndices.Add(i);
                continue;
            }

            Guid cursorId = Guid.CreateVersion7();
            var firstIntent = Prepare(execution, req.Run, cursor, cursorId)!;
            var visitDoc = routes.CreateVisit(firstIntent, arm: null, workClass: execution.WorkClass);
            var route = visitDoc.Route;
            if (!this.ServesBatch(context, route.Pool) ||
                route.Limits.FairnessKey is not null ||
                route.Pending.ClassWatermarks is not null)
            {
                fallbackIndices.Add(i);
                continue;
            }

            if (!preparedByPool.TryGetValue(route.Pool, out var poolList))
            {
                poolList = [];
                preparedByPool[route.Pool] = poolList;
            }
            else if (poolList[0].Visit.Route.Pending != route.Pending || poolList[0].Visit.Route.Limits != route.Limits)
            {
                fallbackIndices.Add(i);
                continue;
            }

            poolList.Add(new PreparedBatchStart(i, req, inputs, cursor, cursorId, firstIntent, visitDoc));
        }

        var overloadedGenerations = new List<(string Tenant, string Scope)>();
        foreach (var (pool, poolStarts) in preparedByPool)
        {
            var sampleRoute = poolStarts[0].Visit.Route;
            List<PreparedBatchStart> remainingStarts = poolStarts;

            if (transactions.DirectStepHub is { } directHub &&
                directHub.TryGetDirectLeaseDuration(poolStarts[0].Visit, out var directLeaseDuration))
            {
                var directCandidates = new DirectLeaseCandidate[poolStarts.Count];
                for (int p = 0; p < poolStarts.Count; p++)
                {
                    directCandidates[p] = new DirectLeaseCandidate(
                        DurableDispatchRoutes.Request(poolStarts[p].Visit),
                        Guid.CreateVersion7(),
                        Guid.CreateVersion7());
                }

                var directLeased = await PostgresAllocator.TryRecordAndLeaseDirectBatchAsync(
                    context.Transaction,
                    pool,
                    sampleRoute.Pending,
                    sampleRoute.Limits,
                    directLeaseDuration,
                    directCandidates,
                    token,
                    releases is null ? null : DurableStartBatch.ReleaseEntries(releases));
                if (releases is not null)
                {
                    DurableStartBatch.StageReleaseWakes(context, releases);
                    releases = null;
                }

                if (directLeased.Count > 0)
                {
                    remainingStarts = new List<PreparedBatchStart>(poolStarts.Count - directLeased.Count);
                    for (int p = 0; p < poolStarts.Count; p++)
                    {
                        var ps = poolStarts[p];
                        if (!directLeased.TryGetValue(p, out DateTimeOffset admittedAt))
                        {
                            remainingStarts.Add(ps);
                            continue;
                        }

                        var req = ps.Request;
                        var startedRun = new WorkflowRunDocument(
                            req.RunDocumentId,
                            req.Run,
                            ps.Inputs,
                            string.Empty,
                            string.Empty,
                            ps.Cursor.State,
                            1,
                            ps.FirstIntent.InvocationId,
                            ps.FirstIntent.InvocationId,
                            ps.Cursor.Node,
                            ps.CursorId,
                            ps.Cursor.Iterations)
                        {
                            IngressActor = req.Principal.ActorId,
                            ProducerOrigin = req.Origin,
                            WorkClass = req.Grant.WorkClass,
                        };

                        StageDirectLeasedVisit(
                            context,
                            ps.Visit,
                            directCandidates[p].WorkId,
                            directCandidates[p].LeaseId,
                            admittedAt,
                            transactions.FastPathEnabled ? startedRun : null,
                            leaseExpiresAt: admittedAt + directLeaseDuration);
                        var directReceipt = new WorkflowStartReceipt(
                            req.Run.Tenant,
                            req.Run.Scope,
                            req.Run.Generation,
                            req.Job.Service,
                            req.Run.Workflow.Name,
                            req.Run.Workflow.Version,
                            req.Run.GraphDigest,
                            req.Run.ActivationId!)
                        {
                            FirstInvocation = ps.FirstIntent.InvocationId,
                        };
                        context.Documents.Insert(startedRun);
                        await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
                            context,
                            new WorkflowDeliveryDocument(req.Delivery, req.Run, req.DeliveryKey, req.StateSchema, req.Job.Service)
                            {
                                InitialState = req.State.Clone(),
                                AdmissionVersion = 1,
                                AdmissionReceipt = directReceipt,
                            },
                            token);
                        results[ps.Index] = new WorkflowStartResult.Accepted(directReceipt, false);
                    }
                }
            }

            if (remainingStarts.Count == 0)
            {
                continue;
            }

            var topology = sampleRoute.Limits.RelaxedPriority?.Bind();
            int stripeCount = topology?.StripeCount ?? 0;
            int initialStripe = sampleRoute.Limits.FirstInFirstOut ? -10002
                : sampleRoute.Limits.VirtualPriority?.PoolWide == true ? -10001
                : stripeCount > 1 ? -stripeCount : 0;
            var rank = sampleRoute.Limits.VirtualPriority;

            var candidates = new BatchPendingIntentCandidate[remainingStarts.Count];
            for (int p = 0; p < remainingStarts.Count; p++)
            {
                var allocReq = DurableDispatchRoutes.Request(remainingStarts[p].Visit);
                candidates[p] = new BatchPendingIntentCandidate(
                    allocReq,
                    remainingStarts[p].Visit.Route.Priority,
                    initialStripe,
                    allocReq.FairnessKey ?? string.Empty,
                    rank is not null,
                    rank?.Offset(allocReq.WorkClass) ?? 0L);
            }

            var (poolConfigured, insertedSet) = await PostgresAllocator.TryRecordConfiguredBatchWorkflowIntentsMultiAsync(
                context.Transaction,
                pool,
                sampleRoute.Pending,
                sampleRoute.Limits,
                candidates,
                token);

            if (!poolConfigured)
            {
                for (int p = 0; p < remainingStarts.Count; p++)
                {
                    fallbackIndices.Add(remainingStarts[p].Index);
                }

                continue;
            }

            for (int p = 0; p < remainingStarts.Count; p++)
            {
                var ps = remainingStarts[p];
                var req = ps.Request;
                if (!insertedSet.Contains(p))
                {
                    overloadedGenerations.Add((req.Principal.TenantId, req.Scope));
                    results[ps.Index] = new WorkflowStartResult.Rejected(JobStartFailure.Full);
                    continue;
                }

                var due = ps.FirstIntent.AdmissionDeadline;
                var wakeToken = Guid.NewGuid();
                var stagedVisit = ps.Visit with
                {
                    PendingReserved = true,
                    WakeAt = due,
                    WakeToken = wakeToken,
                    CapacityRetry = true,
                };
                var startedRun = new WorkflowRunDocument(
                    req.RunDocumentId,
                    req.Run,
                    ps.Inputs,
                    string.Empty,
                    string.Empty,
                    ps.Cursor.State,
                    1,
                    ps.FirstIntent.InvocationId,
                    ps.FirstIntent.InvocationId,
                    ps.Cursor.Node,
                    ps.CursorId,
                    ps.Cursor.Iterations)
                {
                    IngressActor = req.Principal.ActorId,
                    ProducerOrigin = req.Origin,
                    WorkClass = req.Grant.WorkClass,
                };

                var pendingReceipt = new WorkflowStartReceipt(
                    req.Run.Tenant,
                    req.Run.Scope,
                    req.Run.Generation,
                    req.Job.Service,
                    req.Run.Workflow.Name,
                    req.Run.Workflow.Version,
                    req.Run.GraphDigest,
                    req.Run.ActivationId!)
                {
                    FirstInvocation = ps.FirstIntent.InvocationId,
                };
                context.Documents.Insert(stagedVisit);
                context.Documents.Insert(startedRun);
                await SqlDeliveryAndEmissionStore.InsertDeliveryAsync(
                    context,
                    new WorkflowDeliveryDocument(req.Delivery, req.Run, req.DeliveryKey, req.StateSchema, req.Job.Service)
                    {
                        InitialState = req.State.Clone(),
                        AdmissionVersion = 1,
                        AdmissionReceipt = pendingReceipt,
                    },
                    token);
                context.StagePoolWake(pool);
                results[ps.Index] = new WorkflowStartResult.Accepted(pendingReceipt, false);
            }
        }

        if (overloadedGenerations.Count > 0)
        {
            await DeleteUnusedFreshGenerationsAsync(context.Transaction, overloadedGenerations, token);
        }

        if (fallbackIndices.Count > 0)
        {
            var freshToClean = new List<(string Tenant, string Scope)>();
            for (int f = 0; f < fallbackIndices.Count; f++)
            {
                int idx = fallbackIndices[f];
                if (acquiredNows[idx].HasValue)
                {
                    freshToClean.Add((items[idx].Principal.TenantId, items[idx].Scope));
                }
            }

            if (freshToClean.Count > 0)
            {
                await DeleteUnusedFreshGenerationsAsync(context.Transaction, freshToClean, token);
            }

            context.SharesStagedWork = count > 1;
            for (int f = 0; f < fallbackIndices.Count; f++)
            {
                int idx = fallbackIndices[f];
                var req = items[idx];
                results[idx] = await this.StageProducerStartFromBatchFallbackAsync(context, req, token);
            }
        }

        if (releases is not null)
        {
            await DurableStartBatch.ReleaseCarriersAsync(context, releases, token);
        }

        return results;
    }

    private static async Task DeleteUnusedFreshGenerationsAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<(string Tenant, string Scope)> scopes,
        CancellationToken token)
    {
        string[] tenants = new string[scopes.Count];
        string[] scopeNames = new string[scopes.Count];
        for (int i = 0; i < scopes.Count; i++)
        {
            tenants[i] = scopes[i].Tenant;
            scopeNames[i] = scopes[i].Scope;
        }

        await using var cmd = new NpgsqlCommand(DeleteUnusedFreshGenerationsBatchSql, transaction.Connection, transaction);
        cmd.Parameters.AddWithValue(tenants);
        cmd.Parameters.AddWithValue(scopeNames);
        await cmd.ExecuteNonQueryAsync(token);
    }

    private readonly record struct PreparedBatchStart(
        int Index,
        ProducerStartBatchRequest Request,
        WorkflowActivationInputs Inputs,
        Cursor Cursor,
        Guid CursorId,
        DispatchIntent FirstIntent,
        WorkflowVisitDocument Visit);
}
