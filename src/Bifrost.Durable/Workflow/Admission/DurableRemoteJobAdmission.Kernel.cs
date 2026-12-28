// =============================================================================
// <copyright file="DurableRemoteJobAdmission.Kernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed partial class DurableRemoteJobAdmission
{
    private async Task<(ResolvedKernelWork Work, DispatchIntent Intent)?> TryResolveAuthorizedKernelWorkAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        CancellationToken cancellationToken,
        bool anyVersion = false,
        bool includeRetriedHistory = false)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (workId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        var kernelWork = await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByWorkIdAsync(
            database,
            documents.Options.DatabaseSchemaName,
            principal.TenantId,
            workId,
            cancellationToken,
            includeRetriedHistory);
        if (kernelWork is null)
        {
            return null;
        }

        var intent = DurableCoordinator.ReconstructKernelIntentStatic(activations, kernelWork);
        if (intent is null ||
            intent.Job.Name != job.Job ||
            (!anyVersion && intent.Job.Version != job.Version) ||
            !await this.AllowsVisitAsync(principal, intent, submit: false, cancellationToken))
        {
            return null;
        }

        if (string.IsNullOrEmpty(kernelWork.Pool))
        {
            string resolvedPool = dispatchRoutes?.Find(kernelWork.RunRow.GraphDigest, intent.Job)?.Pool ?? "default";
            kernelWork = kernelWork with { Pool = resolvedPool };
        }

        return (kernelWork, intent);
    }

    private async ValueTask<JobStatusV1?> TryFindKernelStatusByRequestAsync(
        RemoteJobPrincipal principal,
        JobRequestV1 request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        if (request.SchemaVersion != 1 ||
            principal.TenantId != request.TenantId ||
            request.Job.Service != activations.Current.Manifest.Service ||
            !Guid.TryParseExact(request.InvocationId, "N", out Guid invocationId) ||
            invocationId == Guid.Empty)
        {
            return null;
        }

        var kernelWork = await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByInvocationIdAsync(
            database,
            documents.Options.DatabaseSchemaName,
            principal.TenantId,
            invocationId,
            cancellationToken);
        if (kernelWork is null)
        {
            return null;
        }

        var intent = DurableCoordinator.ReconstructKernelIntentStatic(activations, kernelWork);
        if (intent is null ||
            !Matches(intent, request) ||
            !await this.AllowsVisitAsync(principal, intent, submit: false, cancellationToken))
        {
            return null;
        }

        if (string.IsNullOrEmpty(kernelWork.Pool))
        {
            string resolvedPool = dispatchRoutes?.Find(kernelWork.RunRow.GraphDigest, intent.Job)?.Pool ?? "default";
            kernelWork = kernelWork with { Pool = resolvedPool };
        }

        if (kernelWork.NextStepNode is { } nextStepNode && !kernelWork.ExplicitStepOutcome)
        {
            kernelWork = kernelWork with
            {
                TerminalOutcome = InferIntermediateStepOutcome(
                    activations,
                    kernelWork.RunRow,
                    kernelWork.StepNode,
                    nextStepNode),
            };
        }

        return BuildKernelJobStatus(request.Job, intent, kernelWork);
    }

    private async ValueTask<JobStatusV1?> TryFindKernelStatusByWorkIdAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken);
        if (resolved is not { } found)
        {
            return null;
        }

        return BuildKernelJobStatus(job, found.Intent, found.Work);
    }

    private async ValueTask<JobOutcomeHistoryV1?> TryFindKernelOutcomeHistoryAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        long after,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken);
        if (resolved is not { } found)
        {
            return null;
        }

        var receipt = Receipt(job, found.Intent, new AllocationReceipt(found.Intent.InvocationId, workId, found.Work.AdmittedAt));
        if (found.Work.TerminalOutcome is { } terminal && after < found.Work.StepRevision)
        {
            var recordedAt = found.Work.StopRecordedAt ?? found.Work.RunRow.UpdatedAt;
            return new JobOutcomeHistoryV1(
                1,
                receipt,
                [new JobOutcomeHistoryEntryV1(found.Work.StepRevision, ToWireOutcome(terminal), recordedAt)],
                null);
        }

        return new JobOutcomeHistoryV1(1, receipt, [], null);
    }

    private async Task<(ReceiptV1 Receipt, AllocationAttemptHistory Page)?> TryReadKernelAttemptHistoryAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        long after,
        int limit,
        bool includeFinished,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken, includeRetriedHistory: true);
        if (resolved is not { } found)
        {
            return null;
        }

        var allocReceipt = new AllocationReceipt(found.Intent.InvocationId, workId, found.Work.AdmittedAt);
        int maxConfiguredAttempts = Math.Max(1, found.Intent.AuthoredRetry?.MaxAttempts ?? 1);
        int rawAttempts = Math.Max(1, found.Work.Attempt + 1);
        int totalAttempts = maxConfiguredAttempts > 1 ? Math.Min(maxConfiguredAttempts, rawAttempts) : rawAttempts;
        Dictionary<int, DateTimeOffset>? attemptTimestamps = totalAttempts > 1
            ? await EmbeddedWorkflowKernelStore.ReadKernelAttemptTimestampsAsync(database, principal.TenantId, workId, cancellationToken)
            : null;
        var allEntries = new List<AttemptHistoryEntry>(totalAttempts + 1);
        for (int attemptNumber = 1; attemptNumber <= totalAttempts; attemptNumber++)
        {
            DateTimeOffset recordedAt = attemptTimestamps is not null && attemptTimestamps.TryGetValue(attemptNumber, out var persistedAt)
                ? persistedAt
                : attemptNumber == 1
                    ? found.Work.AdmittedAt
                    : found.Work.RunRow.UpdatedAt;
            allEntries.Add(new AttemptHistoryEntry(attemptNumber, attemptNumber, Kind: 1, recordedAt, OutcomeRevision: null));
        }

        if (includeFinished && (found.Work.TerminalOutcome is not null || found.Work.HandoffAt.HasValue))
        {
            DateTimeOffset finishedAt = found.Work.HandoffAt ?? found.Work.StopRecordedAt ?? found.Work.RunRow.UpdatedAt;
            allEntries.Add(new AttemptHistoryEntry(totalAttempts + 1, totalAttempts, Kind: 3, finishedAt, found.Work.StepRevision));
        }

        var pageEntries = new List<AttemptHistoryEntry>(Math.Min(limit, allEntries.Count));
        long? nextAfter = null;
        for (int i = 0; i < allEntries.Count; i++)
        {
            var entry = allEntries[i];
            if (entry.Sequence <= after)
            {
                continue;
            }

            if (pageEntries.Count == limit)
            {
                nextAfter = pageEntries[^1].Sequence;
                break;
            }

            pageEntries.Add(entry);
        }

        return (Receipt(job, found.Intent, allocReceipt), new AllocationAttemptHistory(allocReceipt, pageEntries, nextAfter));
    }

    private async ValueTask<JobWorkerLaunchHistoryV1?> TryFindKernelWorkerLaunchHistoryAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken);
        if (resolved is not { } found)
        {
            return null;
        }

        var receipt = Receipt(job, found.Intent, new AllocationReceipt(found.Intent.InvocationId, workId, found.Work.AdmittedAt));
        return new JobWorkerLaunchHistoryV1(1, receipt, [], null);
    }

    private async ValueTask<JobActionAuditV1?> TryFindKernelActionAuditAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        Guid decisionId,
        IRemoteWorkflowActionAuditAccess authority,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken);
        if (resolved is not { } found || !await authority.AllowsAsync(principal, found.Intent, decisionId, cancellationToken))
        {
            return null;
        }

        if ((found.Work.StopDecisionId ?? found.Work.RunRow.StopDecisionId) != decisionId ||
            found.Work.TerminalOutcome is not { } outcome ||
            found.Work.StopRecordedAt is not { } recordedAt)
        {
            return null;
        }

        var receipt = Receipt(job, found.Intent, new AllocationReceipt(found.Intent.InvocationId, workId, found.Work.AdmittedAt));
        return new JobActionAuditV1(
            1,
            receipt,
            decisionId.ToString("N"),
            found.Work.StopActor ?? string.Empty,
            ExpectedRevision: 0,
            CommittedRevision: found.Work.StepRevision,
            ToWireOutcome(outcome),
            recordedAt,
            found.Work.StopReason ?? string.Empty);
    }

    private async ValueTask<RemoteJobWorkStop> TryRequestKernelWorkStopAsync(
        WorkflowTransactions transactions,
        IRemoteWorkflowWorkStopAccess stopAccess,
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid workId,
        Guid decisionId,
        long expectedRevision,
        string reason,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, workId, cancellationToken);
        if (resolved is not { } found ||
            !await stopAccess.AllowsAsync(principal, found.Intent, decisionId, reason, cancellationToken))
        {
            return new(RemoteJobWorkStopStatus.NotFound);
        }

        var row = found.Work.RunRow;
        var intent = found.Intent;
        string serviceSchema = documents.Options.DatabaseSchemaName;
        var stopped = await EmbeddedWorkflowKernelStore.StopKernelWorkAsync(
            transactions.DataSource,
            serviceSchema,
            row.Tenant,
            row.WorkflowName,
            row.WorkflowVersion,
            row.Scope,
            workId,
            decisionId,
            expectedRevision,
            principal.ActorId,
            reason,
            intent,
            activations,
            dispatchRoutes,
            transactions.TerminalMessages,
            () => transactions.Clock.GetUtcNow(),
            (commit, token) => transactions.ExecuteScopedAsync(
                ExecutionTransaction.Outcome,
                intent.InvocationId,
                null,
                new RecoveryScope(row.Tenant, row.Scope),
                commit, static async (commit, context, scopedToken) =>
                {
                    var committed = await EmbeddedWorkflowKernelStore.CommitKernelWorkStopAsync(context.Transaction, commit, scopedToken);
                    if (committed.Code == Kernel.WorkflowKernel.WaitInputCode.Applied)
                    {
                        await context.ObserveWriteAsync("work-stop", scopedToken);
                    }

                    return committed;
                },
                token),
            cancellationToken,
            expectedEffectScope: found.Work.StepEffectScope ?? found.Work.RunRow.CurrentEffectScope);
        if (stopped.Status != RemoteJobWorkStopStatus.Recorded)
        {
            return new RemoteJobWorkStop(stopped.Status);
        }

        if (stopped.Committed is { } done)
        {
            await this.AfterKernelWorkStopAsync(transactions, done, found.Work.Pool, workId, stopped.RecordedAt, stopped.Applied);
        }

        return new RemoteJobWorkStop(
            RemoteJobWorkStopStatus.Recorded,
            this.KernelStopAudit(
                job, intent, workId, found.Work.AdmittedAt, decisionId, stopped.Actor ?? principal.ActorId, stopped.CommittedRevision, stopped.RecordedAt, stopped.Reason ?? reason));
    }

    private JobActionAuditV1 KernelStopAudit(
        JobKeyV1 job, DispatchIntent intent, Guid workId, DateTimeOffset admittedAt, Guid decisionId, string actor, long committedRevision, DateTimeOffset recordedAt, string reason) =>
        new(
            1,
            Receipt(job, intent, new AllocationReceipt(intent.InvocationId, workId, admittedAt)),
            decisionId.ToString("N"),
            actor,
            ExpectedRevision: 0,
            CommittedRevision: committedRevision,
            OutcomeKindV1.Cancelled,
            recordedAt,
            reason);

    /// <summary>
    /// Does the work that follows the commit of a work stop: the relay wake and the history row of a terminal message, the
    /// end of the local lease, and the wake of the pools that the stop changed.
    /// </summary>
    private async Task AfterKernelWorkStopAsync(
        WorkflowTransactions transactions,
        EmbeddedWorkflowKernelStore.KernelWorkStopPlan.Commit commit,
        string? pool,
        Guid workId,
        DateTimeOffset recordedAt,
        EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome? appliedContinuation)
    {
        if (commit.Message is { } message)
        {
            await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(
                [message.Wake], transactions.ReportRelayWakeFailure);
        }

        if (transactions.EmbeddedKernel is { IsReady: true } kernelService)
        {
            kernelService.CancelActiveLease(workId);
            if (!string.IsNullOrEmpty(pool))
            {
                kernelService.TriggerTimedPoolSweep(pool);
            }
        }

        if (appliedContinuation is { } contOutcome)
        {
            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, contOutcome);
        }
    }

    private async ValueTask<RemoteJobEffectFreeRerun> TryRefuseKernelWorkRerunAsync(
        RemoteJobPrincipal principal,
        JobKeyV1 job,
        Guid parentWorkId,
        Guid decisionId,
        JobEffectFreeRerunRequestV1 request,
        ReviewedExternalEffect? reviewed,
        IWorkflowWorkRerunAccess rerunAccess,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, job, parentWorkId, cancellationToken);
        if (resolved is not { } found)
        {
            return new(RemoteJobEffectFreeRerunStatus.NotFound);
        }

        var command = new WorkflowWorkRerun(found.Intent.Address, parentWorkId, decisionId, request.ExpectedRevision, request.Reason)
        {
            ExternalEffect = reviewed,
        };
        if (!await rerunAccess.AllowsAsync(principal, found.Intent, command, cancellationToken))
        {
            return new(RemoteJobEffectFreeRerunStatus.NotFound);
        }

        return new(RemoteJobEffectFreeRerunStatus.Ineligible);
    }

    private async Task<AllocationReceipt?> TryResolveKernelSearchCursorAsync(
        RemoteJobPrincipal principal,
        RetainedWorkSelection selection,
        Guid workId,
        Func<JobKeyV1, ValueTask<bool>> allows,
        Dictionary<long, bool> granted,
        CancellationToken cancellationToken)
    {
        var resolved = await this.TryResolveAuthorizedKernelWorkAsync(principal, selection.Job, workId, cancellationToken, selection.AllVersions);
        if (resolved is not { } found || !this.SelectionContainsKernelWork(selection, found.Work, found.Intent))
        {
            return null;
        }

        long version = found.Intent.Job.Version;
        if (!granted.TryGetValue(version, out bool allowed))
        {
            allowed = await allows(selection.Job with { Version = version });
            granted[version] = allowed;
        }

        if (!allowed || found.Work.AdmittedAt < selection.AdmittedFrom || found.Work.AdmittedAt >= selection.AdmittedBefore)
        {
            return null;
        }

        return new AllocationReceipt(found.Intent.InvocationId, workId, found.Work.AdmittedAt);
    }

    private async ValueTask<WorkflowWorkSearchPage> MergeKernelSearchItemsAsync(
        RemoteJobPrincipal principal,
        RetainedWorkSelection selection,
        AllocationReceipt? afterCursor,
        List<JobStatusV1> existingVisible,
        bool hasMoreDocuments,
        Func<JobKeyV1, ValueTask<bool>> allows,
        Dictionary<long, bool> granted,
        CancellationToken cancellationToken)
    {
        string? scopeFilter = selection.Generation is not null ? selection.Key : null;
        string? poolFilter = selection.Generation is null ? selection.Key : null;
        DateTimeOffset? kernelCursorAt = afterCursor?.AdmittedAt;
        Guid? kernelCursorWorkId = afterCursor?.WorkId;
        var kernelVisible = new List<(DateTimeOffset AdmittedAt, Guid WorkId, JobStatusV1 Status)>(selection.Limit);
        bool hasMoreKernel = false;
        bool exhaustedKernel = false;

        for (int scanned = 0; scanned < SearchScanBudget; scanned += SearchBatchSize)
        {
            var kernelBatch = await EmbeddedWorkflowKernelStore.SearchKernelWorkAsync(
                database,
                documents.Options.DatabaseSchemaName,
                principal.TenantId,
                selection.AdmittedFrom,
                selection.AdmittedBefore,
                scope: scopeFilter,
                generation: selection.Generation,
                physicalPool: poolFilter,
                limit: SearchBatchSize,
                afterAdmittedAt: kernelCursorAt,
                afterWorkId: kernelCursorWorkId,
                cancellationToken);
            foreach (var kWork in kernelBatch)
            {
                var intent = DurableCoordinator.ReconstructKernelIntentStatic(activations, kWork);
                if (intent is null ||
                    intent.Job.Name != selection.Job.Job ||
                    (!selection.AllVersions && intent.Job.Version != selection.Job.Version) ||
                    !this.SelectionContainsKernelWork(selection, kWork, intent) ||
                    !await this.AllowsVisitAsync(principal, intent, submit: false, cancellationToken))
                {
                    continue;
                }

                long version = intent.Job.Version;
                var allowed = await ProcessKWorkAsync(selection, allows, granted, version);

                if (!allowed)
                {
                    continue;
                }

                var job = selection.Job with { Version = intent.Job.Version };
                var statusItem = BuildKernelJobStatus(job, intent, kWork);
                if (selection.State is { } desiredState && statusItem.State != desiredState)
                {
                    continue;
                }

                if (ProcessKWork(selection, kernelVisible, ref hasMoreKernel))
                {
                    break;
                }

                kernelVisible.Add((kWork.AdmittedAt, kWork.WorkId, statusItem));
            }

            if (hasMoreKernel)
            {
                break;
            }

            if (kernelBatch.Count < SearchBatchSize)
            {
                exhaustedKernel = true;
                break;
            }

            var lastSlot = kernelBatch[^1];
            kernelCursorAt = lastSlot.AdmittedAt;
            kernelCursorWorkId = lastSlot.WorkId;
        }

        if (!hasMoreKernel && !exhaustedKernel)
        {
            var kernelOverflow = await EmbeddedWorkflowKernelStore.SearchKernelWorkAsync(
                database,
                documents.Options.DatabaseSchemaName,
                principal.TenantId,
                selection.AdmittedFrom,
                selection.AdmittedBefore,
                scope: scopeFilter,
                generation: selection.Generation,
                physicalPool: poolFilter,
                limit: 1,
                afterAdmittedAt: kernelCursorAt,
                afterWorkId: kernelCursorWorkId,
                cancellationToken);
            if (kernelOverflow.Count > 0)
            {
                return new([], null, WindowTooBroad: true);
            }
        }

        if (kernelVisible.Count == 0)
        {
            Guid? docNextAfter = hasMoreDocuments && existingVisible.Count > 0
                ? Guid.ParseExact(existingVisible[^1].Receipt.WorkId, "N")
                : null;
            return new(existingVisible, docNextAfter);
        }

        var combined = new List<(DateTimeOffset AdmittedAt, Guid WorkId, JobStatusV1 Status)>(existingVisible.Count + kernelVisible.Count);
        foreach (var docItem in existingVisible)
        {
            Guid docWorkId = Guid.ParseExact(docItem.Receipt.WorkId, "N");
            combined.Add((docItem.Receipt.AcceptedAt, docWorkId, docItem));
        }

        combined.AddRange(kernelVisible);
        combined.Sort(static (a, b) =>
        {
            int c = b.AdmittedAt.CompareTo(a.AdmittedAt);
            return c != 0 ? c : b.WorkId.CompareTo(a.WorkId);
        });

        bool hasMore = hasMoreDocuments || hasMoreKernel || combined.Count > selection.Limit;
        int take = Math.Min(selection.Limit, combined.Count);
        var pageItems = new List<JobStatusV1>(take);
        for (int i = 0; i < take; i++)
        {
            pageItems.Add(combined[i].Status);
        }

        Guid? nextAfter = hasMore && take > 0 ? combined[take - 1].WorkId : null;
        return new(pageItems, nextAfter);

        static bool ProcessKWork(
            RetainedWorkSelection selection,
            List<(DateTimeOffset AdmittedAt, Guid WorkId, JobStatusV1 Status)> kernelVisible,
            ref bool hasMoreKernel)
        {
            if (!(kernelVisible.Count == selection.Limit))
            {
                return false;
            }

            hasMoreKernel = true;
            return true;
        }

        static async ValueTask<bool> ProcessKWorkAsync(
            RetainedWorkSelection selection,
            Func<JobKeyV1, ValueTask<bool>> allows,
            Dictionary<long, bool> granted,
            long version)
        {
            if (!granted.TryGetValue(version, out bool allowed))
            {
                allowed = await allows(selection.Job with { Version = version });
                granted[version] = allowed;
            }

            return allowed;
        }
    }

    private bool SelectionContainsKernelWork(RetainedWorkSelection selection, ResolvedKernelWork work, DispatchIntent intent)
    {
        if (selection.Generation is { } gen)
        {
            return work.RunRow.Scope == selection.Key && work.RunRow.Generation == gen;
        }

        if (work.Pool != selection.Key)
        {
            return false;
        }

        if (selection.WorkClass is not { } requiredClass)
        {
            return true;
        }

        WorkflowWorkClass? effectiveClass = work.RunRow.Origin?.WorkClass is { } wc
            ? (WorkflowWorkClass)wc
            : dispatchRoutes?.Find(work.RunRow.GraphDigest, intent.Job)?.WorkClass;
        if (effectiveClass != requiredClass)
        {
            return false;
        }

        return true;
    }

    private static AllocationOutcomeKind InferIntermediateStepOutcome(
        WorkflowActivationCatalog activations,
        StoredKernelRunRow row,
        string stepNode,
        string nextStepNode)
    {
        var activation = activations.Find(row.ActivationId);
        if (activation is null)
        {
            return AllocationOutcomeKind.Succeeded;
        }

        var runIdentity = new WorkflowRunIdentity(
            row.Tenant,
            row.Scope,
            row.Generation,
            new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            row.GraphDigest)
        {
            ActivationId = row.ActivationId,
        };
        var inputs = row.Origin is { } origin
            ? origin.ToActivationInputs()
            : new WorkflowActivationInputs(row.StartedAt, "{}");
        var plan = DurableActivationExecutionCache.ResolveCurrent(
            activations,
            activation,
            runIdentity,
            inputs,
            recordedAt: null,
            ingressActor: row.Origin?.IngressActor);
        if (!plan.Table.Nodes.TryGetValue(stepNode, out var dispatchNode))
        {
            return AllocationOutcomeKind.Succeeded;
        }

        bool reachableViaSuccess = CanReachNextDispatch(plan.Table, dispatchNode, EdgeKind.Success, nextStepNode);
        bool reachableViaFailure = CanReachNextDispatch(plan.Table, dispatchNode, EdgeKind.Failure, nextStepNode);
        return !reachableViaSuccess && reachableViaFailure
            ? AllocationOutcomeKind.Failed
            : AllocationOutcomeKind.Succeeded;

        static bool CanReachNextDispatch(
            WorkflowTransitionTable table,
            NodeDefinition dispatchNode,
            EdgeKind kind,
            string targetDispatchNode)
        {
            var visited = new HashSet<string>(StringComparer.Ordinal);
            var queue = new Queue<string>();
            foreach (var edge in dispatchNode.Edges)
            {
                if (edge is not null &&
                    edge.Kind == kind &&
                    edge.Target is { } target &&
                    visited.Add(target))
                {
                    queue.Enqueue(target);
                }
            }

            while (queue.TryDequeue(out string? current))
            {
                if (string.Equals(current, targetDispatchNode, StringComparison.Ordinal))
                {
                    return true;
                }

                if (!table.Nodes.TryGetValue(current, out var node) ||
                    node.Kind is NodeKind.Dispatch or NodeKind.End)
                {
                    continue;
                }

                foreach (var edge in node.Edges)
                {
                    if (!(edge?.Target is { } nextTarget && visited.Add(nextTarget)))
                    {
                        continue;
                    }

                    queue.Enqueue(nextTarget);
                }
            }

            return false;
        }
    }

    private static JobStatusV1 BuildKernelJobStatus(JobKeyV1 job, DispatchIntent intent, ResolvedKernelWork work)
    {
        var receipt = Receipt(job, intent, new AllocationReceipt(intent.InvocationId, work.WorkId, work.AdmittedAt));
        var state = work.TerminalOutcome switch
        {
            AllocationOutcomeKind.Succeeded => JobStateV1.Succeeded,
            AllocationOutcomeKind.Failed => JobStateV1.Failed,
            AllocationOutcomeKind.Cancelled => JobStateV1.Cancelled,
            AllocationOutcomeKind.ReviewRequired => JobStateV1.ReviewRequired,
            AllocationOutcomeKind.Superseded => JobStateV1.Superseded,
            null => work.HasLiveLease ? JobStateV1.Running : JobStateV1.Pending,
            _ => JobStateV1.Unclassified,
        };
        return new JobStatusV1(1, receipt, state, work.StepRevision);
    }
}
