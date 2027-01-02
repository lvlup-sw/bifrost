// =============================================================================
// <copyright file="WorkflowCensus.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Services;

namespace Bifrost.Schema.Tool;

internal sealed record WorkflowRow(Guid Id, string Tenant, string Workflow, int Version, string Deployment, string Graph,
    int Revision, string State, string? Step, string? Schema, string? ReaderVersion, string? Pool, string? Deadline,
    string? Status, long Generation, SignalTarget[] Signals, string Fingerprint, bool Staged,
    string? Job, string? JobVersion, string? InputSchema, string? StagedDeadline, string? DispatchPool, bool HasRequest, string? CursorSchema,
    string? Signal, string? Grant, string? WaitNode, string? WaitKind, bool ConflictingWaits, string? Source, string? WaitEnteredAt, string? AllocatorGeneration);

/// <summary>Only inventory metadata and at most eight opt-in ID samples can leave this scan.</summary>
internal sealed class WorkflowCensus
{
    private readonly SchemaPlan plan;
    private readonly Dictionary<(string Tenant, string Deployment, string Workflow, int Version), WorkflowPosition> targets;
    private readonly Dictionary<Group, long> groups = [];
    private readonly List<object> samples = [];
    private readonly bool sampleIds;
    private readonly string targetDigest;
    private string sourceDigest;
    private long documents;
    private long kernel;
    private long unknown;
    private long blocked;

    internal WorkflowCensus(SchemaPlan plan, WorkflowTarget target, bool sampleIds)
    {
        this.plan = plan;
        this.targets = target.Workflows.ToDictionary(static item => (item.Tenant, item.DeploymentId, item.Name, item.Version));
        this.sampleIds = sampleIds;
        this.targetDigest = target.Hash();
        this.sourceDigest = Utf8Sha256.HexLower(JsonSerializer.SerializeToUtf8Bytes(plan));
    }

    internal int ExitCode => this.unknown > 0 ? 3 : this.blocked > 0 ? 2 : 0;

    internal object Report() => new
    {
        Operation = "preflight",
        Scope = "installation",
        Advisory = true,
        State = this.ExitCode switch { 0 => "compatible", 2 => "blocked", _ => "unknown" },
        Complete = this.unknown == 0,
        Plan = this.plan,
        TargetDigest = this.targetDigest,
        SourceDigest = this.sourceDigest,
        ActiveDocuments = this.documents,
        ActiveKernel = this.kernel,
        Blocked = this.blocked,
        Unknown = this.unknown,
        Groups = this.groups.Select(static pair => new
        {
            pair.Key.Tenant,
            pair.Key.State,
            pair.Key.Revision,
            pair.Key.Reason,
            Count = pair.Value,
            Remediation = Remediation(pair.Key.Reason),
        }),
        Samples = this.samples,
    };

    /// <summary>The 4.1 serializer omits a null terminal outcome. Its pinned cursor also identifies a live document.</summary>
    internal void Document(string id, string? tenant, string? revision, string? outcome, bool hasDispositionOrCursor, string? digest, bool hasNextNode)
    {
        bool numeric = int.TryParse(outcome, NumberStyles.None, CultureInfo.InvariantCulture, out int value);
        bool terminal = numeric && (EdgeKind)value is EdgeKind.Success or EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.TimedOut;
        if (!hasNextNode && (terminal || outcome is "0" or "1" or "2"))
        {
            return;
        }

        this.documents++;
        bool known = hasDispositionOrCursor && (outcome is null || (numeric && (EdgeKind)value == EdgeKind.ReviewRequired)) &&
            !string.IsNullOrWhiteSpace(tenant) &&
            long.TryParse(revision, CultureInfo.InvariantCulture, out long number) && number >= 0;
        this.Track(new(tenant ?? "(unknown)", "Document", revision ?? "(unknown)", known ? "unfinished-document" : "missing-metadata"),
            new { Id = id, Tenant = tenant, Revision = revision, Graph = digest });
    }

    internal void CheckOpenIndex(bool consistent)
    {
        if (!consistent)
        {
            this.Track(new("(installation)", "OpenRuns", this.plan.Target, "inconsistent-open-runs"),
                new { Reason = "inconsistent-open-runs" });
        }
    }

    internal void Kernel(WorkflowRow row)
    {
        this.kernel++;
        if (row.WaitEnteredAt is not null)
        {
            row = this.ProjectStoredWait(row);
        }

        this.Track(new(row.Tenant, row.State, row.Revision.ToString(CultureInfo.InvariantCulture), this.Classify(row)), row);
    }

    /// <summary>The released kernel stores a wait at the node. Only a pinned, static deadline
    /// can be recovered without consulting application code. An unresolvable sleep stays unknown.</summary>
    private WorkflowRow ProjectStoredWait(WorkflowRow row)
    {
        if (row.Step is null || !this.targets.TryGetValue((row.Tenant, row.Deployment, row.Workflow, row.Version), out var target) ||
            !target.Waits.TryGetValue(row.Step, out var wait))
        {
            return row;
        }

        string? deadline = null;
        if (wait.Timeout is { } delay && delay >= TimeSpan.Zero && delay <= TimeSpan.FromDays(36_500) &&
            DateTimeOffset.TryParse(row.WaitEnteredAt, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var entered))
        {
            deadline = (entered + delay).ToString("O", CultureInfo.InvariantCulture);
        }

        return row with { State = "AwaitingAdoption", Deadline = deadline };
    }

    private string Classify(WorkflowRow row)
    {
        if (row.Status is not ("Running" or "Waiting" or "Paused" or "ReviewRequired") || row.Id == Guid.Empty ||
            string.IsNullOrWhiteSpace(row.Tenant) || string.IsNullOrWhiteSpace(row.Workflow) || row.Revision < 0 ||
            row.Generation < 1 || row.AllocatorGeneration is null || row.Version < 1 || string.IsNullOrWhiteSpace(row.Schema) || string.IsNullOrWhiteSpace(row.Deployment) ||
            string.IsNullOrWhiteSpace(row.Step) || string.IsNullOrWhiteSpace(row.Graph) ||
            !int.TryParse(row.ReaderVersion, NumberStyles.None, CultureInfo.InvariantCulture, out int version) || version < 1 ||
            Array.Exists(row.Signals, static signal => string.IsNullOrWhiteSpace(signal.Schema) || string.IsNullOrWhiteSpace(signal.Name)))
        {
            return "missing-metadata";
        }

        if (row.AllocatorGeneration != row.Generation.ToString(CultureInfo.InvariantCulture))
        {
            return "generation-mismatch";
        }

        if (!this.targets.TryGetValue((row.Tenant, row.Deployment, row.Workflow, row.Version), out var target))
        {
            return "missing-registration";
        }

        if (row.Graph != target.Digest || !target.Steps.Contains(row.Step, StringComparer.Ordinal))
        {
            return "incompatible-revision";
        }

        if (row.Schema != target.StateSchema || !target.ReaderVersions.Contains(version))
        {
            return "missing-reader";
        }

        target.Dispatches.TryGetValue(row.Step, out var dispatch);
        target.Waits.TryGetValue(row.Step, out var wait);
        if (row.Pool is not null && wait is null &&
            (!target.Pools.Contains(row.Pool, StringComparer.Ordinal) || (dispatch is not null && row.Pool != dispatch.Pool)))
        {
            return "incompatible-binding";
        }

        if (dispatch is not null && !row.Staged && row.State is "Queued" or "Retrying" or "InFlight" or "Waiting")
        {
            return "missing-metadata";
        }

        if (row.Staged && DispatchProblem(row, dispatch) is { } problem)
        {
            return problem;
        }

        if (row.Signals.Except(target.Signals).Any())
        {
            return "incompatible-payload";
        }

        return WaitProblem(row, wait) ?? target.Problem ?? "compatible";
    }

    private static string? WaitProblem(WorkflowRow row, WaitTarget? wait)
    {
        if (row.WaitEnteredAt is not null && wait is null)
        {
            return "incompatible-revision";
        }

        if (row.State == "AwaitingAdoption" && wait is not null && !row.ConflictingWaits)
        {
            return (wait.Kind == "Sleep" || wait.Timeout.HasValue) && row.Deadline is null ? "missing-metadata" : null;
        }

        if (row.ConflictingWaits || (row.Status == "Waiting" && wait is not null && row.WaitKind is null))
        {
            return "missing-metadata";
        }

        if (row.WaitKind is null)
        {
            return null;
        }

        if (wait is null || row.WaitKind != wait.Kind || row.WaitNode != row.Step)
        {
            return "incompatible-revision";
        }

        if (((wait.Kind == "Sleep" || wait.Timeout.HasValue) && row.Deadline is null) ||
            (wait.Kind == "Signal" && (string.IsNullOrWhiteSpace(row.CursorSchema) || string.IsNullOrWhiteSpace(row.Signal))) ||
            (wait.Kind == "Approval" && string.IsNullOrWhiteSpace(row.Grant)))
        {
            return "missing-metadata";
        }

        if (row.Grant != wait.Grant)
        {
            return "incompatible-binding";
        }

        return row.CursorSchema != wait.Schema || row.Signal != wait.Signal ? "incompatible-payload" : null;
    }

    private static string? DispatchProblem(WorkflowRow row, DispatchTarget? dispatch)
    {
        if (!row.HasRequest || string.IsNullOrWhiteSpace(row.Job) || string.IsNullOrWhiteSpace(row.InputSchema) ||
            !int.TryParse(row.JobVersion, NumberStyles.None, CultureInfo.InvariantCulture, out int version) || version < 1 ||
            SafeDeadline(row.StagedDeadline) is null)
        {
            return "missing-metadata";
        }

        if (dispatch is null || dispatch.Name != row.Job || dispatch.Version != version)
        {
            return "missing-handler";
        }

        if (dispatch.Schema != row.InputSchema || (row.Source == "p" && !dispatch.Portable))
        {
            return "incompatible-payload";
        }

        return row.DispatchPool is not null && row.DispatchPool != dispatch.Pool ? "incompatible-binding" : null;
    }

    private void Track(Group group, object position)
    {
        this.groups[group] = this.groups.GetValueOrDefault(group) + 1;
        this.sourceDigest = Utf8Sha256.HexLower(this.sourceDigest + JsonSerializer.Serialize(position));
        if (this.sampleIds && this.samples.Count < 8)
        {
            this.samples.Add(position is WorkflowRow row
                ? new
                {
                    row.Id,
                    row.Tenant,
                    row.Workflow,
                    row.Version,
                    row.Deployment,
                    row.Graph,
                    row.Revision,
                    row.State,
                    row.Generation,
                    row.Deadline,
                    row.WaitEnteredAt,
                    row.Pool,
                    row.Step,
                    StagedDeadline = SafeDeadline(row.StagedDeadline),
                }
                : position);
        }

        if (group.Reason is "missing-metadata" or "inconsistent-open-runs")
        {
            this.unknown++;
            return;
        }

        if (group.Reason != "compatible")
        {
            this.blocked++;
        }
    }

    private static string? SafeDeadline(string? value) =>
        DateTimeOffset.TryParseExact(value, ["yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz"],
            CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var deadline)
            ? deadline.ToString("O", CultureInfo.InvariantCulture)
            : null;

    private static string Remediation(string reason) => reason switch
    {
        "compatible" => "Repeat under the fence. Apply the reviewed migration plan.",
        "unfinished-document" => "Finish or cancel on 4.1.0 before stopping old hosts.",
        "missing-metadata" => "Inspect source history and restore missing evidence before retrying.",
        "inconsistent-open-runs" => "Keep hosts fenced. Restore and verify the complete run and open key tables from one snapshot.",
        "generation-mismatch" => "Reconcile the pinned generation with the allocator before restarting.",
        "missing-reader" or "incompatible-payload" => "Retain the pinned payload reader and schema.",
        _ => "Restore the original deployment, graph, handler and pool bindings or drain on the source version.",
    };

    private sealed record Group(string Tenant, string State, string Revision, string Reason);
}
