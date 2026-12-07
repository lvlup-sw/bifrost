// =============================================================================
// <copyright file="InspectorJsonContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;

namespace Bifrost.Inspector;

internal sealed record InspectorOverviewResponse(
    string Title,
    string ServiceKey,
    string GraphDigest,
    string Environment,
    int WorkflowCount,
    int PoolCount,
    int JobCount,
    int PendingApprovals);

internal sealed record InspectorRetryResponse(int MaxAttempts, double DelaySeconds);

internal sealed record InspectorEdgeResponse(
    string Kind,
    string Label,
    string Target,
    string? Guard);

internal sealed record InspectorNodeResponse(
    string Key,
    string Kind,
    bool IsEntry,
    int Rank,
    int Order,
    string Detail,
    string StateSchema,
    string? ApprovalGrant,
    int? MaxIterations,
    double? TimeoutSeconds,
    InspectorRetryResponse? Retry,
    string? DispatchJob,
    string? Subworkflow,
    IReadOnlyList<string> JoinSources,
    string? Compensation,
    string? EmitSchema,
    int ActiveCount,
    int ParkedCount,
    long VisitCount,
    IReadOnlyList<InspectorEdgeResponse> Edges);

internal sealed record InspectorWorkflowResponse(
    string Name,
    int Version,
    string StateSchema,
    string Entry,
    int NodeCount,
    int EdgeCount,
    IReadOnlyList<InspectorNodeResponse> Nodes,
    IReadOnlyList<InspectorWorkflowRunSnapshot> ActiveRuns);

internal sealed record InspectorCommandResponse(string Status, string Summary);

internal sealed record InspectorHealthResponse(
    string Status,
    string ServiceKey,
    DateTimeOffset RefreshedAt,
    int Pools,
    int PendingApprovals);

internal sealed record InspectorProblemResponse(
    string Title,
    int Status,
    string? Detail);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(InspectorOverviewResponse))]
[JsonSerializable(typeof(IReadOnlyList<InspectorWorkflowResponse>))]
[JsonSerializable(typeof(WorkflowGraphLayout))]
[JsonSerializable(typeof(IReadOnlyList<InspectorPoolSnapshot>))]
[JsonSerializable(typeof(IReadOnlyList<InspectorApprovalItem>))]
[JsonSerializable(typeof(InspectorApprovalDecisionRequest))]
[JsonSerializable(typeof(InspectorApprovalDecisionReceipt))]
[JsonSerializable(typeof(InspectorCommandResponse))]
[JsonSerializable(typeof(InspectorHealthResponse))]
[JsonSerializable(typeof(InspectorProblemResponse))]
internal sealed partial class InspectorJsonContext : JsonSerializerContext;
