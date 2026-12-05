// =============================================================================
// <copyright file="DeclarationInterpreter.Locations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Dictionary<string, Location> locations = new(StringComparer.Ordinal);
    private string? lastNodePath;
    private Location? lastInvocation;

    internal Location? LastInvocation => this.lastInvocation;

    internal Location? Locate(string logicalPath)
    {
        var parent = logicalPath;
        while (parent.Length > 0)
        {
            if (this.locations.TryGetValue(parent, out var location))
            {
                return location;
            }

            var separator = parent.LastIndexOf('/');
            parent = separator < 0 ? string.Empty : parent.Substring(0, separator);
        }

        return null;
    }

    internal static DeclarationSourceLocation Source(Location location)
    {
        var span = location.GetLineSpan();
        var name = Path.GetFileName(span.Path.Replace('\\', '/'));
        return new(string.IsNullOrEmpty(name) ? null : name, span.StartLinePosition.Line + 1,
            span.StartLinePosition.Character + 1, null);
    }

    private static Location InvocationLocation(IOperation operation) => operation.Syntax switch
    {
        InvocationExpressionSyntax { Expression: MemberAccessExpressionSyntax member } => member.Name.GetLocation(),
        _ => operation.Syntax.GetLocation(),
    };

    private string? Track(object? target, string method, Arguments args)
    {
        var previousNode = this.lastNodePath;
        var path = target switch
        {
            ServiceBuilder when method == nameof(ServiceBuilder.NormalizeWith) => "normalizationVersion",
            ServiceBuilder when method == nameof(ServiceBuilder.Pool) => $"pools/{args.Text(0)}",
            ServiceBuilder when method == nameof(ServiceBuilder.Job) => $"jobs/{args.Text(0)}:{args.Int(1)}",
            ServiceBuilder when method == nameof(ServiceBuilder.Workflow) => $"workflows/{args.Text(0)}:{args.Int(1)}",
            ServiceBuilder when method == nameof(ServiceBuilder.Schedule) => $"schedules/{args.Text(0)}:{args.Integer(1)}",
            JobBuilder<object, object> job => $"jobs/{job.Key.Name}:{job.Key.Version}/{JobMember(method)}",
            WorkflowBuilder<object> flow when method == nameof(WorkflowBuilder<object>.Entry) => $"workflows/{flow.Key.Name}:{flow.Key.Version}/entry",
            WorkflowBuilder<object> flow => $"workflows/{flow.Key.Name}:{flow.Key.Version}/nodes/{args.Text(0)}",
            DispatchBuilder<object, object, object> when this.lastNodePath is { } node => $"{node}/{DispatchMember(method)}",
            BranchBuilder<object> when this.lastNodePath is { } node =>
                $"{node}/edges/{(method == nameof(BranchBuilder<object>.Otherwise) ? "otherwise" : args.Text(0))}",
            _ => null,
        };

        this.lastInvocation = InvocationLocation(args.Operation);
        if (path is not null)
        {
            this.locations[path] = this.lastInvocation;
            if (target is WorkflowBuilder<object> && method != nameof(WorkflowBuilder<object>.Entry))
            {
                this.lastNodePath = path;
            }
        }

        return previousNode;
    }

    private static string JobMember(string method) => method switch
    {
        nameof(JobBuilder<object, object>.In) => "pool",
        nameof(JobBuilder<object, object>.Handler) => "handler",
        nameof(JobBuilder<object, object>.RetryDurableStandaloneAttempts) => "standaloneRetry",
        nameof(JobBuilder<object, object>.RequiresDependency) => "dependency",
        _ => "policy",
    };

    private static string DispatchMember(string method) => method switch
    {
        nameof(DispatchBuilder<object, object, object>.Request) => "request",
        nameof(DispatchBuilder<object, object, object>.Operation) => "operation",
        nameof(DispatchBuilder<object, object, object>.Deadline) => "deadline",
        nameof(DispatchBuilder<object, object, object>.OnSuccess) => "edges/success",
        nameof(DispatchBuilder<object, object, object>.OnFailure) => "edges/failure",
        nameof(DispatchBuilder<object, object, object>.OnCancelled) => "edges/cancelled",
        nameof(DispatchBuilder<object, object, object>.OnSuperseded) => "edges/superseded",
        _ => "edges/review-required",
    };
}
