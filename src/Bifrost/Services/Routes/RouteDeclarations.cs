// =============================================================================
// <copyright file="RouteDeclarations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Services.Routes;

/// <summary>Includes a property-authored workflow in a service catalog.</summary>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
public sealed class IncludesWorkflowAttribute(Type workflow) : Attribute
{
    /// <summary>Gets the workflow declaration type.</summary>
    public Type Workflow { get; } = workflow;
}

/// <summary>Names a type whose static <see cref="BindingAttribute"/> methods implement bindings a service catalog requires.</summary>
/// <remarks>
/// Use it for bindings that live in another assembly, including the implementations of a portable module's binding ids. The
/// generator then accepts route references to methods in that type's assembly and calls those methods from the generated
/// continuation bindings. A method a route references directly is always the one bound to its id. For an id no route
/// references, such as one a portable module requires, the named types are searched in the order the attributes are listed
/// and the first method with that id is bound.
/// </remarks>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
public sealed class BindingsFromAttribute(Type bindings) : Attribute
{
    /// <summary>Gets the type that declares the binding methods.</summary>
    public Type Bindings { get; } = bindings;
}

/// <summary>Identifies a durable node independently of its C# property name.</summary>
[AttributeUsage(AttributeTargets.Property)]
public sealed class NodeAttribute(string key) : Attribute
{
    /// <summary>Gets the node key.</summary>
    public string Key { get; } = key;
}

/// <summary>Identifies a named portable binding independently of its implementation name.</summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class BindingAttribute(string id) : Attribute
{
    /// <summary>Gets the binding ID.</summary>
    public string Id { get; } = id;
}

/// <summary>Declares pending capacity and the range a deployment may choose from.</summary>
public sealed record PendingCapacity
{
    /// <summary>Gets the pending capacity used when deployment does not choose one.</summary>
    public required int Default { get; init; }
    /// <summary>Gets the smallest pending capacity a deployment may choose.</summary>
    public required int Minimum { get; init; }
    /// <summary>Gets the largest pending capacity a deployment may choose.</summary>
    public required int Maximum { get; init; }
}

/// <summary>Describes a pool using the existing service builder defaults.</summary>
public sealed class Pool(string key)
{
    /// <summary>Gets the portable pool key.</summary>
    public string Key { get; } = key;

    /// <summary>Gets the ordering used to admit work from this pool.</summary>
    public PoolOrdering Ordering { get; init; }
    /// <summary>Gets the optional tenant projection for ingress without a tenant identity.</summary>
    public PoolKeySelector? Tenant { get; init; }
    /// <summary>Gets the optional fairness projection in addition to tenant identity.</summary>
    public PoolKeySelector? FairnessKey { get; init; }
    /// <summary>Gets the optional concurrency limit per tenant.</summary>
    public int? PerTenantConcurrency { get; init; }
    /// <summary>Gets the optional queue capacity bounds.</summary>
    public PendingCapacity? PendingCapacity { get; init; }
}

/// <summary>Describes a versioned job. Its wire schemas and worker binding default from its key and version.</summary>
/// <remarks>
/// Set <see cref="InputSchema"/>, <see cref="ResultSchema"/> or <see cref="HandlerKey"/> only to adopt an existing contract,
/// such as one shared with another assembly or another runtime.
/// </remarks>
public sealed class Job<TRequest, TResult>(string key, int version) : IScheduleTarget<TRequest>
{
    /// <summary>Gets the portable job key.</summary>
    public string Key { get; } = key;
    /// <summary>Gets the job version.</summary>
    public int Version { get; } = version;
    /// <summary>Gets the request schema ID. The default is <c>{key}.input.v{version}</c>.</summary>
    public string InputSchema { get; init; } = DefaultSchema(key, "input", version);
    /// <summary>Gets the result schema ID. The default is <c>{key}.result.v{version}</c>.</summary>
    public string ResultSchema { get; init; } = DefaultSchema(key, "result", version);

    /// <summary>Gets the pool that admits this job.</summary>
    public required Pool Pool { get; init; }
    /// <summary>Gets the worker binding ID. The default is the job key.</summary>
    public string HandlerKey { get; init; } = key;
    /// <summary>Gets the recovery policy for this job.</summary>
    public JobRecovery Recovery { get; init; }
    /// <summary>Gets the logical dependency that deployment supplies.</summary>
    public string? Dependency { get; init; }
    /// <summary>Gets the optional policy for grouping independent submissions into one handler call.</summary>
    public BatchPolicy? Batch { get; init; }

    /// <summary>Gets the logical resources metered at individual operation starts. Use a collection of unique names.</summary>
    public System.Collections.Immutable.ImmutableArray<string> OperationDependencies { get; init; }
    /// <summary>Gets the minimum retention for job receipts.</summary>
    public TimeSpan? ReceiptRetention { get; init; }
    /// <summary>Gets the attempt budget for a durable standalone invocation.</summary>
    public RetryPolicy? StandaloneRetry { get; init; }

    internal static string DefaultSchema(string key, string role, int version) =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{key}.{role}.v{version}");
}

/// <summary>Defines the entry and edges between the workflow's named properties.</summary>
public abstract class WorkflowDefinition<TState> : IWorkflow<TState>
{
    /// <summary>Declares the route inspected by the service generator.</summary>
    public abstract void Define(WorkflowRoute<TState> flow);
}

/// <summary>Suspends until a principal with the required grant decides or the gate expires.</summary>
public class Approval : WorkflowNode
{
    /// <summary>Gets the optional application-facing description of the review.</summary>
    public ApprovalReview? Review { get; init; }

    /// <summary>Gets the required grant.</summary>
    public required string RequiredGrant { get; init; }
}

/// <summary>Identifies a terminal node.</summary>
public class End<TState> : WorkflowNode<TState>;

/// <summary>Identifies the portable wire schema and version of an application message.</summary>
public sealed class MessageContract<TMessage>(string schema, int version)
{
    /// <summary>Gets the stable schema identifier.</summary>
    public string Schema { get; } = schema;
    /// <summary>Gets the wire version.</summary>
    public int Version { get; } = version;
}

/// <summary>Ends a route with a named application message projected from its final state and receipt.</summary>
public sealed class End<TState, TMessage>(string messageSchema, int messageVersion) : End<TState>
{
    /// <summary>Ends a route using the contract shared with the application host.</summary>
    public End(MessageContract<TMessage> contract)
        : this((contract ?? throw new ArgumentNullException(nameof(contract))).Schema, contract.Version)
    {
    }

    /// <summary>Gets the portable output schema.</summary>
    public string MessageSchema { get; } = messageSchema;
    /// <summary>Gets the outgoing application contract version.</summary>
    public int MessageVersion { get; } = messageVersion;
    /// <summary>Gets the named static terminal projection.</summary>
    public required Func<TState, CompletionReceipt, TMessage> Emit { get; init; }
}

/// <summary>Describes a typed job invocation.</summary>
public sealed partial class Dispatch<TState, TRequest, TResult> : WorkflowNode<TState>
{
    /// <summary>Gets the service's job reference.</summary>
    public required Job<TRequest, TResult> Job { get; init; }
    /// <summary>Gets the request projection.</summary>
    public required Func<TState, TRequest> Request { get; init; }
    /// <summary>Gets the optional operation key selector.</summary>
    public Func<TState, OperationKey>? OperationKey { get; init; }
    /// <summary>Gets the admission deadline selector.</summary>
    public required Func<TState, DateTimeOffset> AdmissionDeadline { get; init; }
    /// <summary>Gets the state reducer for a successful job.</summary>
    public required Func<TState, TResult, TState> OnSuccess { get; init; }
}

/// <summary>Starts a route at one named node.</summary>
public abstract partial class WorkflowRoute<TState>
{
    /// <summary>Starts at an approval.</summary>
    public abstract ApprovalRoute<TState> StartWith(Approval approval);
    /// <summary>Starts at a dispatch.</summary>
    public abstract SuccessRoute<TState> StartWith<TRequest, TResult>(Dispatch<TState, TRequest, TResult> dispatch);
}

/// <summary>Requires a closed path for a rejected or expired decision.</summary>
public abstract partial class ApprovalRoute<TState>
{
    /// <summary>Declares the non-approval destination and continues the approved path.</summary>
    public abstract SuccessRoute<TState> IfRejectedOrTimedOut(End<TState> end);
}

/// <summary>Continues from a successful dispatch or an approved gate.</summary>
public abstract partial class SuccessRoute<TState>
{
    /// <summary>Continues to a dispatch.</summary>
    public abstract SuccessRoute<TState> Then<TRequest, TResult>(Dispatch<TState, TRequest, TResult> dispatch);
    /// <summary>Continues to an approval.</summary>
    public abstract ApprovalRoute<TState> Then(Approval approval);
    /// <summary>Ends the successful path.</summary>
    public abstract void FinishWith(End<TState> end);
}
