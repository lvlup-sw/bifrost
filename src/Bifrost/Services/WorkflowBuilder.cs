// =============================================================================
// <copyright file="WorkflowBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Declares named nodes and edges for one workflow's typed state.</summary>
internal sealed class WorkflowBuilder<TState>
{
    private readonly List<NodeDefinition> nodes = [];
    private string? entry;

    internal WorkflowBuilder(ServiceBuilder service, VersionedKey key, Schema<TState> state)
    {
        this.Service = service;
        this.Key = key;
        this.State = state;
    }

    internal ServiceBuilder Service { get; }

    /// <summary>The versioned workflow key.</summary>
    public VersionedKey Key { get; }

    /// <summary>The typed state schema.</summary>
    public Schema<TState> State { get; }

    /// <summary>Selects the entry node. The first declared node is the default.</summary>
    public WorkflowBuilder<TState> Entry(string node)
    {
        this.entry = PortableIdentity.RequireIdentifier(node);
        return this;
    }

    /// <summary>Applies a static state reducer, then follows its optional successor.</summary>
    public WorkflowBuilder<TState> Step(
        string key,
        string binding,
        Func<TState, TState> step,
        string? next = null,
        Action<NodePolicyBuilder<TState>>? policy = null) =>
        this.Add(
            new(key, NodeKind.Step, [Edge(EdgeKind.Next, "next", next)],
                Function: ServiceBuilder.Bind(binding, step, this.State.Id, this.State.Id)),
            policy);

    /// <summary>Dispatches a specific typed job and chooses an edge from its committed disposition.</summary>
    public WorkflowBuilder<TState> Dispatch<TRequest, TResult>(
        string key,
        JobBuilder<TRequest, TResult> job,
        Action<DispatchBuilder<TState, TRequest, TResult>> configure,
        Action<NodePolicyBuilder<TState>>? policy = null)
    {
        PortablePlatform.ThrowIfNull(job, nameof(job));
        PortablePlatform.ThrowIfNull(configure, nameof(configure));
        this.Service.RequireOwn(job.Service);
        var dispatch = new DispatchBuilder<TState, TRequest, TResult>(this.State, job);
        configure(dispatch);
        return this.Add(dispatch.Build(key), policy);
    }

    /// <summary>Routes through the first matching named guard, with a default edge.</summary>
    public WorkflowBuilder<TState> Branch(string key, Action<BranchBuilder<TState>> configure)
    {
        PortablePlatform.ThrowIfNull(configure, nameof(configure));
        var branch = new BranchBuilder<TState>(this.State);
        configure(branch);
        return this.Add(new(key, NodeKind.Branch, branch.Build()));
    }

    /// <summary>Starts each labelled path in the fork.</summary>
    public WorkflowBuilder<TState> Fork(string key, params string[] branchTargets)
    {
        PortablePlatform.ThrowIfNull(branchTargets, nameof(branchTargets));
        return this.Add(new(key, NodeKind.Fork,
            [.. branchTargets.Select(target => Edge(EdgeKind.Next, target, target))]));
    }

    /// <summary>Starts each arm in declaration order using its explicit portable label and target.</summary>
    public WorkflowBuilder<TState> ForkArms(string key, params ForkArm[] arms)
    {
        PortablePlatform.ThrowIfNull(arms, nameof(arms));
        return this.Add(new(key, NodeKind.Fork,
            [.. arms.Select(static arm => arm is null
                ? throw new ArgumentException("Each fork arm requires a label and target.", nameof(arms))
                : Edge(EdgeKind.Next, arm.Label, arm.Target))]));
    }

    /// <summary>Configures visit policies on a previously declared node of any kind.</summary>
    public WorkflowBuilder<TState> WithPolicy(string node, Action<NodePolicyBuilder<TState>> configure)
    {
        PortablePlatform.ThrowIfNull(configure, nameof(configure));
        var index = this.NodeIndex(node);
        var policy = new NodePolicyBuilder<TState>(this.State);
        configure(policy);
        this.nodes[index] = policy.Apply(this.nodes[index]);
        return this;
    }

    /// <summary>Names a single edge of the given kind on a previously declared node.</summary>
    /// <remarks>Supply ordered case labels in When and ordered fork labels in ForkArms.</remarks>
    public WorkflowBuilder<TState> WithEdgeLabel(string node, EdgeKind kind, string label)
    {
        PortableIdentity.RequireIdentifier(label);
        var index = this.NodeIndex(node);
        var definition = this.nodes[index];
        int match = -1;
        for (int edge = 0; edge < definition.Edges.Length; edge++)
        {
            if (definition.Edges[edge].Kind != kind)
            {
                continue;
            }

            if (match >= 0)
            {
                throw new ArgumentException("The node must have exactly one edge of the selected kind.", nameof(kind));
            }

            match = edge;
        }

        if (match < 0)
        {
            throw new ArgumentException("The node must have exactly one edge of the selected kind.", nameof(kind));
        }

        this.nodes[index] = definition with
        {
            Edges = definition.Edges.SetItem(match, definition.Edges[match] with { Label = label }),
        };
        return this;
    }

    /// <summary>Waits for arrivals from exactly the named predecessor nodes.</summary>
    public WorkflowBuilder<TState> Join(string key, string? next, params string[] sources)
    {
        PortablePlatform.ThrowIfNull(sources, nameof(sources));
        return this.Add(new(key, NodeKind.Join, [Edge(EdgeKind.Next, "next", next)],
            JoinSources: [.. sources.Select(PortableIdentity.RequireIdentifier)]));
    }

    /// <summary>Merges every terminal arm into the original fork state in declared fork order.</summary>
    public WorkflowBuilder<TState> JoinAll(
        string key, string? next, string binding,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState> merge, params string[] sources)
    {
        PortablePlatform.ThrowIfNull(sources, nameof(sources));
        var function = ServiceBuilder.Bind(binding, merge, this.State.Id, this.State.Id, PlatformSchemas.JoinArms);
        return this.Add(new(key, NodeKind.Join, [Edge(EdgeKind.Next, "next", next)], Function: function,
            JoinSources: [.. sources.Select(PortableIdentity.RequireIdentifier)]));
    }

    /// <summary>Yields to a bounded loop while a named condition holds, then follows the exit edge.</summary>
    public WorkflowBuilder<TState> Loop(
        string key, int maxIterations, string binding, Func<TState, bool> condition, string body, string exit)
    {
        PortablePlatform.ThrowIfNegativeOrZero(maxIterations, nameof(maxIterations));
        var guard = ServiceBuilder.Bind(binding, condition, PlatformSchemas.Boolean, this.State.Id);
        return this.Add(new(key, NodeKind.Loop,
            [Edge(EdgeKind.Iterate, "iterate", body, guard), Edge(EdgeKind.Exit, "exit", exit)], MaxIterations: maxIterations));
    }

    /// <summary>Suspends for a decision by a principal with the named grant.</summary>
    public WorkflowBuilder<TState> Approval(
        string key, string grant, string? approved, string? rejected, Action<NodePolicyBuilder<TState>>? policy = null) =>
        this.Add(new(key, NodeKind.Approval,
            [Edge(EdgeKind.Approved, "approved", approved), Edge(EdgeKind.Rejected, "rejected", rejected)],
            ApprovalGrant: PortableIdentity.RequireIdentifier(grant)), policy);

    /// <summary>Suspends for a fixed positive duration before following its optional successor.</summary>
    public WorkflowBuilder<TState> Sleep(
        string key, TimeSpan duration, string? next = null, Action<NodePolicyBuilder<TState>>? policy = null) =>
        this.Add(
            new(key, NodeKind.Sleep, [Edge(EdgeKind.Next, "next", next)], Timeout: duration),
            policy,
            fixedSleep: duration);

    /// <summary>Suspends for a state-projected duration before following its optional successor.</summary>
    public WorkflowBuilder<TState> Sleep(
        string key, string binding, Func<TState, TimeSpan> duration, string? next = null,
        Action<NodePolicyBuilder<TState>>? policy = null) =>
        this.Add(new(key, NodeKind.Sleep, [Edge(EdgeKind.Next, "next", next)],
            Function: ServiceBuilder.Bind(binding, duration, PlatformSchemas.Duration, this.State.Id)), policy);

    /// <summary>Suspends until a typed external signal arrives or an optional timeout elapses.</summary>
    public WorkflowBuilder<TState> Signal<TPayload>(
        string key,
        string signalName,
        Schema<TPayload> payload,
        string onSignaledBinding,
        Func<TState, TPayload, TState> onSignaled,
        string? signaled = null,
        string? timedOut = null,
        string? onTimedOutBinding = null,
        Func<TState, TState>? onTimedOut = null,
        Action<NodePolicyBuilder<TState>>? policy = null)
    {
        PortablePlatform.ThrowIfNull(payload, nameof(payload));
        var signaledReducer = ServiceBuilder.Bind(onSignaledBinding, onSignaled, this.State.Id, this.State.Id, payload.Id);
        var timedOutReducer = onTimedOut is not null && onTimedOutBinding is not null
            ? ServiceBuilder.Bind(onTimedOutBinding, onTimedOut, this.State.Id, this.State.Id)
            : null;
        return this.Add(
            new NodeDefinition(
                key,
                NodeKind.Signal,
                [
                    Edge(EdgeKind.Signaled, "signaled", signaled, signaledReducer),
                    Edge(EdgeKind.TimedOut, "timed-out", timedOut, timedOutReducer),
                ])
            {
                Signal = new SignalDefinition(
                    PortableIdentity.RequireIdentifier(signalName),
                    PortableIdentity.RequireIdentifier(payload.Id)),
            },
            policy);
    }

    /// <summary>Runs a typed child definition and reduces its completed state into this workflow.</summary>
    public WorkflowBuilder<TState> Subworkflow<TChild>(
        string key,
        WorkflowBuilder<TChild> workflow,
        string inputBinding,
        Func<TState, TChild> input,
        string completionBinding,
        Func<TState, TChild, TState> completion,
        string? next = null,
        Action<NodePolicyBuilder<TState>>? policy = null)
    {
        PortablePlatform.ThrowIfNull(workflow, nameof(workflow));
        this.Service.RequireOwn(workflow.Service);
        var definition = new SubworkflowDefinition(workflow.Key,
            ServiceBuilder.Bind(inputBinding, input, workflow.State.Id, this.State.Id),
            ServiceBuilder.Bind(completionBinding, completion, this.State.Id, this.State.Id, workflow.State.Id));
        return this.Add(new(key, NodeKind.Subworkflow, [Edge(EdgeKind.Next, "next", next)], Subworkflow: definition), policy);
    }

#if !BIFROST_ANALYZER
    internal WorkflowBuilder<TState> AwaitFirstChild<TChild>(
        string key, WorkflowBuilder<TChild> workflow, int limit,
        string selector, Func<TState, ChildSelection<TChild>> select,
        string reducer, Func<TState, ChildCompletion<TChild>, TState> onFirst, string? next = null)
    {
        this.Service.RequireOwn(workflow.Service);
        var definition = new SubworkflowDefinition(workflow.Key,
            ServiceBuilder.Bind(selector, select, SubworkflowDefinition.SelectionSchema(workflow.State.Id), this.State.Id),
            ServiceBuilder.Bind(reducer, onFirst, this.State.Id, this.State.Id, SubworkflowDefinition.CompletionSchema(workflow.State.Id)))
        {
            MaxOutstanding = limit,
        };
        return this.Add(new(key, NodeKind.Subworkflow, [Edge(EdgeKind.Next, "next", next)], Subworkflow: definition), null);
    }
#endif

    /// <summary>Names a terminal node.</summary>
    public WorkflowBuilder<TState> End(string key) => this.Add(new(key, NodeKind.End, []));

    /// <summary>Ends this workflow by projecting a single versioned application message.</summary>
    public WorkflowBuilder<TState> End<TMessage>(string key, string binding, Schema<TMessage> messageSchema, int messageVersion,
        Func<TState, CompletionReceipt, TMessage> emit)
    {
        PortablePlatform.ThrowIfNull(messageSchema, nameof(messageSchema));
        PortablePlatform.ThrowIfNegativeOrZero(messageVersion, nameof(messageVersion));
        var projection = ServiceBuilder.Bind(binding, emit, messageSchema.Id, this.State.Id, TerminalEmission.ReceiptSchema);
        return this.Add(new NodeDefinition(key, NodeKind.End, []) { Emit = new(projection, messageVersion) });
    }

    internal static EdgeDefinition Edge(EdgeKind kind, string label, string? target, BindingReference? function = null) => new(
        kind,
        PortableIdentity.RequireIdentifier(label),
        target is null ? null : PortableIdentity.RequireIdentifier(target),
        function);

    internal WorkflowDefinition Build() => new(this.Key, this.State.Id, this.entry ?? this.nodes.FirstOrDefault()?.Key,
        [.. this.nodes.OrderBy(node => node.Key, StringComparer.Ordinal).Select(node =>
            this.Service.NormalizationVersion is null or 1 && node.Kind == NodeKind.Join
                ? node with { JoinSources = [.. node.JoinSources.OrderBy(static item => item, StringComparer.Ordinal)] } : node)]);

    private int NodeIndex(string key)
    {
        PortableIdentity.RequireIdentifier(key);
        for (int index = 0; index < this.nodes.Count; index++)
        {
            if (this.nodes[index].Key == key)
            {
                return index;
            }
        }

        throw new ArgumentException("Declare the node before configuring it.", nameof(key));
    }

    internal WorkflowBuilder<TState> Add(
        NodeDefinition node,
        Action<NodePolicyBuilder<TState>>? configure = null,
        TimeSpan? fixedSleep = null)
    {
        PortableIdentity.RequireIdentifier(node.Key);
        if (configure is not null)
        {
            var policy = new NodePolicyBuilder<TState>(this.State);
            configure(policy);
            node = policy.Apply(node);
            if (fixedSleep is { } duration)
            {
                node = node with { Timeout = duration };
            }
        }

        this.nodes.Add(node);
        return this;
    }
}
