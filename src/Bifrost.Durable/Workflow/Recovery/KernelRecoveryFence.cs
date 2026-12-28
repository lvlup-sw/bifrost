using System.Runtime.CompilerServices;

using Bifrost.Durable.Workflow.Kernel;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>
/// How a host with a recovery session fences the calls of the workflow kernel (DR-10). The gate of the session selects
/// the case, and the case is closed: each consumer handles both with <see cref="Match{TResult}"/>.
/// </summary>
/// <remarks>
/// <para>
/// <b>Managed gate.</b> The epoch row lives in the workload database. Each kernel function takes the epoch in its
/// arguments <c>p_recovery_installation</c> and <c>p_recovery_epoch</c> and checks it under a share lock before its first
/// write (task 3.1). The check is in the same call, so it adds no exchange. When the epoch moved, the function raises
/// SQLSTATE <c>BFR01</c>, the call commits nothing, and the host follows the moved epoch through the gate.
/// </para>
/// <para>
/// <b>Independent gate.</b> The epoch and the permits live on another cluster. Each kernel batch takes one permit there,
/// stages one workload receipt in the transaction of the batch, and confirms the permit after the commit. A host whose
/// epoch moved gets no permit, so it sends no batch. The budget of this gate is its own, outside the counts of DR-15:
/// two transactions on the control cluster and one receipt statement in the workload batch for each kernel batch.
/// </para>
/// <para>
/// A host enrolls its fence for its workload data source when the embedded kernel starts. The kernel and its store find
/// the fence of the data source that they write through; a data source with no fence (a host with no recovery session,
/// and every server host) runs each call as before, with no added statement.
/// </para>
/// </remarks>
internal abstract class KernelRecoveryFence
{
    private static readonly ConditionalWeakTable<NpgsqlDataSource, KernelRecoveryFence> Enrolled = new();
    private static readonly Lock EnrollGate = new();

    private KernelRecoveryFence(RecoveryRuntimeSession session) => this.Session = session;

    /// <summary>Gets the recovery session of the host.</summary>
    internal RecoveryRuntimeSession Session { get; }

    /// <summary>
    /// Gets whether the calls of the kernel go out with no fence although this fence is enrolled. The product never sets
    /// it: a test sets it to run the broken control of the checks of DR-10 on a host that still has its fence.
    /// </summary>
    internal bool EnforcesNothing { get; init; }

    /// <summary>Gets whether the kernel can run under the gate of <paramref name="session"/>.</summary>
    internal static bool Supports(RecoveryRuntimeSession session)
    {
        ArgumentNullException.ThrowIfNull(session);
        return session.Gate is ManagedRecoveryRuntimeGate or PostgresRecoveryRuntimeGate;
    }

    /// <summary>Makes the fence of a session whose gate <see cref="Supports"/> accepts.</summary>
    internal static KernelRecoveryFence Create(RecoveryRuntimeSession session)
    {
        ArgumentNullException.ThrowIfNull(session);
        return session.Gate switch
        {
            ManagedRecoveryRuntimeGate managed => new ManagedFence(session, managed),
            PostgresRecoveryRuntimeGate => new IndependentFence(session),
            _ => throw new RecoveryGateException("The workflow kernel runs only under the managed or the independent recovery gate."),
        };
    }

    /// <summary>Enrolls the fence of the host for its workload data source.</summary>
    internal static void Enroll(NpgsqlDataSource dataSource, KernelRecoveryFence fence)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(fence);
        lock (EnrollGate)
        {
            Enrolled.AddOrUpdate(dataSource, fence);
        }
    }

    /// <summary>Removes the enrollment of <paramref name="fence"/> for <paramref name="dataSource"/>, when it is still the one enrolled.</summary>
    internal static void Withdraw(NpgsqlDataSource dataSource, KernelRecoveryFence fence)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(fence);
        lock (EnrollGate)
        {
            if (Enrolled.TryGetValue(dataSource, out var enrolled) && ReferenceEquals(enrolled, fence))
            {
                Enrolled.Remove(dataSource);
            }
        }
    }

    /// <summary>Gets the fence enrolled for <paramref name="dataSource"/>, or null.</summary>
    internal static KernelRecoveryFence? Of(NpgsqlDataSource? dataSource)
    {
        if (dataSource is null)
        {
            return null;
        }

        lock (EnrollGate)
        {
            return Enrolled.TryGetValue(dataSource, out var fence) ? fence : null;
        }
    }

    /// <summary>Selects the case of the fence.</summary>
    internal TResult Match<TResult>(Func<ManagedFence, TResult> managed, Func<IndependentFence, TResult> independent) =>
        this.Match((managed, independent), static (actions, fence) => actions.managed(fence),
            static (actions, fence) => actions.independent(fence));

    /// <summary>Selects the enrolled gate with explicit call state.</summary>
    internal abstract TResult Match<TState, TResult>(TState state,
        Func<TState, ManagedFence, TResult> managed, Func<TState, IndependentFence, TResult> independent);

    internal Task<RecoveryGateException> RefuseMovedEpochAsync(
        WorkflowKernel.RecoveryEpochClaim observed, CancellationToken cancellationToken) =>
        this.Match((observed, cancellationToken),
            static (call, managed) => managed.RefuseAsync(call.observed, call.cancellationToken),
            static (_, _) => Task.FromResult(new RecoveryGateException("The recovery epoch moved before the kernel call committed.")));

    /// <summary>The fence of the managed gate: each kernel call carries the epoch that the host follows.</summary>
    internal sealed class ManagedFence : KernelRecoveryFence
    {
        private readonly ManagedRecoveryRuntimeGate gate;

        internal ManagedFence(RecoveryRuntimeSession session, ManagedRecoveryRuntimeGate gate)
            : base(session) => this.gate = gate;

        /// <summary>
        /// Gets whether a store-owned transaction sends its epoch check in an exchange of its own. The product never sets
        /// it: a test sets it to run the broken control of the exchange count of DR-10.
        /// </summary>
        internal bool StagesSeparately { get; init; }

        /// <summary>Gets the epoch that the next call carries. It follows each renewal of the gate.</summary>
        internal WorkflowKernel.RecoveryEpochClaim Claim
        {
            get
            {
                var epoch = this.Session.Epoch;
                return new(epoch.Installation, epoch.Value);
            }
        }

        /// <summary>Refuses a call that the function fence refused, and lets the host follow the moved epoch.</summary>
        internal Task<RecoveryGateException> RefuseAsync(WorkflowKernel.RecoveryEpochClaim observed, CancellationToken cancellationToken) =>
            this.gate.RefuseKernelCallAsync(new RecoveryEpoch(observed.Installation, observed.Epoch), cancellationToken);

        internal override TResult Match<TState, TResult>(TState state,
            Func<TState, ManagedFence, TResult> managed, Func<TState, IndependentFence, TResult> independent) =>
            managed(state, this);
    }

    /// <summary>The fence of the independent gate: each kernel batch takes one permit on the control cluster.</summary>
    internal sealed class IndependentFence : KernelRecoveryFence
    {
        internal IndependentFence(RecoveryRuntimeSession session)
            : base(session)
        {
        }

        /// <summary>
        /// Takes the permit of one kernel batch. The permit names no scope, because one batch can write the runs of many
        /// scopes, so the gate refuses it while the installation is paused or recovering.
        /// </summary>
        internal ValueTask<IRecoveryMutationPermit> EnterBatchAsync(Guid batch, CancellationToken cancellationToken) =>
            this.Session.EnterWorkloadAsync(null, RecoveryMutation.WorkflowWrite, batch, cancellationToken);

        internal override TResult Match<TState, TResult>(TState state,
            Func<TState, ManagedFence, TResult> managed, Func<TState, IndependentFence, TResult> independent) =>
            independent(state, this);
    }
}
