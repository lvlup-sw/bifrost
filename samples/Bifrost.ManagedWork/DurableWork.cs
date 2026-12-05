using Strategos.Execution;

using Microsoft.DurableTask;
using Microsoft.Extensions.Hosting;

namespace Strategos.ManagedWork;

public sealed record DurableWork(string OperationId, string Tenant, string Text);

public sealed class ManagedWorkBridge(LocalDispatcher dispatcher, TypedJob<DurableWork, string> job, FaultInjection fault)
{
    internal const string Tenant = "sample-tenant";

    public async Task<string> RunAsync(DurableWork work, CancellationToken cancellationToken)
    {
        if (work.Tenant != Tenant)
        {
            throw new InvalidOperationException("The durable provider delivery did not match the sample tenant.");
        }

        var submission = new LocalDispatchRequest<DurableWork>(Tenant, Guid.NewGuid(), new(work.OperationId),
            DateTimeOffset.UtcNow.AddMinutes(1), work);
        var admission = dispatcher.TryDispatch(job, submission, cancellationToken);
        var ticket = admission.Ticket
            ?? throw new InvalidOperationException($"Strategos rejected operation {work.OperationId} with {admission.Outcome}.");

        Console.WriteLine($"admitted {work.OperationId} {ticket.WorkId:N}");
        fault.CutAt("before");
        var completed = await ticket.Completion.WaitAsync(cancellationToken);
        fault.CutAt("after");
        Console.WriteLine($"acknowledging {work.OperationId}");
        return completed;
    }
}

public sealed class AgentOrchestration : TaskOrchestrator<DurableWork, string>
{
    public override Task<string> RunAsync(TaskOrchestrationContext context, DurableWork input) =>
        context.CallActivityAsync<string>(nameof(AgentActivity), input,
            TaskOptions.FromRetryPolicy(new RetryPolicy(3, TimeSpan.FromSeconds(1))));
}

public sealed class AgentActivity(ManagedWorkBridge bridge, IHostApplicationLifetime lifetime) : TaskActivity<DurableWork, string>
{
    public override Task<string> RunAsync(TaskActivityContext context, DurableWork input)
        => bridge.RunAsync(input, lifetime.ApplicationStopping);
}

public static class WolverineWorkHandler
{
    public static async Task Handle(DurableWork work, ManagedWorkBridge bridge, CancellationToken cancellationToken)
    {
        await bridge.RunAsync(work, cancellationToken);
    }
}

public sealed class FaultInjection(string point)
{
    public string Point { get; } = point;

    /// <summary>Exits without unwinding the durable runtime handler or the host at the selected test boundary.</summary>
    public void CutAt(string boundary)
    {
        if (this.Point != boundary)
        {
            return;
        }

        Console.WriteLine($"process cut {boundary}");
        Environment.Exit(86);
    }
}
