using Bifrost.Execution;

namespace Bifrost.ManagedWork;

public sealed record DurableWork(string OperationId, string Tenant, string Text);

public sealed class OutboxDispatch(LocalDispatcher dispatcher, TypedJob<DurableWork, string> job, FaultInjection fault)
{
    public async Task<string> RunAsync(DurableWork work, CancellationToken cancellationToken)
    {
        if (work.Tenant != ManagedWorkCatalog.Tenant)
        {
            throw new InvalidOperationException("The durable provider delivery did not match the sample tenant.");
        }

        var submission = new LocalDispatchRequest<DurableWork>(work.Tenant, Guid.NewGuid(), new(work.OperationId),
            DateTimeOffset.UtcNow.AddMinutes(1), work);
        var admission = dispatcher.TryDispatch(job, submission, cancellationToken);
        var ticket = admission.Ticket
            ?? throw new InvalidOperationException($"Bifrost rejected operation {work.OperationId} with {admission.Outcome}.");

        Console.WriteLine($"admitted {work.OperationId} {ticket.WorkId:N}");
        fault.CutAt("before");
        var completed = await ticket.Completion.WaitAsync(cancellationToken);
        fault.CutAt("after");
        Console.WriteLine($"acknowledging {work.OperationId}");
        return completed;
    }
}

public static class WolverineWorkHandler
{
    public static async Task Handle(DurableWork work, OutboxDispatch dispatch, CancellationToken cancellationToken)
    {
        await dispatch.RunAsync(work, cancellationToken);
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
