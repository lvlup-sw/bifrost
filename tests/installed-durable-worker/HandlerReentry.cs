using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

internal sealed class HandlerReentry(string database, string activation) : IWorkerHandlerReentryPlan
{
    internal const string Policy = "verified-effect-observation-v1";
    internal delegate (IHost Worker, IHost Dispatcher) Hosts(HandlerReentry plan,
        Func<IServiceProvider,int,JobAttemptContext,CancellationToken,ValueTask<int>> first,
        Func<IServiceProvider,int,JobAttemptContext,CancellationToken,ValueTask<int>> resume);
    private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public bool Supports(IsolatedWorkerRequest request) => request.HandlerReentryPolicy == Policy && request.ActivationId == activation &&
        request.Executable.Job.Name=="retained" && request.Executable.Job.Version==1;
    public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) =>
        Supports(request) ? [new(new(request.EffectId,"already-issued"),new("provider","fixture","v1"),new string('a',64),TimeSpan.Zero)] : null;
    public DurableHandlerYield? ReadYield(IsolatedWorkerRequest request, JsonElement value) => value.GetInt32()<0 ?
        new(DateTimeOffset.UtcNow.AddMilliseconds(120),"observe issued operation") : null;
    public async ValueTask<bool> CanResumeAsync(WorkflowTransactionContext context,SupervisedClaim claim,
        IsolatedWorkerRequest previous,WorkerResultArtifact artifact,CancellationToken ct)
    {
        if(previous.Input.GetInt32()==8001) return false;
        await using var check=new NpgsqlCommand("SELECT EXISTS(SELECT FROM public.reentry_provider WHERE work=$1 AND effect=$2 AND last_launch=$3 AND allowed)",context.Transaction.Connection,context.Transaction);
        PgParamBuilder.For(check.Parameters)
            .Uuid(claim.WorkId)
            .Uuid(previous.EffectId)
            .Uuid(previous.LaunchId);
        return await check.ExecuteScalarAsync(ct) is true;
    }
    internal async Task RevokeAtAcceptanceAsync(SupervisedClaim claim, Guid launch, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var conn = connScope.Connection;
        await using var revoke=new NpgsqlCommand("UPDATE public.reentry_provider SET allowed=false, revoked_once=true WHERE work=$1 AND launch<>$2 AND input=8002 AND NOT revoked_once",conn);
        PgParamBuilder.For(revoke.Parameters)
            .Uuid(claim.WorkId)
            .Uuid(launch);await revoke.ExecuteNonQueryAsync(ct);
    }
    private async ValueTask<int> First(IServiceProvider _,int input,JobAttemptContext attempt,CancellationToken ct)
    {
        if(attempt.PreviousYield.HasValue || attempt.DurableProgress is not {Attempt:1,FailureCount:0,WaitCount:0,ExternalDeadline:not null})
            throw new InvalidOperationException("Invalid original handler context.");
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var conn = connScope.Connection;
        await using var issue=new NpgsqlCommand("INSERT INTO public.reentry_provider(work,effect,launch,last_launch,horizon,input) VALUES($1,$2,$3,$3,$4,$5)",conn);
        PgParamBuilder.For(issue.Parameters)
            .Uuid(attempt.WorkId)
            .Uuid(attempt.EffectId)
            .Uuid(attempt.AttemptId)
            .TimestampTz(attempt.DurableProgress.ExternalDeadline.Value)
            .Int(input);await issue.ExecuteNonQueryAsync(ct);
        entered.TrySetResult();
        await release.Task.WaitAsync(ct);
        return -input;
    }
    private async ValueTask<int> Resume(IServiceProvider _,int input,JobAttemptContext attempt,CancellationToken ct)
    {
        if(attempt.DurableProgress is not {FailureCount:0,WaitCount: >=1 and <=3,ExternalDeadline:not null} progress || progress.Attempt!=progress.WaitCount+1 || attempt.PreviousYield is not {} previous ||
            attempt.AttemptId==previous)throw new InvalidOperationException("Missing original effect, counters or fresh handler fence.");
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var conn = connScope.Connection;
        await using var observe=new NpgsqlCommand("UPDATE public.reentry_provider SET polls=polls+1,last_launch=$5 WHERE work=$1 AND effect=$2 AND last_launch=$3 AND horizon=$4 AND polls=$6",conn);
        PgParamBuilder.For(observe.Parameters)
            .Uuid(attempt.WorkId)
            .Uuid(attempt.EffectId)
            .Uuid(previous)
            .TimestampTz(attempt.DurableProgress.ExternalDeadline.Value)
            .Uuid(attempt.AttemptId)
            .Int((int)progress.WaitCount-1);
        if(await observe.ExecuteNonQueryAsync(ct)!=1)throw new InvalidOperationException("An effect query lost its original identity or ran twice.");
        return input==8000 && progress.WaitCount<3 ? -input : input;
    }
    internal static async Task VerifyAsync(string database,JobHandle<int,int> job,string activation,Hosts hosts,CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var conn = connScope.Connection;
        await using(var setup=new NpgsqlCommand("CREATE TABLE public.reentry_provider(work uuid primary key,effect uuid unique not null,launch uuid unique not null,last_launch uuid unique not null,horizon timestamptz not null,polls int not null default 0,input int not null,allowed boolean not null default true,revoked_once boolean not null default false)",conn))
            await setup.ExecuteNonQueryAsync(ct);
        var origin=new HandlerReentry(database,activation);
        var original=hosts(origin,origin.First,origin.Resume);
        var yielded=new List<(SupervisedClaim Claim,int Input)>();
        using(original.Worker)
        using(original.Dispatcher)
        {
            await original.Worker.StartAsync(ct);await original.Dispatcher.Services.MigrateBifrostWorkflowStorageAsync(ct);await original.Dispatcher.StartAsync(ct);
            await using var actor=original.Dispatcher.Services.CreateAsyncScope();
            var client=actor.ServiceProvider.GetRequiredService<IJobClient>();var supervisor=actor.ServiceProvider.GetRequiredService<AttemptSupervisor>();
            foreach(var input in new[]{8000,8001,8002})
            {
                var receipt=((JobStartResult<int>.Accepted)await client.StartJobAsync(job,input,"yield-"+input,ct)).Receipt;
                var invocation=Guid.Parse(receipt.InvocationId);var work=Guid.Parse(receipt.WorkId);
                var claim=(await supervisor.ClaimAsync(new(receipt.TenantId,$"standalone-{invocation:N}",1,invocation),work,ct))!;
                if(input==8000)
                {
                    var ordinary=await supervisor.AdvanceAsync(claim,ct);await origin.entered.Task.WaitAsync(ct);
                    if(ordinary.Disposition!=SupervisorDisposition.Waiting || (await supervisor.AdvanceAsync(claim,ct)).Disposition!=SupervisorDisposition.Waiting)
                        throw new InvalidOperationException("A live provider observation permitted a fresh handler.");
                    origin.release.TrySetResult();
                }
                SupervisorResult parked;
                do {parked=await supervisor.AdvanceAsync(claim,ct);if(parked.Disposition==SupervisorDisposition.Waiting)await Task.Delay(15,ct);}
                while(parked.Disposition==SupervisorDisposition.Waiting);
                if(parked.Disposition!=SupervisorDisposition.ScheduledRecheck || (await supervisor.AdvanceAsync(claim,ct)).Disposition!=SupervisorDisposition.LeaseLost)
                    throw new InvalidOperationException("Verified yield did not release/fence the issued lease.");
                yielded.Add((claim,input));
            }
            await original.Dispatcher.StopAsync(ct);await original.Worker.StopAsync(ct);
        }
        var recovered=new HandlerReentry(database,activation);
        var next=hosts(recovered,recovered.First,recovered.Resume);
        using(next.Worker)
        using(next.Dispatcher)
        {
            await next.Worker.StartAsync(ct);await next.Dispatcher.StartAsync(ct);
            await using var actor=next.Dispatcher.Services.CreateAsyncScope();
            var supervisor=actor.ServiceProvider.GetRequiredService<AttemptSupervisor>();var client=actor.ServiceProvider.GetRequiredService<IJobClient>();
            bool observedDeniedAcceptance=false;
            foreach(var (old,input) in yielded)
            {
                var predecessor=old;
                SupervisorResult result;
                do
                {
                await Task.Delay(170,ct);
                var grants=await Task.WhenAll(supervisor.ClaimAsync(old.Address,old.WorkId,ct),supervisor.ClaimAsync(old.Address,old.WorkId,ct));
                var owner=grants.Where(g=>g!=null).Single()!;
                if(owner.LeaseId==predecessor.LeaseId || (await supervisor.AdvanceAsync(predecessor,ct)).Disposition!=SupervisorDisposition.LeaseLost)
                    throw new InvalidOperationException("A stale competitor could advance a resumed handler.");
                do
                {
                    result=await supervisor.AdvanceAsync(owner,ct);
                    if(result.Disposition==SupervisorDisposition.Waiting)
                    {
                        if(input==8002)
                        {
                            await using var grant=new NpgsqlCommand("UPDATE public.reentry_provider SET allowed=true WHERE input=8002 AND revoked_once AND NOT allowed AND polls=0",conn);
                            if(await grant.ExecuteNonQueryAsync(ct)==1) observedDeniedAcceptance=true;
                        }
                        await Task.Delay(15,ct);
                    }
                }
                while(result.Disposition==SupervisorDisposition.Waiting);
                predecessor=owner;
                } while(result.Disposition==SupervisorDisposition.ScheduledRecheck);
                var status=await client.GetStatusAsync(job.Ticket(old.WorkId), ct);
                if(result.Disposition!=SupervisorDisposition.Committed || status?.State!=(input!=8001?JobStateV1.Succeeded:JobStateV1.ReviewRequired))
                    throw new InvalidOperationException($"Yield recovery {input} ended in {result.Disposition}/{status?.State}.");
            }
            if(!observedDeniedAcceptance)throw new InvalidOperationException("Revocation between reservation and actual acceptance did not prevent the callback.");
            await next.Dispatcher.StopAsync(ct);await next.Worker.StopAsync(ct);
        }
        await using var count=new NpgsqlCommand("SELECT count(*)=3 AND sum(polls)=4 FROM public.reentry_provider",conn);
        if(await count.ExecuteScalarAsync(ct) is not true)throw new InvalidOperationException("Wrong number of initial sends or authorized observations.");
        Console.WriteLine("PASS explicit typed yield and separately authorized resume after worker and dispatcher restart, original work/effect and (1,0,0) through (4,0,3) contexts, stale competitor refused, ambiguous in-flight provider never reinvoked, denied resume sent no effect, and revocation at actual acceptance blocked execution until a new grant.");
    }
}
