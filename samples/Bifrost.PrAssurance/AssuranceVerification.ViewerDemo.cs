using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Services.Compilation;

namespace Bifrost.PrAssurance;

internal static partial class AssuranceVerification
{
    internal static async Task DemoAsync(CompiledService compiled, string database, AssuranceAuthority authority, string repository)
    {
        using var stopping = new CancellationTokenSource();
        Console.CancelKeyPress += (_, canceled) =>
        {
            canceled.Cancel = true;
            stopping.Cancel();
        };
        var ct = stopping.Token;
        var generation = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var scratch = Directory.CreateTempSubdirectory("pr-assurance-demo-");
        try
        {
            var evidence = new PrivateEvidence(scratch.FullName);
            var runner = new LocalIsolatedLauncher(scratch.FullName);
            var limits = new SupervisorLimits { Budget = "viewer-demo-" + generation, CpuSlots = 1, ProviderPermits = 1, SpendLimit = 10, LaunchSpend = 1, WaitSlots = 1, ExternalWait = TimeSpan.FromMinutes(3), HeartbeatLease = TimeSpan.FromMinutes(2), ExecutionTimeout = TimeSpan.FromMinutes(2) };
            await using var host = await AssuranceHost.StartAsync(database, compiled, AssuranceRole.Coordinator | AssuranceRole.Dispatcher,
                new AssuranceControls(), 1, runner, evidence, limits, migrate: true, automaticPolling: true, cancellationToken: ct);
            runner.Supervisor = host.Services.GetRequiredService<AttemptSupervisor>();
            var received = DateTimeOffset.UtcNow;
            var accepted = await host.Services.GetRequiredService<AssuranceIngress>().AcceptAsync(authority,
                new(repository, 42, FirstHead, Base, "viewer-demo", generation, "Review the\tchange.", received.AddHours(1), received), ct);
            var snapshot = accepted.Snapshot;
            Console.WriteLine($"Review run: /workflows/42/{generation}/review-generation");
            var reader = host.StateReader();
            await WaitForAsync(() => EvidenceAsync(reader, snapshot, ct), "review worker evidence", ct);
            var repair = new AssuranceRepair(host);
            await repair.StartAsync(snapshot, authority, "demo-reviewer", ct);
            Console.WriteLine($"Repair run: /workflows/42/{generation}/repair-finding");
            if (await DecideAsync("authorize-repair", RepairFinding.SpendGrant))
            {
                await DecideAsync("approve-patch", RepairFinding.ApplyGrant);
            }

            async Task<bool> DecideAsync(string node, string grant)
            {
                var row = await WaitForAsync(async () =>
                {
                    var status = await repair.StatusAsync(snapshot, authority, ct);
                    if (status.TerminalOutcome is { } outcome)
                    {
                        throw new InvalidOperationException($"Repair ended with {outcome} before reaching {node}.");
                    }

                    return status.NextNode == node ? status : null;
                }, node, ct);
                Console.WriteLine($"At {node}. Enter approve or reject:");
                var answer = await Console.In.ReadLineAsync(ct);
                if (answer is not ("approve" or "reject"))
                {
                    throw new InvalidOperationException("An explicit approve or reject decision is required.");
                }

                var actor = new AssuranceAuthority(authority.Tenant, authority.Installation, [repository], [grant]);
                var cursorId = row.CursorId ?? throw new InvalidOperationException("Pending approval row is missing CursorId.");
                var decision = await repair.DecideAsync(snapshot, actor, grant, "demo-operator", cursorId,
                    Guid.NewGuid(), answer == "approve", ct);
                Require(decision.Receipt is not null, "The gate no longer accepts this decision.");
                return answer == "approve";
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            Console.WriteLine("Demo stopped.");
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }
}
