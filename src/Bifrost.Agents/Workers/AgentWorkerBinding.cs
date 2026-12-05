using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Agents.Workers;

/// <summary>The job and named inference handler in a compiled worker manifest.</summary>
public sealed class AgentWorkerBinding
{
    private AgentWorkerBinding(CompiledJobIdentity identity, WorkerJobContract job)
    {
        Identity = identity;
        Handler = job.Handler.Id;
        InputSchema = job.InputSchema;
        ResultSchema = job.ResultSchema;
    }

    /// <summary>Identifies the service, job, and version independently of the CLR request type.</summary>
    public CompiledJobIdentity Identity { get; }

    /// <summary>The named handler required by the worker manifest.</summary>
    public string Handler { get; }

    /// <summary>The input schema required by the worker manifest.</summary>
    public string InputSchema { get; }

    /// <summary>The result schema required by the worker manifest.</summary>
    public string ResultSchema { get; }

    /// <summary>Resolves a job version against the compiled worker role.</summary>
    public static AgentWorkerBinding FromManifest(WorkerManifest manifest, VersionedKey job)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(job);
        if (manifest.Header.Role != ServiceRole.Worker)
        {
            throw new ArgumentException("Inference requires a worker manifest.", nameof(manifest));
        }

        var contract = manifest.Jobs.SingleOrDefault(candidate => candidate.Key == job)
            ?? throw new ArgumentException("The selected job is missing from the worker manifest.", nameof(job));
        return new(new CompiledJobIdentity(manifest.Header.ServiceKey, job.Name, job.Version), contract);
    }
}
