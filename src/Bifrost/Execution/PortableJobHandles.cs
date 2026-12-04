using Bifrost.Contracts;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Execution;

/// <summary>Resolves application serialization types against a compiled portable declaration.</summary>
public static class PortableJobHandles
{
    /// <summary>Returns the same producer identity as the generated handle after checking both schemas.</summary>
    public static JobHandle<TRequest, TResult> ResolveJob<TRequest, TResult>(this CompiledJobCatalog catalog,
        VersionedKey key, Schema<TRequest> input, Schema<TResult> result)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(result);
        var declaration = catalog.Jobs.SingleOrDefault(job => job.Identity.Service == catalog.Header.ServiceKey &&
            job.Identity.Job == key.Name && job.Identity.Version == key.Version);
        if (declaration is null || declaration.InputSchema != input.Id || declaration.ResultSchema != result.Id)
        {
            throw new ArgumentException("The job version and both serialization schemas must match the role catalog.", nameof(key));
        }

        return new(new(catalog.Header.ServiceKey, key.Name, key.Version), input.Id, result.Id);
    }
}
