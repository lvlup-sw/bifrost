using Bifrost.Collections;
using Bifrost.Contracts;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

namespace Bifrost.Execution;

/// <summary>Creates typed runtime handles from portable job declarations.</summary>
public static class PortableJobHandles
{
    /// <summary>Uses a property-declared job and both of its schemas for local dispatch and worker binding.</summary>
    public static TypedJob<TRequest, TResult> ToTypedJob<TRequest, TResult>(this Job<TRequest, TResult> declaration)
    {
        ArgumentNullException.ThrowIfNull(declaration);
        return new(new(declaration.Key, declaration.Version), new(declaration.InputSchema), new(declaration.ResultSchema));
    }

    /// <summary>Returns the same producer identity as the generated handle after checking both schemas.</summary>
    public static JobHandle<TRequest, TResult> ResolveJob<TRequest, TResult>(this CompiledJobCatalog catalog,
        VersionedKey key, Schema<TRequest> input, Schema<TResult> result)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(result);
        var declaration = catalog.Jobs.SingleOrDefault((catalog, key), static (state, job) => job.Identity.Service == state.catalog.Header.ServiceKey &&
            job.Identity.Job == state.key.Name && job.Identity.Version == state.key.Version);
        if (declaration is null || declaration.InputSchema != input.Id || declaration.ResultSchema != result.Id)
        {
            throw new ArgumentException("The job version and both serialization schemas must match the role catalog.", nameof(key));
        }

        return new(new(catalog.Header.ServiceKey, key.Name, key.Version), input.Id, result.Id);
    }
}
