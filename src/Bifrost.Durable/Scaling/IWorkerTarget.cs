namespace Bifrost.Durable;

/// <summary>Controls the number of local worker slots a dispatcher should fill.</summary>
public interface IWorkerTarget
{
    /// <summary>Calculates the number of workers that should run in the pool.</summary>
    /// <param name="pool">The active dispatcher pool.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The current target worker count.</returns>
    Task<int> GetTargetAsync(string pool, CancellationToken cancellationToken);
}
