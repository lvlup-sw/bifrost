namespace Bifrost.Server.Tests;

/// <summary>
/// A protocol fixture with one explicitly supplied loopback worker serving every job and deployment.
/// Tests of registration, adoption and deployment selection use the server registry itself.
/// </summary>
internal sealed class LoopbackWorkerEndpoint(Uri worker) : IServerHandlerEndpointResolver
{
    private readonly Uri endpoint = worker.IsLoopback ? worker : throw new ArgumentException("Expected a loopback worker.", nameof(worker));

    public Uri ResolveEndpoint(string tenant, string? deploymentId, string? jobKey = null) => this.endpoint;
}
