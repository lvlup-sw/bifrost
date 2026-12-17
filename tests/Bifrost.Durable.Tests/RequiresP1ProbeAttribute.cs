using TUnit.Core;

namespace Bifrost.Durable.Tests;

/// <summary>The consumer verifier requires these probes. Ordinary unit runs may have neither Podman nor pg_stat_statements.</summary>
internal sealed class RequiresP1ProbeAttribute() : SkipAttribute("Run the P1 verifier or set BIFROST_P1_PROBES=1.")
{
    public override Task<bool> ShouldSkip(TestRegisteredContext context) => Task.FromResult(
        Environment.GetEnvironmentVariable("BIFROST_P1_PROBES") != "1" &&
        Environment.GetEnvironmentVariable("BIFROST_DNS_CHILD") != "1" &&
        Environment.GetEnvironmentVariable("BIFROST_COMPOSE_REPLICA") is null);
}
