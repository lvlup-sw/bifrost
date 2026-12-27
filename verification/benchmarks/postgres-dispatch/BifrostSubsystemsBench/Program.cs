using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

/// <summary>Suite D arms for the product agent step and the product vector search, with the driver interface of CONTRACT.md.</summary>
internal static class Program
{
    private static readonly Dictionary<string, SuiteArm> Arms = new()
    {
        ["bifrost-d1-agent-stream"] = new(AgentStream.ProbeAsync, AgentStream.RunAsync),
        ["bifrost-d2-vector-search"] = Vectors(filtered: false, SearchClients.Provider),
        ["bifrost-d2-filtered-vector-search"] = Vectors(filtered: true, SearchClients.Provider),
        ["npgsql-d2-vector-search"] = Vectors(filtered: false, SearchClients.Npgsql),
        ["npgsql-d2-filtered-vector-search"] = Vectors(filtered: true, SearchClients.Npgsql),
    };

    private static Task<int> Main(string[] args) => SuiteCommand.RunAsync(args, Arms, AgentHost.Effective);

    private static SuiteArm Vectors(bool filtered, Func<VectorStore, SearchClient> client)
    {
        var search = new VectorSearch(filtered, client);
        return new SuiteArm(search.ProbeAsync, search.RunAsync);
    }
}
