using System.Text.Json;
using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Server;

[NotInParallel("tsp-compile")]
public sealed class OperationsContractTests
{
    [Test]
    public async Task OperationsFixturesAgreeAcrossProjections()
    {
        var root = RepoLayout.ContractsProjectDir;
        using var document = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(root, "fixtures", "operations-v1", "cases.json")));
        await CheckAsync<RunSearchV1>();
        await CheckAsync<RunSearchPageV1>();
        await CheckAsync<OperationsQueryV1>();
        await CheckAsync<OperationsObservationV1>();
        var build = await Cli.RunAsync("npm", "run build:package", root);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);
        var verify = await Cli.RunAsync("node", "scripts/check-operations.mjs", root);
        await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);

        async Task CheckAsync<T>()
        {
            var item = document.RootElement.GetProperty(typeof(T).Name);
            var copy = JsonSerializer.SerializeToElement(item.Deserialize<T>(ContractsJson.Options), ContractsJson.Options);
            await Assert.That(JsonElement.DeepEquals(item, copy)).IsTrue();
        }
    }
}
