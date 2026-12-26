using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Server;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [RequiresInspectorBrowser]
    [Property("Consumer", "321")]
    public async Task RefreshUsesOneSnapshot()
    {
        await using var fixture = await Fixture.StartAsync();
        var seed = await SearchSeedAsync(fixture);
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await store.InstallAsync();
        await SeedRunsAsync(fixture, fixture.Database, store, seed, 111);
        await using var host = await QueueHostAsync(fixture, Dedicated() with { Tenant = seed.Run.Tenant }, true, index: store);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Limit = 5, IncludeTotal = true, Status = "Running" };
        var page = await client.SearchRunsAsync(query);
        int total = page.Total ?? throw new InvalidOperationException("Expected non-null value.");
        await MarkSearchRunFailedAsync(fixture, seed);
        await SeedRunsAsync(fixture, fixture.Database, store, seed, 15);
        var seen = new HashSet<string>();
        while (true)
        {
            await Assert.That(page.Total).IsEqualTo(total);
            foreach (var run in page.Runs) await Assert.That(seen.Add(run.RunId)).IsTrue();
            if (page.Cursor is null) break;
            page = await client.SearchRunsAsync(query with { Cursor = page.Cursor });
        }

        await Assert.That(seen.Count).IsEqualTo(total);
        await Assert.That(seen.Contains(seed.Id.ToString())).IsTrue();
        var output = await InBrowserAsync(host.Urls.Single() + "/bifrost", """
            async page => {
              await page.locator(".bf-run-search summary").click();
              const search = page.locator("#bf-search button");
              const rows = page.locator("#bf-matches tr");
              const summary = page.locator("#bf-search-summary");
              await search.click();
              await summary.filter({hasText:"127 total"}).waitFor();
              const ids = new Set();
              for (const count of [50,50,27]) {
                if (await rows.count() !== count) throw Error("page length");
                for(const id of await rows.locator("a").allTextContents()) ids.add(id);
                if(count===50) {
                  const response = page.waitForResponse("**/operations/runs");
                  await page.locator("#bf-next-page").click();
                  await response;
                  await summary.filter({hasText:"127 total"}).waitFor();
                }
              }
              if (ids.size!==127) throw Error("wrong count");
              await page.evaluate(() => {
                const original = window.fetch;
                let hold = true;
                window.fetch = async (url,opts) => {
                  if (!String(url).endsWith("/operations/runs") || !hold) return original(url,opts);
                  hold = false;
                  const response = await original(url,{...opts,signal:undefined});
                  await new Promise(resolve=>window.releaseEarlier=resolve);
                  return response;
                };
              });
              await search.click();
              await page.waitForFunction(()=>window.releaseEarlier!==undefined);
              await page.locator("#bf-search input[name=definition]").fill("import");
              await search.click();
              await summary.filter({hasText:"42 total"}).waitFor();
              await page.evaluate(()=>window.releaseEarlier());
              await page.waitForFunction(()=>document.querySelectorAll("#bf-matches tr").length===42);
              return await summary.textContent();
            }
            """);
        await Assert.That(output).Contains("42 total");
    }
}
