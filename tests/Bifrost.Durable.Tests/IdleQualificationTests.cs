using System.Text.Json;

namespace Bifrost.Durable.Tests;

public sealed class IdleQualificationTests
{
    [Test]
    [Property("Consumer", "132")]
    public Task IdleTenantPollingBacksOff() => CheckAsync("132");

    [Test]
    [Property("Consumer", "420")]
    public Task IdleChatWakesPromptly() => CheckAsync("420");

    private static async Task CheckAsync(string id)
    {
        var root = Environment.GetEnvironmentVariable("BIFROST_IDLE");
        Skip.When(string.IsNullOrEmpty(root), "Run idle.py before qualifying.");
        var path = Path.Combine(root!, id + ".json");
        using var document = JsonDocument.Parse(await File.ReadAllBytesAsync(path));
        var report = document.RootElement;
        await Assert.That(report.GetProperty("id").GetString()).IsEqualTo(id);
        await Assert.That(report.GetProperty("revision").GetString()).IsEqualTo(Environment.GetEnvironmentVariable("BIFROST_REVISION"));
        var cells = report.GetProperty("cells").EnumerateArray().ToArray();
        await Assert.That(cells.Length).IsEqualTo(2);
        foreach (int count in new[] { 1, 20 })
        {
            await ProcessCountAsync(id, cells, count);
        }

        File.Copy(path, Path.Combine(Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") ?? throw new InvalidOperationException("Expected non-null value."), id + ".json"));

        static async ValueTask ProcessCountAsync(string id, JsonElement[] cells, int count)
        {
            var cell = cells.Single(c => c.GetProperty("count").GetInt32() == count);
            var pairs = cell.GetProperty("pairs").EnumerateArray().ToArray();
            await Assert.That(pairs.Length).IsEqualTo(6);
            var wake = new List<double>();
            for (int i = 0; i < pairs.Length; i++)
            {
                await ProcessPairsAsync(count, pairs, wake, i);
            }

            wake.Sort();
            if (id == "420") await Assert.That(wake[(int)Math.Ceiling(wake.Count * 0.95) - 1]).IsLessThan(250d);

            static async ValueTask ProcessPairsAsync(int count, JsonElement[] pairs, List<double> wake, int i)
            {
                await Assert.That(pairs[i].GetProperty("order").GetString()).IsEqualTo(i % 2 == 0 ? "AB" : "BA");
                double control = 0;
                foreach (string label in new[] { "A", "B" })
                {
                    var arm = pairs[i].GetProperty(label);
                    await Assert.That(arm.GetProperty("listen").GetBoolean()).IsEqualTo(label == "B");
                    await Assert.That(arm.GetProperty("screen").GetBoolean()).IsFalse();
                    await Assert.That(arm.GetProperty("fallbackMs").GetInt32()).IsEqualTo(1000);
                    await Assert.That(arm.GetProperty("pollMs").GetInt32()).IsEqualTo(50);
                    var samples = arm.GetProperty("samples").EnumerateArray().ToArray();
                    await Assert.That(samples.Select(s => s.GetProperty("db").GetString()).Distinct().Count()).IsEqualTo(count);
                    await Assert.That(samples.Length).IsEqualTo(count);
                    double rate = 0;
                    foreach (var sample in samples)
                    {
                        var seconds = sample.GetProperty("seconds").GetDouble();
                        await Assert.That(seconds).IsGreaterThanOrEqualTo(600d);
                        await Assert.That(sample.GetProperty("listening").GetBoolean()).IsEqualTo(label == "B");
                        await Assert.That(sample.GetProperty("sql").GetInt64()).IsGreaterThan(0L);
                        rate += sample.GetProperty("sql").GetInt64() / seconds;
                        var lag = sample.GetProperty("wake").GetDouble();
                        var dropped = sample.GetProperty("dropped").GetDouble();
                        await Assert.That(lag).IsGreaterThanOrEqualTo(0d);
                        await Assert.That(dropped).IsGreaterThanOrEqualTo(0d);
                        await Assert.That(dropped).IsLessThanOrEqualTo(1000d);
                        if (label != "B")
                        {
                            continue;
                        }

                        wake.Add(lag);
                    }

                    if (label == "A") control = rate;
                    else await Assert.That(rate).IsLessThanOrEqualTo(control * 0.5);
                }
            }
        }
    }
}
