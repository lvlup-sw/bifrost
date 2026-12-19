using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Traces;

/// <summary>
/// Writes the corpus file. It runs only when <c>BIFROST_TRACE_CAPTURE_DIR</c> names the folder of the corpus file,
/// so an ordinary test run never rewrites the corpus. The capture records what the present code does.
/// </summary>
public sealed class TraceCaptureTests
{
    /// <summary>Captures the local behaviour of every trace and keeps the planner behaviour that is already recorded.</summary>
    [Test]
    public async Task CaptureLocalGoldenTraces()
    {
        string? folder = Environment.GetEnvironmentVariable("BIFROST_TRACE_CAPTURE_DIR");
        if (string.IsNullOrEmpty(folder))
        {
            return;
        }

        using var cancel = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        string path = Path.Combine(folder, TraceFiles.CorpusFile);
        var recorded = TraceFiles.ReadCorpus(path).ToDictionary(trace => trace.Name, StringComparer.Ordinal);
        var corpus = new List<TraceDocument>();
        foreach (var authored in TraceCatalog.All())
        {
            var golden = recorded.TryGetValue(authored.Name, out var previous)
                ? new Dictionary<string, TraceObservation>(previous.Golden)
                : [];
            if (authored.Hosts.Contains("local"))
            {
                var observed = await LocalTraceHost.ReplayAsync(authored, cancel.Token);
                golden["local"] = observed;
                var model = TraceStateModel.Run(authored);
                bool agrees = observed.Terminal == model.Terminal && observed.State == model.State;
                if (agrees == authored.Deviations.ContainsKey("local"))
                {
                    throw new InvalidOperationException($"'{authored.Name}': the local runner {(agrees ? "agrees with" : "differs from")} the model, which contradicts the deviations that the trace declares.");
                }
            }

            corpus.Add(authored with { Golden = golden });
        }

        await File.WriteAllTextAsync(path, TraceFiles.WriteCorpus(corpus));
    }
}
