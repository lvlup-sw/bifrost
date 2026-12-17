using System.Diagnostics;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    internal sealed class SampleLimitException : Exception;

    private readonly Dictionary<(string Tenant, string Pool, string? Key), QueueSample> samples = [];

    private Task<OperationsObservationV1> SampleAsync(string tenant, string pool, string? key, CancellationToken token)
    {
        var selector = (tenant, pool, key);
        token.ThrowIfCancellationRequested();
        lock (this.samples)
        {
            if (!this.samples.TryGetValue(selector, out var sample) || sample.Expired)
            {
                if (this.samples.Count >= 1024)
                {
                    foreach (var entry in this.samples.Where(item => item.Value.Expired).ToArray())
                    {
                        this.samples.Remove(entry.Key);
                    }

                    if (this.samples.Count >= 1024)
                    {
                        throw new SampleLimitException();
                    }
                }

                sample = new QueueSample(this.ReadSampleAsync(tenant, pool, key));
                this.samples[selector] = sample;
            }

            return sample.Read.WaitAsync(token);
        }
    }

    private async Task<OperationsObservationV1> ReadSampleAsync(string tenant, string pool, string? key)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        return await this.CapacityAsync(tenant, pool, key, timeout.Token);
    }

    private sealed class QueueSample(Task<OperationsObservationV1> read)
    {
        private readonly long started = Stopwatch.GetTimestamp();

        internal Task<OperationsObservationV1> Read { get; } = read;

        internal bool Expired => this.Read.IsCompleted &&
            (!this.Read.IsCompletedSuccessfully || Stopwatch.GetElapsedTime(this.started) >= TimeSpan.FromSeconds(1));
    }
}
