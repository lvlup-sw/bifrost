using System.Diagnostics.Metrics;
using System.Text.Json;

namespace Warp.Comparison;

// Copied into Warp.Comparison by the runner; uses Warp's existing worker instruments.
internal sealed class WarpWorkerTimes : IDisposable
{
    private readonly MeterListener listener = new();
    private long idleMicroseconds;
    private long busyMicroseconds;

    public WarpWorkerTimes()
    {
        this.listener.InstrumentPublished = (instrument, meter) =>
        {
            if (instrument.Meter.Name == "Warp.Diagnostics.Dispatcher" &&
                instrument.Name is "warp.dispatcher.worker.busy" or "warp.dispatcher.worker.idle")
            {
                meter.EnableMeasurementEvents(instrument);
            }
        };
        this.listener.SetMeasurementEventCallback<double>((instrument, milliseconds, _, _) =>
        {
            var microseconds = (long)Math.Round(milliseconds * 1000);
            if (instrument.Name == "warp.dispatcher.worker.busy")
            {
                Interlocked.Add(ref this.busyMicroseconds, microseconds);
            }
            else
            {
                Interlocked.Add(ref this.idleMicroseconds, microseconds);
            }
        });
        this.listener.Start();
    }

    public void Write(string path)
    {
        var idle = Interlocked.Read(ref this.idleMicroseconds) / 1_000_000.0;
        var busy = Interlocked.Read(ref this.busyMicroseconds) / 1_000_000.0;
        File.WriteAllText(path, JsonSerializer.Serialize(new { idleSlotSeconds = idle, busySlotSeconds = busy }));
    }

    public void Dispose() => this.listener.Dispose();
}
