using System.Diagnostics;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using CommunityToolkit.HighPerformance.Buffers;

namespace Bifrost.Durable.Workflow.Recovery;

internal sealed class RecoveryControllerObserver
{
    private readonly string executable;
    private readonly string[] arguments;
    private readonly TimeSpan timeout;
    private readonly Action<Process>? beforeResume;

    internal RecoveryControllerObserver(
        string executable,
        IEnumerable<string>? arguments,
        TimeSpan? timeout,
        Action<Process>? beforeResume = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(executable);
        if (!Path.IsPathFullyQualified(executable))
        {
            throw new ArgumentException("Use the full path of the installed recovery controller.", nameof(executable));
        }

        this.executable = executable;
        this.arguments = arguments?.ToArray() ?? [];
        this.timeout = timeout ?? TimeSpan.FromSeconds(15);
        this.beforeResume = beforeResume;
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(this.timeout, TimeSpan.Zero, nameof(timeout));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.timeout, TimeSpan.FromMinutes(1), nameof(timeout));
    }

    internal async Task<byte[]?> ObserveAsync(string verb, byte[] input, int maximumResponseBytes, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var start = new ProcessStartInfo(this.executable)
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var argument in this.arguments)
        {
            start.ArgumentList.Add(argument);
        }

        start.ArgumentList.Add(verb);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(this.timeout);
        if (!SuspendedProcessLauncher.TryStart(start, this.beforeResume, out var startedProcess) || startedProcess is null)
        {
            return null;
        }

        using var process = startedProcess;

        try
        {
            var response = ReadResponseAsync(process.StandardOutput.BaseStream, maximumResponseBytes, deadline);
            await Task.WhenAll(response, WriteRequestAsync(process, input, deadline.Token),
                process.StandardError.BaseStream.CopyToAsync(Stream.Null, deadline.Token), process.WaitForExitAsync(deadline.Token));
            cancellationToken.ThrowIfCancellationRequested();
            return process.ExitCode == 0 ? await response : null;
        }
        catch (Exception error) when (error is OperationCanceledException or IOException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return null;
        }
        finally
        {
            await StopAsync(process);
        }
    }

    private static async Task WriteRequestAsync(Process process, byte[] input, CancellationToken cancellationToken)
    {
        await using var stream = process.StandardInput.BaseStream;
        await stream.WriteAsync(input, cancellationToken);
    }

    private static async Task<byte[]?> ReadResponseAsync(Stream output, int maximumResponseBytes, CancellationTokenSource deadline)
    {
        using var response = new ArrayPoolBufferWriter<byte>();
        while (true)
        {
            var memory = response.GetMemory(8192);
            int size = await output.ReadAsync(memory, deadline.Token);
            if (size == 0)
            {
                break;
            }

            if (response.WrittenCount + size > maximumResponseBytes)
            {
                await deadline.CancelAsync();
                return null;
            }

            response.Advance(size);
        }

        return response.WrittenSpan.ToArray();
    }

    private static async Task StopAsync(Process process)
    {
        if (process.HasExited)
        {
            return;
        }

        try
        {
            process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException) when (process.HasExited)
        {
            return;
        }

        using var stopDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try
        {
            await process.WaitForExitAsync(stopDeadline.Token);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested)
        {
            throw new RecoveryGateException("The recovery controller did not exit after its evidence check was stopped.");
        }
    }
}
