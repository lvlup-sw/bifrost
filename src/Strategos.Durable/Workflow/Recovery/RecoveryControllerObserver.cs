using System.ComponentModel;
using System.Diagnostics;

namespace Strategos.Durable.Workflow.Recovery;

internal sealed class RecoveryControllerObserver
{
    private readonly string executable;
    private readonly string[] arguments;
    private readonly TimeSpan timeout;

    internal RecoveryControllerObserver(string executable, IEnumerable<string>? arguments, TimeSpan? timeout)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(executable);
        if (!Path.IsPathFullyQualified(executable))
        {
            throw new ArgumentException("Use the full path of the installed recovery controller.", nameof(executable));
        }

        this.executable = executable;
        this.arguments = arguments?.ToArray() ?? [];
        this.timeout = timeout ?? TimeSpan.FromSeconds(15);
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
        using var process = new Process { StartInfo = start };
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(this.timeout);
        if (!TryStart(process))
        {
            return null;
        }

        try
        {
            var response = ReadResponseAsync(process.StandardOutput.BaseStream, maximumResponseBytes, deadline);
            await Task.WhenAll(response, WriteRequestAsync(process, input, deadline.Token),
                process.StandardError.BaseStream.CopyToAsync(Stream.Null, deadline.Token), process.WaitForExitAsync(deadline.Token))
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return process.ExitCode == 0 ? await response.ConfigureAwait(false) : null;
        }
        catch (Exception error) when (error is OperationCanceledException or IOException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return null;
        }
        finally
        {
            await StopAsync(process).ConfigureAwait(false);
        }
    }

    private static bool TryStart(Process process)
    {
        try
        {
            return process.Start();
        }
        catch (Win32Exception)
        {
            return false;
        }
    }

    private static async Task WriteRequestAsync(Process process, byte[] input, CancellationToken cancellationToken)
    {
        await using var stream = process.StandardInput.BaseStream;
        await stream.WriteAsync(input, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<byte[]?> ReadResponseAsync(Stream output, int maximumResponseBytes, CancellationTokenSource deadline)
    {
        using var response = new MemoryStream();
        var buffer = new byte[8192];
        int size;
        while ((size = await output.ReadAsync(buffer.AsMemory(), deadline.Token).ConfigureAwait(false)) != 0)
        {
            if (response.Length + size > maximumResponseBytes)
            {
                await deadline.CancelAsync().ConfigureAwait(false);
                return null;
            }

            response.Write(buffer.AsSpan(0, size));
        }

        return response.ToArray();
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
            await process.WaitForExitAsync(stopDeadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested)
        {
            throw new RecoveryGateException("The recovery controller did not exit after its evidence check was stopped.");
        }
    }
}
