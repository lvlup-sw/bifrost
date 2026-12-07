using System.ComponentModel;
using System.Diagnostics;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

/// <summary>
/// Launches worker and recovery processes, using .NET 11 pre-exec suspension when supported by the OS
/// so isolation or job-object handles can attach before child code executes.
/// </summary>
internal static class SuspendedProcessLauncher
{
    /// <summary>Gets whether the current runtime and OS support pre-exec <c>StartSuspended</c> process launch.</summary>
    internal static bool SupportsPreExecSuspension =>
#if NET11_0_OR_GREATER
        OperatingSystem.IsWindows() || OperatingSystem.IsMacOS();
#else
        false;
#endif

    /// <summary>
    /// Starts a process from <paramref name="startInfo"/>, invoking <paramref name="beforeResume"/> prior to
    /// resuming execution when pre-exec suspension is supported.
    /// </summary>
    internal static bool TryStart(ProcessStartInfo startInfo, Action<Process>? beforeResume, out Process? process)
    {
        ArgumentNullException.ThrowIfNull(startInfo);

        try
        {
            process = StartCore(startInfo, beforeResume);
            return process is not null;
        }
        catch (Win32Exception)
        {
            process = null;
            return false;
        }
    }

    private static Process? StartCore(ProcessStartInfo startInfo, Action<Process>? beforeResume)
    {
#if NET11_0_OR_GREATER
        bool startedSuspended = false;
        if (beforeResume is not null && (OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()))
        {
            startInfo.StartSuspended = true;
            startedSuspended = true;
        }

        var process = new Process { StartInfo = startInfo };
        try
        {
            if (!process.Start())
            {
                process.Dispose();
                return null;
            }

            if (startedSuspended && (OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()))
            {
                try
                {
                    beforeResume!(process);
                    process.SafeHandle.Resume();
                }
                catch
                {
                    TryKill(process);
                    throw;
                }
            }
            else
            {
                beforeResume?.Invoke(process);
            }

            return process;
        }
        catch
        {
            // Dispose releases handles only; a started child would keep running outside the
            // isolation the hook was meant to attach, so terminate it first.
            TryKill(process);
            process.Dispose();
            throw;
        }
#else
        var process = new Process { StartInfo = startInfo };
        try
        {
            if (!process.Start())
            {
                process.Dispose();
                return null;
            }

            beforeResume?.Invoke(process);
            return process;
        }
        catch
        {
            // Dispose releases handles only; a started child would keep running outside the
            // isolation the hook was meant to attach, so terminate it first.
            TryKill(process);
            process.Dispose();
            throw;
        }
#endif
    }

    private static void TryKill(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }
        catch (InvalidOperationException)
        {
        }
        catch (Win32Exception)
        {
        }
    }
}
