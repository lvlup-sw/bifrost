using System.Globalization;
using System.Runtime;

namespace PostgresDispatchBench;

/// <summary>What a .NET process of the suites says about its garbage collector and its memory.</summary>
internal static class SuiteRuntime
{
    /// <summary>
    /// The mode of the garbage collector. Each project file sets the server mode, which the web SDK of .NET gives to an application by
    /// default. .NET ignores it on one CPU.
    /// </summary>
    public static string GcMode => GCSettings.IsServerGC ? "server" : "workstation";

    /// <summary>Fails a process that does not have the one mode of all .NET drivers, for example because <c>DOTNET_gcServer</c> is 0.</summary>
    public static void CheckGcMode(string process, string mode, int processors)
    {
        if (mode != "server" && processors > 1)
        {
            throw new InvalidOperationException($"{process} runs with the {mode} garbage collector, and all .NET processes of the suites use the server one.");
        }
    }

    /// <summary>The largest resident memory that a live process had, in MB: <c>VmHWM</c> of <c>/proc/&lt;pid&gt;/status</c>.</summary>
    public static long PeakMemoryMb(int pid) => PeakMemoryMb(File.ReadLines($"/proc/{pid}/status"));

    /// <summary>The same from the lines of the file, which has the value in kB.</summary>
    internal static long PeakMemoryMb(IEnumerable<string> status)
    {
        const string Name = "VmHWM:";
        string line = status.Single(line => line.StartsWith(Name, StringComparison.Ordinal));
        return long.Parse(line[Name.Length..].Replace("kB", string.Empty, StringComparison.Ordinal), CultureInfo.InvariantCulture) / 1024;
    }
}
