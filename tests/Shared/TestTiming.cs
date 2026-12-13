namespace Bifrost.Tests.Shared;

/// <summary>Scales test deadlines and parallelism to the host that runs the suite.</summary>
/// <remarks>
/// The reference host has eight processors and no other load, as the CI runners that calibrated the
/// suite. A smaller or busier host gets proportionally longer deadlines, so a deadline that guards
/// against a hang does not fail a correct run that only had less CPU. Set
/// <c>BIFROST_TEST_TIME_SCALE</c> to a number of at least 1 to fix the factor instead.
/// </remarks>
internal static class TestTiming
{
    /// <summary>The environment variable that fixes the deadline factor.</summary>
    public const string TimeScaleVariable = "BIFROST_TEST_TIME_SCALE";

    private const int ReferenceProcessors = 8;
    private const double MaximumScale = 8;

    private static readonly double? FixedScale = ReadFixedScale();

    /// <summary>Gets the current deadline factor: at least 1, at most 8.</summary>
    public static double Scale
    {
        get
        {
            if (FixedScale is { } fixedScale)
            {
                return fixedScale;
            }

            double processors = Environment.ProcessorCount;
            double size = Math.Max(1, ReferenceProcessors / processors);
            double load = Math.Max(1, ReadLoadAverage() / processors);
            return Math.Min(MaximumScale, size * load);
        }
    }

    /// <summary>Returns <paramref name="reference"/> multiplied by the current deadline factor.</summary>
    /// <param name="reference">The deadline that holds on the reference host.</param>
    /// <returns>The deadline for this host.</returns>
    public static TimeSpan Deadline(TimeSpan reference) => reference * Scale;

    /// <summary>Returns a test parallelism of one test per processor, clamped to the given bounds.</summary>
    /// <param name="minimum">The lowest limit.</param>
    /// <param name="maximum">The highest limit.</param>
    /// <returns>The parallelism for this host.</returns>
    public static int Parallelism(int minimum, int maximum) => Math.Clamp(Environment.ProcessorCount, minimum, maximum);

    private static double? ReadFixedScale()
    {
        string? value = Environment.GetEnvironmentVariable(TimeScaleVariable);
        return double.TryParse(value, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out double scale)
            && scale >= 1 ? Math.Min(scale, 100) : null;
    }

    // The one-minute load average is the run-queue length on Linux; other systems report no load.
    private static double ReadLoadAverage()
    {
        try
        {
            if (!OperatingSystem.IsLinux())
            {
                return 0;
            }

            string text = File.ReadAllText("/proc/loadavg");
            int space = text.IndexOf(' ', StringComparison.Ordinal);
            return space > 0 && double.TryParse(text.AsSpan(0, space), System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out double load) ? load : 0;
        }
        catch (IOException)
        {
            return 0;
        }
        catch (UnauthorizedAccessException)
        {
            return 0;
        }
    }
}
