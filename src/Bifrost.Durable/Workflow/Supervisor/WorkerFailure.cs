using System.Diagnostics;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Sanitized exception identity and stack. No messages, source files, parameter values or exception data.</summary>
public sealed record FailureCause(string Type, IReadOnlyList<string> Frames);

/// <summary>Bounded failure details for a single launch. The launch ID is the stable failure reference.</summary>
public sealed record WorkerFailure(int Version, Guid LaunchId, string? Code, IReadOnlyList<FailureCause> Causes,
    IReadOnlyList<FailureCause> Secondary, bool Truncated)
{
    /// <summary>Captures a primary failure and optional cleanup exception without inspecting user-controlled messages.</summary>
    public static WorkerFailure Capture(Guid launchId, Exception primary, string? code = null, Exception? cleanup = null)
    {
        ArgumentNullException.ThrowIfNull(primary);
        ArgumentOutOfRangeException.ThrowIfEqual(launchId, Guid.Empty);
        if (!ValidCode(code)) throw new ArgumentException("Use an uppercase application code.", nameof(code));
        bool truncated = false;
        var first = CaptureChain(primary, ref truncated);
        var second = CaptureChain(cleanup, ref truncated);
        return new(1, launchId, code, first, second, truncated);
    }

    internal static WorkerFailure? Validate(WorkerFailure? value, Guid expected)
    {
        if (value is not { Version: 1, Causes.Count: > 0 and <= 4, Secondary.Count: <= 4 } ||
            value.LaunchId != expected || !ValidCode(value.Code) ||
            value.Causes.Concat(value.Secondary).Any(c => c is null || !ValidSymbol(c.Type) ||
                c.Frames is not { Count: <= 8 } || c.Frames.Any(f => !ValidSymbol(f)))) return null;
        return value;
    }

    internal static bool ValidCode(string? value) => value is null ||
        (value.Length is > 0 and <= 48 && char.IsAsciiLetterUpper(value[0]) &&
            value.All(c => char.IsAsciiLetterUpper(c) || char.IsAsciiDigit(c) || c == '_'));

    private static bool ValidSymbol(string value) => value is { Length: > 0 and <= 128 } &&
        value.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '+' or '<' or '>' or '|' or '`');

    private static FailureCause[] CaptureChain(Exception? current, ref bool truncated)
    {
        var causes = new List<FailureCause>();
        while (current is not null && causes.Count < 4)
        {
            var frames = CaptureFrames(current, ref truncated);
            var name = current.GetType().Name;
            causes.Add(new(ValidSymbol(name) ? name : "Exception", frames));
            current = current.InnerException;
        }

        truncated |= current is not null;
        return causes.ToArray();
    }

    private static string[] CaptureFrames(Exception current, ref bool truncated)
    {
        var frames = new List<string>();
        var trace = new StackTrace(current, false);
        truncated |= trace.FrameCount > 8;
        int limit = Math.Min(trace.FrameCount, 8);
        for (int i = 0; i < limit; i++)
        {
            var method = trace.GetFrame(i)?.GetMethod();
            var symbol = method?.DeclaringType?.Name + "." + method?.Name;
            if (ValidSymbol(symbol))
            {
                frames.Add(symbol);
                continue;
            }

            truncated = true;
        }

        return frames.ToArray();
    }
}

/// <summary>Optional host vocabulary. Register as a singleton to discard unrecognized codes at ingestion.</summary>
public sealed class FailureCodePolicy
{
    private readonly HashSet<string> allowed;

    /// <summary>Copies the allowed application codes using ordinal matching.</summary>
    public FailureCodePolicy(IReadOnlyCollection<string> codes)
    {
        ArgumentNullException.ThrowIfNull(codes);
        if (codes.Count > 256 || codes.Any(c => c is null || !WorkerFailure.ValidCode(c)))
            throw new ArgumentException("Expected up to 256 uppercase codes.", nameof(codes));
        this.allowed = new(codes, StringComparer.Ordinal);
    }

    internal WorkerFailure Apply(WorkerFailure failure) =>
        failure.Code is null || this.allowed.Contains(failure.Code) ? failure : failure with { Code = null };
}
