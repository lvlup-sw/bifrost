using System.Globalization;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>An exact write-ahead log position on one PostgreSQL database system and timeline.</summary>
public sealed record RecoveryPosition
{
    /// <summary>Validates the PostgreSQL system identifier, timeline and log sequence number.</summary>
    public RecoveryPosition(string systemIdentifier, uint timeline, string logSequenceNumber)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(systemIdentifier);
        ArgumentOutOfRangeException.ThrowIfZero(timeline);
        ArgumentException.ThrowIfNullOrWhiteSpace(logSequenceNumber);
        if (!ulong.TryParse(systemIdentifier, NumberStyles.None, CultureInfo.InvariantCulture, out var system) || system == 0)
        {
            throw new ArgumentException("The PostgreSQL system identifier must be an unsigned decimal integer.", nameof(systemIdentifier));
        }

        var separator = logSequenceNumber.IndexOf('/');
        if (separator is < 1 or > 8 || logSequenceNumber.Length - separator is < 2 or > 9
            || !uint.TryParse(logSequenceNumber.AsSpan(0, separator), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var high)
            || !uint.TryParse(logSequenceNumber.AsSpan(separator + 1), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var low))
        {
            throw new ArgumentException("The PostgreSQL log sequence number must contain two hexadecimal fields separated by '/'.",
                nameof(logSequenceNumber));
        }

        this.SystemIdentifier = system.ToString(CultureInfo.InvariantCulture);
        this.Timeline = timeline;
        this.LogSequenceNumber = string.Create(CultureInfo.InvariantCulture, $"{high:X}/{low:X}");
        this.Position = ((ulong)high << 32) | low;
    }

    /// <summary>The decimal system identifier shared by the primary and its physical replicas.</summary>
    public string SystemIdentifier { get; }

    /// <summary>The PostgreSQL timeline for this position.</summary>
    public uint Timeline { get; }

    /// <summary>The canonical hexadecimal PostgreSQL log sequence number.</summary>
    public string LogSequenceNumber { get; }

    internal ulong Position { get; }

    internal bool IsAtLeast(RecoveryPosition earlier) =>
        this.SystemIdentifier == earlier.SystemIdentifier && this.Timeline == earlier.Timeline && this.Position >= earlier.Position;
}
