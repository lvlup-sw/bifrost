using System.Security.Cryptography;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

// The service compiler runs both in the runtime and in a netstandard2.0 Roslyn host.
internal static class PortablePlatform
{
    internal const long TicksPerMicrosecond = TimeSpan.TicksPerMillisecond / 1_000;

#if BIFROST_ANALYZER
    // Roslyn can load the analyzer on modern .NET or on .NET Framework. Discover the
    // modern IANA lookup at runtime so the modern analyzer uses the same timezone rules.
    private static readonly IanaLookup? TryConvertIana = typeof(TimeZoneInfo)
        .GetMethod("TryConvertIanaIdToWindowsId", [typeof(string), typeof(string).MakeByRefType()])
        ?.CreateDelegate(typeof(IanaLookup)) as IanaLookup;
#endif

    internal static bool IsAsciiLetterOrDigit(char value) =>
        value is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9';

    internal static bool IsDefined<T>(T value)
        where T : struct, Enum
    {
#if BIFROST_ANALYZER
        return Enum.IsDefined(typeof(T), value);
#else
        return Enum.IsDefined(value);
#endif
    }

#if BIFROST_ANALYZER
    internal static string Sha256Hex(byte[] bytes)
    {
        using var hash = SHA256.Create();
        return BitConverter.ToString(hash.ComputeHash(bytes)).Replace("-", string.Empty).ToLowerInvariant();
    }
#else
    internal static string Sha256Hex(ReadOnlySpan<byte> bytes) =>
        Convert.ToHexStringLower(SHA256.HashData(bytes));
#endif

    internal static bool IsIanaTimeZone(string id)
    {
#if BIFROST_ANALYZER
        return TryConvertIana is not null && TryConvertIana(id, out _);
#else
        return TimeZoneInfo.TryConvertIanaIdToWindowsId(id, out _);
#endif
    }

    internal static void ThrowIfNull(
#if !BIFROST_ANALYZER
        [System.Diagnostics.CodeAnalysis.NotNull]
#endif
        object? argument, string paramName)
    {
#if BIFROST_ANALYZER
        Bifrost.Generators.Polyfills.ThrowHelper.ThrowIfNull(argument, paramName);
#else
        ArgumentNullException.ThrowIfNull(argument, paramName);
#endif
    }

    internal static void ThrowIfNullOrWhiteSpace(
#if !BIFROST_ANALYZER
        [System.Diagnostics.CodeAnalysis.NotNull]
#endif
        string? argument, string paramName)
    {
#if BIFROST_ANALYZER
        Bifrost.Generators.Polyfills.ThrowHelper.ThrowIfNullOrWhiteSpace(argument, paramName);
#else
        ArgumentException.ThrowIfNullOrWhiteSpace(argument, paramName);
#endif
    }

    internal static void ThrowIfNegative(int value, string paramName) =>
        ThrowIfLessThan(value, 0, paramName);

    internal static void ThrowIfNegativeOrZero(int value, string paramName) =>
        ThrowIfLessThan(value, 1, paramName);

    internal static void ThrowIfLessThan<T>(T value, T other, string paramName)
        where T : IComparable<T>
    {
        if (value.CompareTo(other) < 0)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "The argument must be greater than or equal to the lower bound.");
        }
    }

    internal static void ThrowIfGreaterThan<T>(T value, T other, string paramName)
        where T : IComparable<T>
    {
        if (value.CompareTo(other) > 0)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "The argument must be less than or equal to the upper bound.");
        }
    }

    internal static void ThrowIfLessThanOrEqual<T>(T value, T other, string paramName)
        where T : IComparable<T>
    {
        if (value.CompareTo(other) <= 0)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "The argument must be greater than the lower bound.");
        }
    }

#if BIFROST_ANALYZER
    private delegate bool IanaLookup(string id, out string? windowsId);
#endif
}
