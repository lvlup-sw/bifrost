using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace Bifrost.Quartz;

internal static class PortableScheduleSourceIdentity
{
    private const string Prefix = "bifrost_v3_";
    private static readonly Encoding IdentityEncoding = new UTF8Encoding(false, true);

    internal static void Validate(PortableScheduleSource identity)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ValidateIdentity(identity.Tenant, 256, nameof(identity.Tenant));
        ValidateIdentity(identity.ScheduleId, 256, nameof(identity.ScheduleId));
        if (identity.RuntimeNamespace is not { Length: > 11 and <= 63 } schema || !schema.StartsWith(Prefix, StringComparison.Ordinal) ||
            schema.AsSpan(Prefix.Length).ContainsAnyExcept("abcdefghijklmnopqrstuvwxyz0123456789_"))
        {
            throw new ArgumentException("Name the original portable Bifrost PostgreSQL schema.", nameof(identity));
        }

        ArgumentOutOfRangeException.ThrowIfEqual(identity.RuntimeGeneration, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(identity.Generation, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(identity.Version);
    }

    internal static void ValidateIdentity(string value, int maxBytes, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameter);
        if (Encoding.UTF8.GetByteCount(value) > maxBytes || value.Contains('\0'))
        {
            throw new ArgumentException($"The value must have at most {maxBytes} UTF-8 bytes and no NUL.", parameter);
        }
    }

    internal static string OccurrenceId(PortableScheduleSource identity, DateTimeOffset? nominal, string? manualRequest = null)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendIdentityPart(hash, manualRequest is null ? "bifrost/schedule/automatic/1" : "bifrost/schedule/manual/1");
        AppendIdentityPart(hash, identity.RuntimeNamespace);
        AppendIdentityPart(hash, identity.Tenant);
        AppendIdentityPart(hash, identity.ScheduleId);
        if (manualRequest is not null)
        {
            AppendIdentityPart(hash, manualRequest);
        }
        else
        {
            Span<byte> suffix = stackalloc byte[24];
            identity.Generation.TryWriteBytes(suffix, bigEndian: true, out _);
            var nominalTime = nominal ?? throw new InvalidOperationException("Non-manual occurrence requires a nominal timestamp.");
            BinaryPrimitives.WriteInt64BigEndian(suffix[16..], nominalTime.UtcTicks);
            hash.AppendData(suffix);
        }

        return Convert.ToHexStringLower(hash.GetHashAndReset());
    }

    private static void AppendIdentityPart(IncrementalHash hash, string value)
    {
        byte[] bytes = IdentityEncoding.GetBytes(value);
        Span<byte> length = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(length, bytes.Length);
        hash.AppendData(length);
        hash.AppendData(bytes);
    }
}
