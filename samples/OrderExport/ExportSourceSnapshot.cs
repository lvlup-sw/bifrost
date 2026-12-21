using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Services;

namespace Bifrost.Samples.OrderExport;

internal sealed record ExportSourceVersion(string Version, long Length, string Sha256, string RowsSha256,
    long TotalQuantity, int GroupCount, int PageSize)
{
    internal bool IsPinned() =>
        !string.IsNullOrWhiteSpace(this.Version) && this.Length > 0 && IsDigest(this.Sha256) && IsDigest(this.RowsSha256);

    private static bool IsDigest(string? value) => value is { Length: 64 } && value.All(char.IsAsciiHexDigitLower);
}

internal sealed record ExportSourceSnapshot(ExportSourceVersion Identity, ImmutableArray<OrderRow> Rows)
{
    internal static async Task<ExportSourceSnapshot> CaptureAsync(
        string path, string version, long expectedLength, string expectedSha256, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        string sha256 = LocalExportWorker.Digest(bytes);
        if (bytes.LongLength != expectedLength || !StringComparer.Ordinal.Equals(sha256, expectedSha256))
        {
            throw new InvalidOperationException("The source bytes do not match the pinned length and SHA-256 for this version.");
        }

        var rows = JsonSerializer.Deserialize(bytes, ExportJson.Default.OrderedRows);
        if (rows.IsDefault || rows.Any(row => row is null))
        {
            throw new JsonException("The source must contain an array of order rows.");
        }

        foreach (var row in rows)
        {
            _ = new OperationKey(row.Order);
        }

        return new(Describe(version, bytes.LongLength, sha256, rows), rows);
    }

    internal static bool Matches(ExportSourceVersion? source, ImmutableArray<OrderRow> rows) =>
        source is not null && source.IsPinned() && !rows.IsDefault && rows.All(ValidOrder) &&
        source == Describe(source.Version, source.Length, source.Sha256, rows);

    private static bool ValidOrder(OrderRow? row)
    {
        if (row is null)
        {
            return false;
        }

        try
        {
            _ = new OperationKey(row.Order);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static ExportSourceVersion Describe(string version, long length, string sha256, ImmutableArray<OrderRow> rows) =>
        new(version, length, sha256, RowsHash(rows), rows.Sum(row => (long)row.Quantity),
            rows.Select(row => row.Order).Distinct(StringComparer.Ordinal).Count(), (int)((rows.Length + 4L) / 5));

    private static string RowsHash(ImmutableArray<OrderRow> rows) =>
        LocalExportWorker.Digest(JsonSerializer.SerializeToUtf8Bytes(rows, ExportJson.Default.OrderedRows));
}
