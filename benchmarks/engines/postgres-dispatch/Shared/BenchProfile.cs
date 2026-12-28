using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

namespace PostgresDispatchBench;

/// <summary>Typed access to a JSON object by dotted path, for example <c>contract.retry.max_attempts</c>. An absent key or a value of another type throws.</summary>
internal class SuiteSettings(string source, JsonElement root)
{
    private readonly JsonElement _root = root.Clone();
    private readonly ConcurrentDictionary<string, bool> _read = new();

    /// <summary>The names in this object that nothing read. <see cref="Has"/> is no read.</summary>
    public IEnumerable<string> Unread => _root.EnumerateObject().Select(value => value.Name).Where(name => !_read.ContainsKey(name));

    public bool Has(string path) => Find(path) is not null;

    public int Int(string path) =>
        Get(path) is { ValueKind: JsonValueKind.Number } value && value.TryGetInt32(out int number) ? number : throw Wrong(path, "an integer");

    public double Number(string path) =>
        Get(path) is { ValueKind: JsonValueKind.Number } value ? value.GetDouble() : throw Wrong(path, "a number");

    public string Text(string path) =>
        Get(path) is { ValueKind: JsonValueKind.String } value ? value.GetString()! : throw Wrong(path, "a string");

    public JsonElement Get(string path)
    {
        _read[path.Split('.')[0]] = true;
        return Find(path) ?? throw new KeyNotFoundException($"{source} has no key '{path}'.");
    }

    private JsonElement? Find(string path)
    {
        JsonElement value = _root;
        foreach (string key in path.Split('.'))
        {
            if (value.ValueKind != JsonValueKind.Object || !value.TryGetProperty(key, out value))
            {
                return null;
            }
        }

        return value;
    }

    private InvalidDataException Wrong(string path, string expected) =>
        new(string.Create(CultureInfo.InvariantCulture, $"{source}: '{path}' is {Get(path).GetRawText()}, expected {expected}."));
}

/// <summary>The resolved profile of CONTRACT.md section 1. <see cref="Sha256"/> covers the raw bytes of the file.</summary>
internal sealed class BenchProfile : SuiteSettings
{
    private BenchProfile(string path, byte[] bytes)
        : base(path, JsonDocument.Parse(bytes).RootElement) => Sha256 = Convert.ToHexStringLower(SHA256.HashData(bytes));

    public string Sha256 { get; }

    public static BenchProfile Load(string path) => new(path, File.ReadAllBytes(path));

    public static BenchProfile FromEnvironment() =>
        Environment.GetEnvironmentVariable("BENCH_PROFILE") is { Length: > 0 } path && Path.IsPathFullyQualified(path)
            ? Load(path)
            : throw new InvalidOperationException("BENCH_PROFILE must hold the absolute path of the resolved profile.");
}
