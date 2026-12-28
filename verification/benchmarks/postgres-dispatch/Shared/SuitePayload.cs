using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace PostgresDispatchBench;

/// <summary>The payload generator of CONTRACT.md section 7. <c>testdata/payloads.py</c> is the reference.</summary>
internal static class SuitePayload
{
    private const ulong Golden = 0x9E3779B97F4A7C15;
    private const string Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    private const string Fixed = "\"status\":\"open\",";

    /// <summary>Returns <paramref name="bytes"/> ASCII characters for run <paramref name="index"/>; <paramref name="kind"/> is <c>json</c> or <c>random</c>.</summary>
    public static string Create(string kind, int seed, int index, int bytes)
    {
        bool json = kind switch
        {
            "json" => true,
            "random" => false,
            _ => throw new ArgumentException($"Unknown payload kind '{kind}'."),
        };
        ArgumentOutOfRangeException.ThrowIfNegative(seed);
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        return string.Create(bytes, (State: (ulong)seed ^ unchecked((ulong)index * Golden), json), static (text, source) =>
        {
            ulong state = source.State;
            for (int at = 0; at < text.Length; at++)
            {
                text[at] = source.json && (at / 16) % 4 != 0 ? Fixed[at % 16] : Alphabet[(int)(Next(ref state) & 63)];
            }
        });
    }

    /// <summary>The first 16 hexadecimal digits of the SHA-256 of the UTF-8 bytes.</summary>
    public static string Checksum(string payload) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(payload)))[..16];

    /// <summary>Checks the generator against the reference vectors in this assembly and returns how many it checked.</summary>
    public static int VerifyVectors()
    {
        using Stream stream = typeof(SuitePayload).Assembly.GetManifestResourceStream("payloads.json")
            ?? throw new InvalidOperationException("The assembly has no payload vectors. Import Shared/Suite.props.");
        using JsonDocument vectors = JsonDocument.Parse(stream);
        return VerifyVectors(vectors.RootElement);
    }

    internal static int VerifyVectors(JsonElement vectors)
    {
        int count = 0;
        foreach (JsonElement item in vectors.EnumerateArray())
        {
            var vector = new SuiteSettings($"Payload vector {count++}", item);
            string text = Create(vector.Text("kind"), vector.Int("seed"), vector.Int("index"), vector.Int("size"));
            if (!text.StartsWith(vector.Text("head"), StringComparison.Ordinal) || Checksum(text) != vector.Text("checksum"))
            {
                throw new InvalidOperationException($"The payload generator does not match the reference vector {item.GetRawText()}.");
            }
        }

        return count > 0 ? count : throw new InvalidOperationException("The payload vector file is empty.");
    }

    private static ulong Next(ref ulong state)
    {
        unchecked
        {
            ulong z = state += Golden;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EB;
            return z ^ (z >> 31);
        }
    }
}
