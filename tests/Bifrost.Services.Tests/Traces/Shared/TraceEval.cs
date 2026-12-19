using System.Text.Json;

namespace Bifrost.Tests.Traces;

/// <summary>
/// Evaluates the small expression language of a trace for the host bindings. A number is a constant,
/// the strings <c>s</c>, <c>r</c> and <c>q</c> are the inputs, and an array is an operator followed by its operands.
/// Every result is kept in the range of a non-negative integer below <see cref="Modulus"/>, so a state fits a 32-bit job.
/// </summary>
public static class TraceEval
{
    /// <summary>The modulus of every value.</summary>
    public const long Modulus = 1_000_000_007;

    /// <summary>Evaluates an integer expression.</summary>
    public static long Number(JsonElement expression, long s, long r = 0, long q = 0) => Normalize(Raw(expression, s, r, q));

    /// <summary>Evaluates a boolean expression: a comparison of two integer expressions.</summary>
    public static bool Truth(JsonElement expression, long s, long r = 0, long q = 0)
    {
        string op = expression[0].GetString()!;
        long a = Raw(expression[1], s, r, q);
        long b = Raw(expression[2], s, r, q);
        return op switch
        {
            "lt" => a < b,
            "le" => a <= b,
            "gt" => a > b,
            "ge" => a >= b,
            "eq" => a == b,
            "ne" => a != b,
            _ => throw new InvalidOperationException($"Unknown comparison '{op}'."),
        };
    }

    private static long Normalize(long value) => ((value % Modulus) + Modulus) % Modulus;

    private static long Raw(JsonElement expression, long s, long r, long q)
    {
        switch (expression.ValueKind)
        {
            case JsonValueKind.Number:
                return expression.GetInt64();
            case JsonValueKind.String:
                return expression.GetString() switch
                {
                    "s" => s,
                    "r" => r,
                    "q" => q,
                    var other => throw new InvalidOperationException($"Unknown input '{other}'."),
                };
            case JsonValueKind.Array:
                string op = expression[0].GetString()!;
                long a = Raw(expression[1], s, r, q);
                long b = Raw(expression[2], s, r, q);
                return op switch
                {
                    "add" => Normalize(a + b),
                    "sub" => Normalize(a - b),
                    "mul" => Normalize(a * b),
                    _ => throw new InvalidOperationException($"Unknown operator '{op}'."),
                };
            default:
                throw new InvalidOperationException("An expression is a number, an input name or an array.");
        }
    }
}
