using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Text.RegularExpressions;

namespace Bifrost.Contracts;

/// <summary>Reads and writes revision 1 wire contracts with strict envelope validation.</summary>
public static class WireJson
{
    private static readonly ConcurrentDictionary<Type, JsonDocument> Schemas = new();

    /// <summary>Reads a UTF-8 payload after validating its declared wire envelope.</summary>
    /// <typeparam name="T">The generated wire record or enum type.</typeparam>
    /// <param name="utf8Json">The wire message encoded as UTF-8 JSON.</param>
    /// <returns>The validated wire value.</returns>
    public static T Deserialize<T>(ReadOnlyMemory<byte> utf8Json)
    {
        var contract = GetContract<T>();
        using var document = Parse(utf8Json);
        Validate(document.RootElement, contract.Schema);
        return document.RootElement.Deserialize(contract.TypeInfo)
            ?? throw new JsonException("A wire contract cannot be null.");
    }

    /// <summary>Writes a validated wire envelope encoded as UTF-8 JSON.</summary>
    /// <typeparam name="T">The generated wire record or enum type.</typeparam>
    /// <param name="value">The wire value to validate and serialize.</param>
    /// <returns>The serialized UTF-8 payload.</returns>
    public static byte[] Serialize<T>(T value)
    {
        var contract = GetContract<T>();
        var bytes = JsonSerializer.SerializeToUtf8Bytes(value, contract.TypeInfo);
        using var document = Parse(bytes);
        Validate(document.RootElement, contract.Schema);
        return bytes;
    }

    private static JsonDocument Parse(ReadOnlyMemory<byte> utf8Json) =>
        JsonDocument.Parse(utf8Json, new JsonDocumentOptions { AllowDuplicateProperties = false });

    private static (JsonTypeInfo<T> TypeInfo, JsonElement Schema) GetContract<T>()
    {
        var schema = Schemas.GetOrAdd(typeof(T), static type =>
        {
            using var stream = typeof(WireJson).Assembly.GetManifestResourceStream(
                $"Bifrost.Contracts.Schemas.{type.Name}.json");
            return stream is not null && type.Namespace == typeof(WireJson).Namespace
                ? JsonDocument.Parse(stream)
                : throw new NotSupportedException($"No Bifrost wire contract exists for {type.FullName}.");
        });

        return ((JsonTypeInfo<T>)WireJsonContext.Default.GetTypeInfo(typeof(T))!, schema.RootElement);
    }

    private static void Validate(JsonElement value, JsonElement schema) =>
        ValidateValue(value, schema, schema, "$");

    // An application contract defines the structure of this opaque JSON value.
    private static void ValidateValue(JsonElement value, JsonElement rule, JsonElement schema, string path)
    {
        if (rule.TryGetProperty("$ref", out var reference))
        {
            var key = reference.GetString()!["#/$defs/".Length..];
            ValidateValue(value, schema.GetProperty("$defs").GetProperty(key), schema, path);
            return;
        }

        if (!rule.TryGetProperty("type", out var type))
        {
            return;
        }

        switch (type.GetString())
        {
            case "object":
                ValidateObject(value, rule, schema, path);
                break;
            case "boolean":
                if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    throw Invalid(path, "must be a boolean");
                }

                break;
            case "array":
                ValidateArray(value, rule, schema, path);
                break;
            case "string":
                ValidateString(value, rule, path);
                break;
            case "integer":
            case "number":
                ValidateNumber(value, rule, path);
                break;
            default:
                throw new InvalidOperationException($"Unsupported generated schema type '{type.GetString()}'.");
        }
    }

    private static void ValidateArray(JsonElement value, JsonElement rule, JsonElement schema, string path)
    {
        if (value.ValueKind != JsonValueKind.Array)
        {
            throw Invalid(path, "must be an array");
        }

        if (rule.TryGetProperty("maxItems", out var maximum) && value.GetArrayLength() > maximum.GetInt32())
        {
            throw Invalid(path, "exceeds the declared item limit");
        }

        var itemRule = rule.GetProperty("items");
        int index = 0;
        foreach (var item in value.EnumerateArray())
        {
            ValidateValue(item, itemRule, schema, $"{path}[{index++}]");
        }
    }

    private static void ValidateObject(JsonElement value, JsonElement rule, JsonElement schema, string path)
    {
        if (value.ValueKind != JsonValueKind.Object)
        {
            throw Invalid(path, "must be an object");
        }

        var fields = rule.GetProperty("properties");
        foreach (var property in value.EnumerateObject())
        {
            string childPath = $"{path}.{property.Name}";
            if (!fields.TryGetProperty(property.Name, out var propertyRule))
            {
                throw Invalid(childPath, "is an unknown property");
            }

            ValidateValue(property.Value, propertyRule, schema, childPath);
        }

        foreach (var required in rule.GetProperty("required").EnumerateArray())
        {
            var name = required.GetString()!;
            if (!value.TryGetProperty(name, out _))
            {
                throw Invalid($"{path}.{name}", "is required");
            }
        }

        if (!rule.TryGetProperty("dependentRequired", out var dependencies))
        {
            return;
        }

        foreach (var dependency in dependencies.EnumerateObject())
        {
            if (!value.TryGetProperty(dependency.Name, out _))
            {
                continue;
            }

            foreach (var required in dependency.Value.EnumerateArray())
            {
                var name = required.GetString()!;
                if (!value.TryGetProperty(name, out _))
                {
                    throw Invalid($"{path}.{name}", $"is required with {dependency.Name}");
                }
            }
        }
    }

    private static void ValidateString(JsonElement value, JsonElement rule, string path)
    {
        if (value.ValueKind != JsonValueKind.String)
        {
            throw Invalid(path, "must be a string");
        }

        var text = value.GetString()!;
        if (rule.TryGetProperty("const", out var required) && !required.ValueEquals(text))
        {
            throw Invalid(path, "has an unknown wire value");
        }

        if (rule.TryGetProperty("enum", out var members)
            && !members.EnumerateArray().Any(member => member.ValueEquals(text)))
        {
            throw Invalid(path, "has an unknown wire value");
        }

        if (rule.TryGetProperty("pattern", out var pattern)
            && !Regex.IsMatch(text, pattern.GetString()!, RegexOptions.CultureInvariant))
        {
            throw Invalid(path, "has an invalid representation");
        }

        if (rule.TryGetProperty("format", out _)
            && !WireUtcInstantConverter.TryParse(text, out _))
        {
            throw Invalid(path, "must specify a valid calendar instant");
        }

        var length = text.EnumerateRunes().Count();
        if ((rule.TryGetProperty("minLength", out var minimum) && length < minimum.GetInt32())
            || (rule.TryGetProperty("maxLength", out var maximum) && length > maximum.GetInt32()))
        {
            throw Invalid(path, "has a length outside the declared range");
        }
    }

    private static void ValidateNumber(JsonElement value, JsonElement rule, string path)
    {
        if (value.ValueKind != JsonValueKind.Number || !WireIntegerConverter.IsSafeInteger(value.GetDouble()))
        {
            throw Invalid(path, "must be a JSON safe integer");
        }

        var number = value.GetDouble();
        if (rule.TryGetProperty("const", out var required) && number != required.GetDouble())
        {
            throw Invalid(path, "specifies an unsupported schema version");
        }

        if ((rule.TryGetProperty("minimum", out var minimum) && number < minimum.GetDouble())
            || (rule.TryGetProperty("maximum", out var maximum) && number > maximum.GetDouble()))
        {
            throw Invalid(path, "is outside the declared numeric range");
        }
    }

    private static JsonException Invalid(string path, string reason) => new($"{path} {reason}.");
}

internal sealed class WireUtcInstantConverter : JsonConverter<DateTimeOffset>
{
    private const string Format = "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'";

    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        TryParse(reader.GetString(), out var instant) ? instant : throw new JsonException("Invalid UTC instant.");

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.ToUniversalTime().ToString(Format, CultureInfo.InvariantCulture));

    internal static bool TryParse(string? text, out DateTimeOffset instant) =>
        DateTimeOffset.TryParseExact(text, Format, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out instant);
}

internal sealed class WireIntegerConverter : JsonConverter<long>
{
    private const long Maximum = 9_007_199_254_740_991;

    public override long Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var number = reader.GetDouble();
        return IsSafeInteger(number) ? (long)number : throw new JsonException("Invalid JSON integer.");
    }

    public override void Write(Utf8JsonWriter writer, long value, JsonSerializerOptions options)
    {
        if (value is < -Maximum or > Maximum)
        {
            throw new JsonException("JSON integer exceeds the JavaScript safe integer range.");
        }

        writer.WriteNumberValue(value);
    }

    internal static bool IsSafeInteger(double number) => Math.Abs(number) <= Maximum && number == Math.Truncate(number);
}
