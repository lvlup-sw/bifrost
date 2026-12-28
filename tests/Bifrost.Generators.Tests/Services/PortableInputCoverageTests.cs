using System.Collections.Immutable;
using System.Reflection;
using System.Text.Json;
using Bifrost.Services;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Discovers the portable input contract and checks it against the property and JSON fixtures.</summary>
public sealed class PortableInputCoverageTests
{
    /// <summary>
    /// The members that only a format 4 document has. Property-authored C# lowers to format 1 or 2, which refuses
    /// them, so no golden of this test can show them. The format 4 tests of the runtime cover them with the shared
    /// contract fixtures.
    /// </summary>
    private static readonly string[] Format4Only =
    [
        "BindingReference.Expression", "SchemaDefinition.Digest", "SchemaDefinition.Id", "SchemaDefinition.Shape",
        "ServiceDefinition.Features", "ServiceDefinition.Schemas", "WorkflowDefinition.Migrations",
        "WorkflowMigration.SourceGraphDigest", "WorkflowMigration.SourceWorkflow", "WorkflowMigration.State", "WorkflowMigration.Target",
    ];

    [Test]
    public async Task EachPortableFieldAndEnumValueHasAnAuthoredWitness()
    {
        var expected = new HashSet<string>(StringComparer.Ordinal);
        var witnessed = new HashSet<string>(StringComparer.Ordinal);
        Discover(typeof(ServiceDefinition), expected, new HashSet<Type>());
        foreach (var name in new[] { "order-export", "workflow-policies", "compensation-dispatch", "sleep-signal", "assurance", "emitting", "catalog", "exports", "first-child" })
        {
            using var json = JsonDocument.Parse(File.ReadAllText(Path.Combine(
                AppContext.BaseDirectory, "Services", "RouteFixtures", name + ".service.json")));
            Observe(typeof(ServiceDefinition), json.RootElement, witnessed);
        }

        await Assert.That(Format4Only.Except(expected).ToArray()).IsEmpty().Because("each format 4 member that is exempt here exists");
        var missing = expected.Except(witnessed).Except(Format4Only).Order(StringComparer.Ordinal).ToArray();
        await Assert.That(missing).IsEmpty()
            .Because("Each portable field and enum value must appear with a meaningful value in a golden compared with property-authored C#: "
                + string.Join(", ", missing));
    }

    private static void Discover(Type type, HashSet<string> expected, HashSet<Type> visited)
    {
        type = ElementType(type);
        if (!visited.Add(type) || type.Assembly != typeof(ServiceDefinition).Assembly)
        {
            return;
        }

        if (type.IsEnum)
        {
            foreach (var value in Enum.GetNames(type))
            {
                expected.Add(type.Name + "." + value);
            }

            return;
        }

        foreach (var property in Properties(type))
        {
            expected.Add(type.Name + "." + property.Name);
            Discover(property.PropertyType, expected, visited);
        }
    }

    private static void Observe(Type type, JsonElement value, HashSet<string> witnessed)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (value.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in value.EnumerateArray())
            {
                Observe(ElementType(type), item, witnessed);
            }
        }
        else if (type.IsEnum)
        {
            witnessed.Add(type.Name + "." + value.GetString());
        }
        else if (value.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in Properties(type))
            {
                var key = JsonNamingPolicy.CamelCase.ConvertName(property.Name);
                if (!(value.TryGetProperty(key, out var field) && IsMeaningful(field)))
                {
                    continue;
                }

                witnessed.Add(type.Name + "." + property.Name);
                Observe(property.PropertyType, field, witnessed);
            }
        }
    }

    private static bool IsMeaningful(JsonElement field) => field.ValueKind switch
    {
        JsonValueKind.Array => field.GetArrayLength() > 0,
        JsonValueKind.String => !string.IsNullOrEmpty(field.GetString()),
        JsonValueKind.Number => field.GetDouble() != 0,
        JsonValueKind.False or JsonValueKind.Null => false,
        _ => true,
    };

    private static PropertyInfo[] Properties(Type type) =>
        type.GetProperties(BindingFlags.Instance | BindingFlags.Public);

    private static Type ElementType(Type type) =>
        type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ImmutableArray<>)
            ? type.GenericTypeArguments[0] : Nullable.GetUnderlyingType(type) ?? type;
}
