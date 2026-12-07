namespace Strategos.Generators.Helpers;

internal sealed partial class StepPlanLowerer
{
    private string StepConfiguration(ExpressionSyntax value)
    {
        var (_, properties) = New(value);
        var name = Parameter("configure");
        var chain = new StringBuilder(name);
        foreach (var property in properties)
        {
            var setting = property.Value;
            var call = property.Key switch
            {
                "Action" => $".Performs({Text(setting)})",
                "RequiredConfidence" => $".RequireConfidence({Text(setting)})",
                "OnLowConfidence" => $".OnLowConfidence({Path(setting, "lowConfidence")})",
                "Compensation" => Compensation(setting),
                "Retry" => Retry(setting),
                "Timeout" => $".WithTimeout({Text(setting)})",
                "Validation" => Validation(setting),
                "Context" => $".WithContext({Context(setting)})",
                _ => throw new InvalidOperationException($"Unsupported step option '{property.Key}'."),
            };
            chain.Append(call);
        }

        return Callback(name, chain);
    }

    private string Compensation(ExpressionSyntax value)
    {
        var (type, properties) = New(value);
        var arguments = new List<string>();
        if (properties.TryGetValue("InverseAction", out var action))
        {
            arguments.Add(Text(action));
        }

        if (properties.TryGetValue("Timeout", out var timeout))
        {
            arguments.Add(Text(timeout));
        }

        return $".Compensate<{TypeName(type.TypeArguments[1])}>({string.Join(", ", arguments)})";
    }

    private string Retry(ExpressionSyntax value)
    {
        var (_, properties) = New(value);
        var delay = properties.TryGetValue("InitialDelay", out var duration) ? ", " + Text(duration) : "";
        return $".WithRetry({Text(properties["MaxAttempts"])}{delay})";
    }

    private string Validation(ExpressionSyntax value)
    {
        var (_, properties) = New(value);
        return $".ValidateState({Text(properties["Predicate"])}, {Text(properties["ErrorMessage"])})";
    }

    private string Context(ExpressionSyntax collection)
    {
        var name = Parameter("context");
        var chain = new StringBuilder(name);
        foreach (var element in Items(collection))
        {
            var (type, properties) = New(element);
            chain.Append(type.Name switch
            {
                "LiteralContext" => $".FromLiteral({Text(properties["Text"])})",
                "StateContext" => $".FromState<{TypeName(type.TypeArguments[1])}>({Text(properties["Selector"])})",
                "RetrievalContext" => $".FromRetrieval<{TypeName(type.TypeArguments[1])}>({Retrieval(element, properties)})",
                _ => throw new InvalidOperationException($"Unsupported context source '{type.Name}'."),
            });
        }

        return Callback(name, chain);
    }

    private string Retrieval(ExpressionSyntax value, Dictionary<string, ExpressionSyntax> properties)
    {
        if (properties.ContainsKey("Query") && properties.ContainsKey("QueryFrom"))
        {
            throw new InvalidOperationException("Use one of Query and QueryFrom for a retrieval source.");
        }

        var name = Parameter("retrieval");
        var chain = new StringBuilder(name);
        foreach (var property in properties)
        {
            switch (property.Key)
            {
                case "Filters":
                    foreach (var filter in Items(property.Value))
                    {
                        var (type, settings) = New(filter);
                        var key = Text(settings["Key"]);
                        chain.Append(type.Name switch
                        {
                            "FixedFilter" => $".Filter({key}, {Text(settings["Value"])})",
                            "StateFilter" => $".Filter<{TypeName(type.TypeArguments[1])}>({key}, {Text(settings["Selector"])})",
                            _ => throw new InvalidOperationException($"Unsupported retrieval filter '{type.Name}'."),
                        });
                    }

                    break;
                case "Query" or "QueryFrom":
                    chain.Append($".Query({Text(property.Value)})");
                    break;
                case "MinRelevance" or "TopK":
                    chain.Append($".{property.Key}({Text(property.Value)})");
                    break;
                default:
                    throw new InvalidOperationException($"Unsupported retrieval option '{property.Key}'.");
            }
        }

        return Callback(name, chain);
    }

    private string Review(ExpressionSyntax value, string method)
    {
        var (type, properties) = New(value);
        var name = Parameter("review");
        var chain = new StringBuilder(name);
        foreach (var property in properties)
        {
            var setting = property.Value;
            switch (property.Key)
            {
                case "Prompt":
                    chain.Append($".WithContext({Text(setting)})");
                    break;
                case "PromptFrom":
                    chain.Append($".WithContextFrom({Text(setting)})");
                    break;
                case "Timeout":
                    chain.Append($".WithTimeout({Text(setting)})");
                    break;
                case "Options":
                    foreach (var option in Items(setting))
                    {
                        var (_, fields) = New(option);
                        var isDefault = fields.TryGetValue("IsDefault", out var flag) ? Text(flag) : "false";
                        chain.Append($".WithOption({Text(fields["Id"])}, {Text(fields["Label"])}, {Text(fields["Description"])}, {isDefault})");
                    }

                    break;
                case "Metadata":
                    foreach (var metadata in Items(setting))
                    {
                        var (_, fields) = New(metadata);
                        var dynamic = fields.TryGetValue("ValueFrom", out var factory);
                        if (dynamic == fields.ContainsKey("Value"))
                        {
                            throw new InvalidOperationException("Review metadata requires one of Value or ValueFrom.");
                        }

                        var accessor = dynamic ? "WithMetadataFrom" : "WithMetadata";
                        chain.Append($".{accessor}({Text(fields["Key"])}, {Text(dynamic ? factory! : fields["Value"])})");
                    }

                    break;
                case "OnTimeout":
                    chain.Append($".OnTimeout({Path(setting, "escalation")})");
                    break;
                case "OnRejection":
                    chain.Append($".OnRejection({Path(setting, "rejection")})");
                    break;
                default:
                    throw new InvalidOperationException($"Unsupported review property '{property.Key}'.");
            }
        }

        return $".{method}<{TypeName(type.TypeArguments[1])}>({Callback(name, chain)})";
    }

    private static string Callback(string parameter, StringBuilder chain) =>
        chain.Length == parameter.Length ? $"{parameter} => {{ }}" : $"{parameter} => {chain}";

    private HashSet<string>? reservedIdentifiers;
    private int parameterNumber;

    private string Parameter(string role)
    {
        if (reservedIdentifiers is null)
        {
            reservedIdentifiers = new HashSet<string>(StringComparer.Ordinal);
            foreach (var token in owner.DescendantTokens())
            {
                if (token.IsKind(SyntaxKind.IdentifierToken)
                    && token.ValueText.StartsWith("__bifrost_", StringComparison.Ordinal))
                {
                    reservedIdentifiers.Add(token.ValueText);
                }
            }
        }

        string name;
        do
        {
            name = "__bifrost_" + role + (++parameterNumber).ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
        while (!reservedIdentifiers.Add(name));

        return name;
    }
}
