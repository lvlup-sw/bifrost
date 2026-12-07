namespace Bifrost.Generators.Helpers;

internal sealed partial class StepPlanLowerer
{
    private string? SagaStepConfiguration(Dictionary<string, ExpressionSyntax> args)
    {
        if (args.TryGetValue("options", out var explicitOptions))
        {
            return StepConfiguration(explicitOptions);
        }

        var hasInlineOptions = args.ContainsKey("action")
            || args.ContainsKey("confidence")
            || args.ContainsKey("onLowConfidence")
            || args.ContainsKey("compensate")
            || args.ContainsKey("retryCount")
            || args.ContainsKey("timeout")
            || args.ContainsKey("validate")
            || args.ContainsKey("context");
        if (!hasInlineOptions)
        {
            return null;
        }

        var name = Parameter("configure");
        var chain = new StringBuilder(name);
        if (args.TryGetValue("action", out var action))
        {
            chain.Append($".Performs({Text(action)})");
        }

        if (args.TryGetValue("confidence", out var confidence))
        {
            chain.Append($".RequireConfidence({Text(confidence)})");
        }

        if (args.TryGetValue("onLowConfidence", out var lowConfidence))
        {
            chain.Append($".OnLowConfidence({Path(lowConfidence, "lowConfidence")})");
        }

        if (args.TryGetValue("compensate", out var compensate))
        {
            chain.Append(Compensation(compensate));
        }

        if (args.TryGetValue("retryCount", out var retryCount))
        {
            var delay = args.TryGetValue("retryDelay", out var retryDelay) ? ", " + Text(retryDelay) : string.Empty;
            chain.Append($".WithRetry({Text(retryCount)}{delay})");
        }

        if (args.TryGetValue("timeout", out var timeout))
        {
            chain.Append($".WithTimeout({Text(timeout)})");
        }

        if (args.TryGetValue("validate", out var validate))
        {
            var message = args.TryGetValue("validationError", out var validationError)
                ? Text(validationError)
                : "\"Validation failed.\"";
            chain.Append($".ValidateState({Text(validate)}, {message})");
        }

        if (args.TryGetValue("context", out var context))
        {
            chain.Append($".WithContext({Context(context)})");
        }

        return Callback(name, chain);
    }

    private string SagaSwitchCase(ExpressionSyntax item, string factoryPrefix)
    {
        if (TryGetSagaFactoryCall(item, out var caseInvocation, out var caseMethod))
        {
            if (caseMethod.Name == "Case")
            {
                var caseArgs = SagaArguments(caseInvocation, caseMethod, preserveNullLiteral: true);
                return factoryPrefix + "When(" + Text(caseArgs["value"]) + ", " + Path(caseArgs["steps"], "branch") + ")";
            }

            if (caseMethod.Name == "Default")
            {
                var defaultArgs = SagaArguments(caseInvocation, caseMethod);
                return factoryPrefix + "Otherwise(" + Path(defaultArgs["steps"], "branch") + ")";
            }
        }

        var choice = New(item).Settings;
        return factoryPrefix + (choice.TryGetValue("Value", out var match) ? "When(" + Text(match) + ", " : "Otherwise(") +
            Path(choice["Steps"], "branch") + ")";
    }

    private (ExpressionSyntax Trigger, ExpressionSyntax Evidence) SagaDiagnosticTrigger(ExpressionSyntax item)
    {
        if (TryGetSagaFactoryCall(item, out var triggerInvocation, out var triggerMethod) && triggerMethod.Name == "Trigger")
        {
            var triggerArgs = SagaArguments(triggerInvocation, triggerMethod);
            return (triggerArgs["trigger"], triggerArgs["evidence"]);
        }

        var trigger = New(item).Settings;
        return (trigger["Trigger"], trigger["Evidence"]);
    }

    private string SagaReview(ITypeSymbol approverType, Dictionary<string, ExpressionSyntax> args, string method)
    {
        var name = Parameter("review");
        var chain = new StringBuilder(name);
        if (args.TryGetValue("prompt", out var prompt))
        {
            chain.Append($".WithContext({Text(prompt)})");
        }

        if (args.TryGetValue("promptFrom", out var promptFrom))
        {
            chain.Append($".WithContextFrom({Text(promptFrom)})");
        }

        if (args.TryGetValue("timeout", out var timeout))
        {
            chain.Append($".WithTimeout({Text(timeout)})");
        }

        if (args.TryGetValue("options", out var options))
        {
            foreach (var option in Items(options))
            {
                if (TryGetSagaFactoryCall(option, out var optInvocation, out var optMethod) && optMethod.Name == "Option")
                {
                    var optArgs = SagaArguments(optInvocation, optMethod);
                    var description = optArgs.TryGetValue("description", out var desc) ? Text(desc) : "\"\"";
                    var isDefault = optArgs.TryGetValue("isDefault", out var flag) ? Text(flag) : "false";
                    chain.Append($".WithOption({Text(optArgs["id"])}, {Text(optArgs["label"])}, {description}, {isDefault})");
                }
                else
                {
                    var (_, fields) = New(option);
                    var isDefault = fields.TryGetValue("IsDefault", out var flag) ? Text(flag) : "false";
                    chain.Append($".WithOption({Text(fields["Id"])}, {Text(fields["Label"])}, {Text(fields["Description"])}, {isDefault})");
                }
            }
        }

        if (args.TryGetValue("metadata", out var metadata))
        {
            foreach (var entry in Items(metadata))
            {
                if (TryGetSagaFactoryCall(entry, out var metaInvocation, out var metaMethod) &&
                    metaMethod.Name is "Metadata" or "MetadataFrom")
                {
                    var metaArgs = SagaArguments(metaInvocation, metaMethod, preserveNullLiteral: true);
                    if (metaMethod.Name == "MetadataFrom")
                    {
                        chain.Append($".WithMetadataFrom({Text(metaArgs["key"])}, {Text(metaArgs["valueFrom"])})");
                    }
                    else
                    {
                        chain.Append($".WithMetadata({Text(metaArgs["key"])}, {Text(metaArgs["value"])})");
                    }
                }
                else
                {
                    var (_, fields) = New(entry);
                    var dynamic = fields.TryGetValue("ValueFrom", out var factory);
                    if (dynamic == fields.ContainsKey("Value"))
                    {
                        throw new InvalidOperationException("Review metadata requires one of Value or ValueFrom.");
                    }

                    var accessor = dynamic ? "WithMetadataFrom" : "WithMetadata";
                    chain.Append($".{accessor}({Text(fields["Key"])}, {Text(dynamic ? factory! : fields["Value"])})");
                }
            }
        }

        if (args.TryGetValue("onTimeout", out var onTimeout))
        {
            chain.Append($".OnTimeout({Path(onTimeout, "escalation")})");
        }

        if (args.TryGetValue("onRejected", out var onRejected))
        {
            chain.Append($".OnRejection({Path(onRejected, "rejection")})");
        }

        return $".{method}<{TypeName(approverType)}>({Callback(name, chain)})";
    }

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
        if (TryGetSagaFactoryCall(value, out var compInvocation, out var compMethod) && compMethod.Name == "Compensate")
        {
            var compArgs = SagaArguments(compInvocation, compMethod);
            var compCallArgs = new List<string>();
            if (compArgs.TryGetValue("inverseAction", out var compAction))
            {
                compCallArgs.Add(Text(compAction));
            }

            if (compArgs.TryGetValue("timeout", out var compTimeout))
            {
                compCallArgs.Add(Text(compTimeout));
            }

            return $".Compensate<{TypeName(compMethod.TypeArguments[0])}>({string.Join(", ", compCallArgs)})";
        }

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
            if (TryGetSagaFactoryCall(element, out var ctxInvocation, out var ctxMethod))
            {
                var ctxArgs = SagaArguments(ctxInvocation, ctxMethod);
                chain.Append(ctxMethod.Name switch
                {
                    "LiteralContext" => $".FromLiteral({Text(ctxArgs["text"])})",
                    "StateContext" => $".FromState<{TypeName(ctxMethod.TypeArguments[0])}>({Text(ctxArgs["selector"])})",
                    "Retrieve" => $".FromRetrieval<{TypeName(ctxMethod.TypeArguments[0])}>({SagaRetrieval(ctxArgs)})",
                    _ => throw new InvalidOperationException($"Unsupported context source '{ctxMethod.Name}'."),
                });
                continue;
            }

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

    private string SagaRetrieval(Dictionary<string, ExpressionSyntax> args)
    {
        if (args.ContainsKey("query") && args.ContainsKey("queryFrom"))
        {
            throw new InvalidOperationException("Use one of Query and QueryFrom for a retrieval source.");
        }

        var name = Parameter("retrieval");
        var chain = new StringBuilder(name);
        if (args.TryGetValue("query", out var query))
        {
            chain.Append($".Query({Text(query)})");
        }
        else if (args.TryGetValue("queryFrom", out var queryFrom))
        {
            chain.Append($".Query({Text(queryFrom)})");
        }

        if (args.TryGetValue("topK", out var topK))
        {
            chain.Append($".TopK({Text(topK)})");
        }

        if (args.TryGetValue("minRelevance", out var minRelevance))
        {
            chain.Append($".MinRelevance({Text(minRelevance)})");
        }

        if (args.TryGetValue("filters", out var filters))
        {
            foreach (var filter in Items(filters))
            {
                if (TryGetSagaFactoryCall(filter, out var filterInvocation, out var filterMethod) && filterMethod.Name == "Filter")
                {
                    var filterArgs = SagaArguments(filterInvocation, filterMethod);
                    if (filterMethod.TypeArguments.Length == 1)
                    {
                        chain.Append($".Filter<{TypeName(filterMethod.TypeArguments[0])}>({Text(filterArgs["key"])}, {Text(filterArgs["selector"])})");
                    }
                    else
                    {
                        chain.Append($".Filter({Text(filterArgs["key"])}, {Text(filterArgs["value"])})");
                    }
                }
                else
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
            }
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
