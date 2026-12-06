using System.Text;

using Strategos.Services;

namespace Strategos.Execution;

/// <summary>Binds a pool's declared fairness projection to a typed function in the local dispatcher.</summary>
public sealed class LocalFairnessBinding
{
    private readonly Type inputType;
    private readonly Delegate select;

    private LocalFairnessBinding(string pool, BindingReference requirement, Type inputType, Delegate select)
    {
        this.Pool = pool;
        this.Requirement = requirement;
        this.inputType = inputType;
        this.select = select;
    }

    internal string Pool { get; }

    internal BindingReference Requirement { get; }

    /// <summary>Registers the named projection for the pool's exact input schema.</summary>
    public static LocalFairnessBinding Create<T>(string pool, string binding, Schema<T> input, Func<T, string> select)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentException.ThrowIfNullOrWhiteSpace(binding);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(select);
        return new(pool, new(binding, [input.Id], PlatformSchemas.FairnessKey), typeof(T), select);
    }

    internal bool Matches(BindingReference required) =>
        this.Requirement.Id == required.Id && this.Requirement.OutputSchema == required.OutputSchema &&
        this.Requirement.InputSchemas.SequenceEqual(required.InputSchemas, StringComparer.Ordinal);

    internal string Select<T>(T input)
    {
        if (typeof(T) != this.inputType)
        {
            throw new InvalidOperationException("The fairness projection is bound to a different input type.");
        }

        string key = ((Func<T, string>)this.select)(input);
        if (key is null || key.Contains('\0', StringComparison.Ordinal) || (key.Length > 170 && Encoding.UTF8.GetByteCount(key) > 512))
        {
            throw new InvalidOperationException("The fairness projection must return a bounded key without NUL characters.");
        }

        return key;
    }
}
