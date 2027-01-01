using System.Linq.Expressions;
using System.Reflection;
using Bifrost.Ontology.Builder;

namespace Bifrost.Ontology.Tests.Builder;

public class IActionBuilderTests
{
    [Test]
    public async Task Requires_ExpressionOverload_IsSupportedAndNotObsolete()
    {
        var method = typeof(IActionBuilder<>)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m =>
                m.Name == nameof(IActionBuilder<object>.Requires)
                && m.GetParameters()[0].ParameterType.IsGenericType
                && m.GetParameters()[0].ParameterType.GetGenericTypeDefinition() == typeof(Expression<>));

        var obsolete = method.GetCustomAttribute<ObsoleteAttribute>();

        await Assert.That(obsolete).IsNull();
    }
}
