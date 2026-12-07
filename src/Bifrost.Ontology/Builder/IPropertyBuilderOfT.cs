using System.Linq.Expressions;

namespace Bifrost.Ontology.Builder;

public interface IPropertyBuilder<T> : IPropertyBuilder
    where T : class
{
    new IPropertyBuilder<T> Required();

    new IPropertyBuilder<T> Computed();

    new IPropertyBuilder<T> Vector(int dimensions);

    IPropertyBuilder<T> DerivedFrom(params Expression<Func<T, object>>[] sources);

    IPropertyBuilder<T> DerivedFromExternal(string domain, string objectType, string property);
}
