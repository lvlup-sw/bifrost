import "./Ontology/decorators.mjs";

using TypeSpec.Reflection;

namespace LevelUp.Bifrost.Contracts;

/**
 * Declares that a namespace is one contract family.
 *
 * The codegen writes one JSON Schema document, one C# file and one Zod module
 * for each family, in place of one file of each kind for each type. The
 * family document is `<name>.json`. Each type that the namespace declares,
 * including the types of its child namespaces, is a member under `$defs`.
 *
 * By default the family has a root type: the member with the name of the
 * family. The document refers to it with `"$ref": "#/$defs/<name>"`, so it
 * validates the root type. A family of independent types, for example the
 * request and response bodies of one API, sets `root: false`. Its document
 * has no `$ref` and no member with the name of the family. A reader selects
 * a member with `<name>.json#/$defs/<Member>`.
 *
 * `tsp compile` rejects a name that is not a PascalCase type name, a family
 * without its root type, a family with `root: false` that declares a type
 * with the family name, two namespaces with the same family name, and a
 * family inside another family.
 */
extern dec family(target: Namespace, name: valueof string, options?: valueof {
  root?: boolean;
});
