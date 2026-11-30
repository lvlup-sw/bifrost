using System.Linq.Expressions;
using System.Text.RegularExpressions;

using Strategos.Ontology.Npgsql.Internal;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests.Internal;

/// <summary>
/// Structural reads go through <c>PgVectorObjectSetProvider.LowerSelect</c>, which
/// resolves the table and calls <see cref="SqlGenerator.BuildSelectQuery"/>.
/// <c>ExecuteAsync</c> and <c>StreamAsync</c> both use that statement and then read
/// every row the server returns. A structural select has to carry a server-side
/// row cap so one call cannot pull the whole table.
/// </summary>
public class UnboundedStructuralSelectTests
{
    /// <summary>
    /// Same ceiling the traversal tool already applies to one MCP page.
    /// </summary>
    private const int MaximumPageSize = 100;

    [Test]
    public async Task BuildSelectQuery_RootRead_IncludesServerSideRowCap()
    {
        var root = new RootExpression(typeof(StoredRecord), "StoredRecord");
        var sql = SelectFor(root);

        await Assert.That(sql).DoesNotContain("WHERE");
        await AssertBounded(sql);
    }

    [Test]
    public async Task BuildSelectQuery_FilteredRead_KeepsServerSideRowCap()
    {
        var root = new RootExpression(typeof(StoredRecord), "StoredRecord");
        Expression<Func<StoredRecord, bool>> predicate = record => record.Id == "kept";
        var sql = SelectFor(new FilterExpression(root, predicate));

        await Assert.That(sql).Contains("WHERE");
        await AssertBounded(sql);
    }

    /// <summary>
    /// Mirrors <c>LowerSelect</c>: table from the expression, WHERE from the translator,
    /// statement from <see cref="SqlGenerator.BuildSelectQuery"/>.
    /// </summary>
    private static string SelectFor(ObjectSetExpression expression)
    {
        var tableName = PgVectorObjectSetProvider.ResolveTableName(expression);
        var translation = ExpressionTranslator.Translate(expression);
        return SqlGenerator.BuildSelectQuery("public", tableName, translation.WhereClause);
    }

    private static async Task AssertBounded(string sql)
    {
        var match = Regex.Match(sql, @"\bLIMIT\s+(\d+)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        var described = match.Success
            ? $"limit={match.Groups[1].Value}; {sql}"
            : $"missing-limit; {sql}";
        await Assert.That(described).StartsWith("limit=");

        var limit = int.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That(limit).IsGreaterThan(0);
        await Assert.That(limit).IsLessThanOrEqualTo(MaximumPageSize);
    }

    private sealed class StoredRecord
    {
        public string Id { get; set; } = "";
    }
}
