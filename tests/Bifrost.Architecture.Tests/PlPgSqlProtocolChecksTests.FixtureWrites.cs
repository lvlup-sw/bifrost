// =============================================================================
// <copyright file="PlPgSqlProtocolChecksTests.FixtureWrites.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Architecture.Tests;

/// <summary>PG008: the SQL of a test, benchmark or sample does not go around the run gate of the kernel.</summary>
/// <remarks>
/// <para>
/// The kernel holds the run row before it touches a wait row, and takes the queue row last. One statement that writes
/// two of these tables takes its locks in an order that PostgreSQL chooses, so it can deadlock with a running host. A
/// text that writes one of these tables and then the run row takes the two locks in the wrong order.
/// </para>
/// <para>
/// The check reads one string expression of a C# file at a time, with the constants of the same file in place of their
/// names. It does not see a transaction of several commands, a tenant-wide write of one table without the run row, a
/// string that a builder, a variable or a constant of another file puts together, or a lock that an <c>INSERT</c>, a
/// <c>SELECT ... FOR UPDATE</c> or a called function takes. It does not read Python or SQL files.
/// </para>
/// </remarks>
public sealed partial class PlPgSqlProtocolChecksTests
{
    private const string RunGateOwner = "tests/Shared/RunGatedFixtureWrite.cs";

    private const string RunTable = "workflow_run";

    private static readonly CSharpCompilation FixtureStrings =
        Bifrost.Tests.Shared.InMemoryCompilationHost.CreateFromCore("FixtureStrings");

    /// <summary>
    /// PG008: no SQL string outside the owner writes rows of two or more run-gated tables, or the run row after a row of
    /// a run-gated table.
    /// </summary>
    [Test]
    public async Task Pg008_FixtureSql_WritesRunGatedTablesOnlyThroughTheRunGate()
    {
        _ = RepoTree.RequireFile(RunGateOwner);
        var writes = RepoTree.Files(["tests", "benchmarks", "verification", "samples"], "*.cs")
            .Select(static file => (Path: RepoTree.Relative(file), Source: File.ReadAllText(file)))
            .Where(static file => file.Path != RunGateOwner && !file.Path.StartsWith("tests/Bifrost.Architecture.Tests/", StringComparison.Ordinal))
            .SelectMany(static file => FindRunGatedWrites(file.Path, file.Source))
            .ToList();
        var violations = writes.Where(static write => write.BreaksTheGate).Select(static write => write.ToString()).ToList();

        await Assert.That(writes).IsNotEmpty().Because("PG008: fixtures write single run-gated tables, so a scan that finds none is blind.");
        await Assert.That(violations).IsEmpty()
            .Because("PG008: write these tables with RunGatedFixtureWrite, which holds the run rows first and writes the queue row last. Write the run row before them:\n" + string.Join("\n", violations));
    }

    /// <summary>
    /// PG008 broken control: one string that writes two run-gated tables fails, in each form that the tree uses and in
    /// the forms that hide the table: a hole after the schema, a hole in the name, a constant, and <c>MERGE</c>.
    /// </summary>
    [Test]
    [Arguments("""_ = "WITH t AS (UPDATE bifrost_server.workflow_timer SET due_at = $1 RETURNING 1) UPDATE bifrost_server.workflow_queue SET not_before = $1";""", "workflow_queue, workflow_timer")]
    [Arguments("""_ = "DELETE FROM ONLY bifrost_server.workflow_approval; delete\nfrom bifrost_server.workflow_child_link";""", "workflow_approval, workflow_child_link")]
    [Arguments("""_ = $"UPDATE bifrost_server.workflow_join_barrier SET x = {x}; UPDATE bifrost_server.workflow_child_wait SET x = {x}";""", "workflow_child_wait, workflow_join_barrier")]
    [Arguments("""_ = $"UPDATE {PgIdentifier.Quote(schema)}.workflow_timer SET x = 1; UPDATE {schema}.\"workflow_queue\" SET x = 1";""", "workflow_queue, workflow_timer")]
    [Arguments("""_ = $"UPDATE {PgIdentifier.Qualify("bifrost_server", "workflow_signal_cursor")} SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, workflow_signal_cursor")]
    [Arguments("""_ = $"UPDATE {table} SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, {table}")]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_timer SET x = 1; " + ("UPDATE bifrost_server." + "workflow_queue SET x = 1");""", "workflow_queue, workflow_timer")]
    [Arguments("""_ = $"UPDATE bifrost_server.{table} SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, {table}")]
    [Arguments("""_ = $"UPDATE {PgIdentifier.Quote(schema)}.{table} SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, {table}")]
    [Arguments("""_ = $"UPDATE bifrost_server.workflow_{kind} SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, workflow_{kind}")]
    [Arguments("""_ = $"WITH t AS (UPDATE {schema}.{PgIdentifier.Quote("workflow_timer")} SET x = 1 RETURNING 1) UPDATE bifrost_server.workflow_queue SET x = 1";""", "workflow_queue, workflow_timer")]
    [Arguments("""const string NoQueue = "DELETE FROM bifrost_server.workflow_queue;"; _ = NoQueue + "UPDATE bifrost_server.workflow_timer SET x = 1";""", "workflow_queue, workflow_timer")]
    [Arguments("""class F { const string Due = "UPDATE bifrost_server.workflow_timer SET x = 1"; string Both = $"WITH t AS ({Due}) UPDATE bifrost_server.workflow_queue SET x = 1"; }""", "workflow_queue, workflow_timer")]
    [Arguments("""_ = "MERGE INTO bifrost_server.workflow_timer AS t USING x ON true WHEN MATCHED THEN UPDATE SET x = 1; UPDATE BIFROST_SERVER.WORKFLOW_QUEUE SET x = 1";""", "workflow_queue, workflow_timer")]
    [Arguments("""const string A = "UPDATE workflow_timer SET x=1;"; const string B = A; const string C = B; _ = C + "UPDATE workflow_queue SET x=1";""", "workflow_queue, workflow_timer")]
    [Arguments("""class A { const string Table = "workflow_queue"; } class B { const string Table = "workflow_timer"; string Sql = $"UPDATE {Table} SET x=1; UPDATE workflow_queue SET x=1"; }""", "workflow_queue, workflow_timer")]
    public async Task Pg008_BrokenControl_OneStringThatWritesTwoRunGatedTables_Fails(string source, string tables)
    {
        var broken = FindRunGatedWrites("Broken.cs", source).Where(static write => write.BreaksTheGate).ToList();

        await Assert.That(broken.Select(static write => write.ToString())).IsEquivalentTo(["Broken.cs:1: " + tables]);
        await Assert.That(broken[0].Tables.Length).IsEqualTo(2);
    }

    /// <summary>
    /// PG008 broken control: one string that writes a run-gated table and then the run row fails. The kernel takes the run
    /// row first.
    /// </summary>
    [Test]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_timer SET x = 1; UPDATE bifrost_server.workflow_run SET y = 1";""", "workflow_timer, then workflow_run")]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_run SET y = 1; UPDATE bifrost_server.workflow_queue SET x = 1; DELETE FROM bifrost_server.workflow_run";""", "workflow_queue, then workflow_run")]
    [Arguments("""const string NoQueue = "DELETE FROM bifrost_server.workflow_queue WHERE tenant=@tenant;"; _ = NoQueue + "UPDATE bifrost_server.workflow_run SET y = 1";""", "workflow_queue, then workflow_run")]
    [Arguments("""_ = $"UPDATE {table} SET x=1; UPDATE workflow_run SET y=1";""", "{table}, then workflow_run")]
    public async Task Pg008_BrokenControl_OneStringThatWritesTheRunRowAfterARunGatedTable_Fails(string source, string tables)
    {
        var broken = FindRunGatedWrites("Broken.cs", source).Where(static write => write.BreaksTheGate).ToList();

        await Assert.That(broken.Select(static write => write.ToString())).IsEquivalentTo(["Broken.cs:1: " + tables]);
    }

    /// <summary>
    /// PG008 control: a write of one run-gated table passes, with reads and locks of others beside it and with a write of
    /// the run row before it.
    /// </summary>
    [Test]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_queue AS q SET x = 1 FROM bifrost_server.workflow_timer AS t WHERE t.timer_id = q.invocation_id";""")]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_timer SET x = 1; UPDATE bifrost_server.workflow_timer SET y = 1";""")]
    [Arguments("""_ = "UPDATE bifrost_server.workflow_run SET y = 1; UPDATE bifrost_server.workflow_timer SET x = 1";""")]
    [Arguments("""_ = $"SELECT 1 FROM bifrost_server.workflow_run FOR NO KEY UPDATE {wait}; UPDATE bifrost_server.workflow_timer SET x = 1";""")]
    [Arguments("""_ = "INSERT INTO t VALUES (1) ON CONFLICT (k) DO UPDATE SET x = 1; UPDATE bifrost_server.workflow_queue SET x = 1; UPDATE bifrost_server.workflow_run_note SET y = 1";""")]
    public async Task Pg008_AWriteOfOneRunGatedTable_Passes(string source)
    {
        var writes = FindRunGatedWrites("Plain.cs", source).ToList();

        await Assert.That(writes.Count).IsEqualTo(1);
        await Assert.That(writes[0].BreaksTheGate).IsFalse();
    }

    private static IEnumerable<RunGatedWrite> FindRunGatedWrites(string file, string source)
    {
        if (!source.Contains("workflow_", StringComparison.OrdinalIgnoreCase)
            || (!source.Contains("UPDATE", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("DELETE", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("MERGE", StringComparison.OrdinalIgnoreCase)))
        {
            return [];
        }

        var root = SourceText.ParseEveryBranch(source);
        var candidates = root.DescendantNodes().OfType<ExpressionSyntax>()
            .Where(static node => IsText(node) && !(node.Parent is ExpressionSyntax parent && IsText(parent)))
            .ToArray();
        var constants = root.DescendantTokens().Any(static token => token.IsKind(SyntaxKind.ConstKeyword))
            ? FixtureStrings.AddSyntaxTrees(root.SyntaxTree).GetSemanticModel(root.SyntaxTree)
            : null;
        return candidates
            .Where(node => HasSqlWriteHint(node, constants))
            .Select(node => RunGatedWrite.Of(file, node.GetLocation().GetLineSpan().StartLinePosition.Line + 1, Render(node, constants)))
            .Where(static write => write.RunRowIsLate || write.Tables.Any(static table => !table.Contains('{', StringComparison.Ordinal)));
    }

    private static bool HasSqlWriteHint(ExpressionSyntax node, SemanticModel? constants)
    {
        if (constants is not null && !node.IsKind(SyntaxKind.StringLiteralExpression) && !node.IsKind(SyntaxKind.Utf8StringLiteralExpression))
        {
            return true;
        }

        string raw = node.ToString();
        return raw.Contains("UPDATE", StringComparison.OrdinalIgnoreCase)
            || raw.Contains("DELETE", StringComparison.OrdinalIgnoreCase)
            || raw.Contains("MERGE", StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsText(ExpressionSyntax node) => node.Kind()
        is SyntaxKind.StringLiteralExpression
        or SyntaxKind.Utf8StringLiteralExpression
        or SyntaxKind.InterpolatedStringExpression
        or SyntaxKind.AddExpression
        or SyntaxKind.ParenthesizedExpression;

    /// <summary>
    /// The text of a string expression, with the text of a known constant in place of its name. A part that only the run
    /// knows is its source between braces.
    /// </summary>
    private static string Render(SyntaxNode node, SemanticModel? constants) => node switch
    {
        LiteralExpressionSyntax literal => literal.Token.ValueText,
        InterpolatedStringTextSyntax text => text.TextToken.ValueText,
        InterpolatedStringExpressionSyntax interpolated => string.Concat(interpolated.Contents.Select(part => Render(part, constants))),
        BinaryExpressionSyntax sum when sum.IsKind(SyntaxKind.AddExpression) => Render(sum.Left, constants) + Render(sum.Right, constants),
        ParenthesizedExpressionSyntax inner => Render(inner.Expression, constants),
        InterpolationSyntax hole => Render(hole.Expression, constants),
        IdentifierNameSyntax or MemberAccessExpressionSyntax when constants?.GetConstantValue(node) is { HasValue: true, Value: string known } => known,
        _ => "{" + node + "}",
    };

    /// <summary>
    /// The tables that a text writes, in the order of the text. A target that is a hole, or has a hole in its name,
    /// stands under its source, unless the source names a table.
    /// </summary>
    private static string[] WrittenTables(string sql) =>
        [.. RunGatedWriteRegex().Matches(sql)
            .Select(static match => match.Groups["table"].Success ? match.Groups["table"].Value.ToLowerInvariant() : match.Groups["hole"].Value)];

    [GeneratedRegex(
        """
        (?<!\bFOR\s+(?:NO\s+KEY\s+)?)\b(?:UPDATE|DELETE\s+FROM|MERGE\s+INTO)\s+(?:ONLY\s+)?
        (?:(?:"?\w+"?|\{[^}]*\})\.)?
        (?:
            "?(?<table>workflow_(?:timer|approval|signal_cursor|child_link|child_wait|join_barrier|queue|run))\b
            | \{[^}]*\b(?<table>workflow_(?:timer|approval|signal_cursor|child_link|child_wait|join_barrier|queue|run))\b[^}]*\}
            | "?(?<hole>\w*\{[^}]*\}\w*)"?(?!\.)
        )
        """,
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex RunGatedWriteRegex();

    /// <summary>One string expression that writes a run-gated table.</summary>
    /// <param name="File">The file of the expression.</param>
    /// <param name="Line">The line at which the expression starts.</param>
    /// <param name="Tables">The distinct run-gated tables that the text writes, in the order of their names.</param>
    /// <param name="RunRowIsLate">True when the text writes the run row after a row of a run-gated table.</param>
    private sealed record RunGatedWrite(string File, int Line, string[] Tables, bool RunRowIsLate)
    {
        public bool BreaksTheGate => this.Tables.Length > 1 || this.RunRowIsLate;

        public static RunGatedWrite Of(string file, int line, string sql)
        {
            string[] written = WrittenTables(sql);
            string[] gated = [.. written.Where(static table => table != RunTable).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)];
            return new(file, line, gated, written.SkipWhile(static table => table == RunTable).Contains(RunTable, StringComparer.Ordinal));
        }

        public override string ToString() =>
            $"{this.File}:{this.Line}: {string.Join(", ", this.Tables)}{(this.RunRowIsLate ? ", then " + RunTable : string.Empty)}";
    }
}
