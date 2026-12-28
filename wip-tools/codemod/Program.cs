using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.MSBuild;
using Microsoft.CodeAnalysis.Text;

namespace Codemod;

internal static class Program
{
    private static readonly List<string> Report = new();
    private static readonly List<string> Stats = new();

    public static async Task<int> Main(string[] args)
    {
        if (args.Length < 2)
        {
            Console.Error.WriteLine("usage: codemod <report|apply> <project.csproj> [--ns Bifrost.Postgres] [--root /repo] [--stats file] [--only substr] [--overrides file]");
            return 2;
        }

        bool apply = args[0] == "apply";
        string projectPath = Path.GetFullPath(args[1]);
        string ns = "Bifrost.Postgres";
        string root = "/home/user/bifrost-fix/";
        string? statsFile = null;
        string? only = null;
        string? overridesFile = null;
        for (int i = 2; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--ns": ns = args[++i]; break;
                case "--root": root = args[++i]; break;
                case "--stats": statsFile = args[++i]; break;
                case "--only": only = args[++i]; break;
                case "--overrides": overridesFile = args[++i]; break;
            }
        }

        var overrides = new Dictionary<string, string[]>();
        if (overridesFile is not null && File.Exists(overridesFile))
        {
            foreach (string line in File.ReadAllLines(overridesFile))
            {
                if (line.Length == 0 || line[0] == '#')
                {
                    continue;
                }

                string[] parts = line.Split('\t');
                overrides[parts[0]] = parts[1..];
            }
        }

        using var ws = MSBuildWorkspace.Create(new Dictionary<string, string> { ["Configuration"] = "Debug" });
        ws.RegisterWorkspaceFailedHandler(e =>
        {
            if (e.Diagnostic.Kind == WorkspaceDiagnosticKind.Failure)
            {
                Console.Error.WriteLine("WS: " + e.Diagnostic.Message);
            }
        });
        var project = await ws.OpenProjectAsync(projectPath);
        var comp = await project.GetCompilationAsync() ?? throw new InvalidOperationException("no compilation");
        var npgColl = comp.GetTypeByMetadataName("Npgsql.NpgsqlParameterCollection");
        if (npgColl is null)
        {
            Console.Error.WriteLine("Npgsql.NpgsqlParameterCollection not found in " + projectPath);
        }

        int files = 0;
        foreach (var doc in project.Documents)
        {
            string? path = doc.FilePath;
            if (path is null || !path.StartsWith(root, StringComparison.Ordinal))
            {
                continue;
            }

            string rel = path.Substring(root.Length);
            if (rel.Contains("/obj/") || rel.Contains("/bin/") || rel.Contains("/Generated/") || rel.EndsWith(".g.cs", StringComparison.Ordinal)
                || rel.StartsWith("eng/Bifrost.Analyzers/", StringComparison.Ordinal) || rel.StartsWith("tests/Bifrost.Analyzers.Tests/", StringComparison.Ordinal))
            {
                continue;
            }

            if (only is not null && !rel.Contains(only))
            {
                continue;
            }

            var text = await doc.GetTextAsync();
            string original = text.ToString();
            if (!original.Contains("AddWithValue", StringComparison.Ordinal))
            {
                continue;
            }

            var tree = await doc.GetSyntaxTreeAsync() ?? throw new InvalidOperationException();
            var model = comp.GetSemanticModel(tree);
            var rewriter = new FileRewriter(rel, original, (CompilationUnitSyntax)await tree.GetRootAsync(), model, npgColl, ns, overrides, Report, Stats);
            string? updated = rewriter.Run();
            if (updated is null || updated == original)
            {
                continue;
            }

            files++;
            if (!apply)
            {
                continue;
            }

            byte[] diskBytes = await File.ReadAllBytesAsync(path);
            bool bom = diskBytes.Length >= 3 && diskBytes[0] == 0xEF && diskBytes[1] == 0xBB && diskBytes[2] == 0xBF;
            string disk = new UTF8Encoding(false).GetString(diskBytes, bom ? 3 : 0, diskBytes.Length - (bom ? 3 : 0));
            if (disk != original)
            {
                Report.Add($"STALE\t{rel}\tfile changed on disk since load; skipped");
                continue;
            }

            await File.WriteAllTextAsync(path, updated, new UTF8Encoding(bom));
        }

        foreach (string line in Report)
        {
            Console.WriteLine(line);
        }

        Console.WriteLine($"SUMMARY\tfiles={files}\trewritten={Stats.Count}\treported={Report.Count}");
        if (statsFile is not null)
        {
            await File.AppendAllLinesAsync(statsFile, Stats);
        }

        return 0;
    }
}

internal sealed class FileRewriter
{
    private readonly string rel;
    private readonly string original;
    private readonly CompilationUnitSyntax root;
    private readonly SemanticModel model;
    private readonly INamedTypeSymbol? npgColl;
    private readonly string ns;
    private readonly Dictionary<string, string[]> overrides;
    private readonly List<string> report;
    private readonly List<string> stats;
    private readonly string newline;

    public FileRewriter(string rel, string original, CompilationUnitSyntax root, SemanticModel model, INamedTypeSymbol? npgColl, string ns,
        Dictionary<string, string[]> overrides, List<string> report, List<string> stats)
    {
        this.rel = rel;
        this.original = original;
        this.root = root;
        this.model = model;
        this.npgColl = npgColl;
        this.ns = ns;
        this.overrides = overrides;
        this.report = report;
        this.stats = stats;
        this.newline = original.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";
    }

    private sealed record Site(StatementSyntax? First, StatementSyntax? Last, TextSpan InlineSpan, string Recv, string Call, string Method, string How, int Line, string? Pre);

    private sealed record ValueInfo(ITypeSymbol? Type, bool Nullable, string Text, string How, string? Unsupported);

    public string? Run()
    {
        var sites = new List<Site>();
        foreach (var inv in this.root.DescendantNodes().OfType<InvocationExpressionSyntax>())
        {
            ExpressionSyntax? recvExpr;
            switch (inv.Expression)
            {
                case MemberAccessExpressionSyntax { Name.Identifier.Text: "AddWithValue" } ma:
                    recvExpr = ma.Expression;
                    break;
                case MemberBindingExpressionSyntax { Name.Identifier.Text: "AddWithValue" }:
                    this.Rep("FORM", inv, "conditional access receiver");
                    continue;
                default:
                    continue;
            }

            var site = this.TrySite(inv, recvExpr);
            if (site is not null)
            {
                sites.Add(site);
            }
        }

        if (sites.Count == 0)
        {
            return null;
        }

        var edits = new List<(TextSpan Span, string Text)>();
        sites.Sort((a, b) => SiteStart(a).CompareTo(SiteStart(b)));
        int i = 0;
        while (i < sites.Count)
        {
            var s = sites[i];
            if (s.First is null || s.Last is null)
            {
                edits.Add((s.InlineSpan, $"PgParamBuilder.For({s.Recv}).{s.Call}"));
                this.Stat(s, "inline");
                i++;
                continue;
            }

            int j = i;
            while (j + 1 < sites.Count && sites[j + 1].First is { } nextFirst && sites[j + 1].Recv == s.Recv
                && NextSibling(sites[j].Last!) == nextFirst && OnlySingleNewlineBetween(sites[j].Last!, nextFirst))
            {
                j++;
            }

            var span = TextSpan.FromBounds(s.First.SpanStart, sites[j].Last!.Span.End);
            string indent = this.LineIndent(s.First.SpanStart);
            var preText = new StringBuilder();
            for (int k = i; k <= j; k++)
            {
                if (sites[k].Pre is { } preStatement)
                {
                    preText.Append(preStatement).Append(this.newline).Append(indent);
                }
            }

            if (j == i)
            {
                edits.Add((span, $"{preText}PgParamBuilder.For({s.Recv}).{s.Call};"));
                this.Stat(s, "single");
            }
            else
            {
                var sb = new StringBuilder();
                sb.Append(preText);
                sb.Append("PgParamBuilder.For(").Append(s.Recv).Append(')');
                for (int k = i; k <= j; k++)
                {
                    sb.Append(this.newline).Append(indent).Append("    .").Append(this.Reindent(sites[k].Call));
                    this.Stat(sites[k], "chain");
                }

                sb.Append(';');
                edits.Add((span, sb.ToString()));
            }

            i = j + 1;
        }

        var needed = new List<string> { this.ns };
        if (sites.Any(x => x.How == "override" && x.Call.Contains("NpgsqlDbType.", StringComparison.Ordinal)))
        {
            needed.Add("NpgsqlTypes");
        }

        var usingEdits = new SortedDictionary<int, List<(string Ns, string Text)>>();
        foreach (string n in needed)
        {
            if (this.UsingEdit(n) is { } ue)
            {
                if (!usingEdits.TryGetValue(ue.Span.Start, out var list))
                {
                    usingEdits[ue.Span.Start] = list = new List<(string, string)>();
                }

                list.Add((n, ue.Text));
            }
        }

        foreach (var (pos, list) in usingEdits)
        {
            list.Sort((a, b) => string.Compare(a.Ns, b.Ns, StringComparison.OrdinalIgnoreCase));
            edits.Add((new TextSpan(pos, 0), string.Concat(list.Select(x => x.Text))));
        }

        edits.Sort((a, b) => b.Span.Start.CompareTo(a.Span.Start));
        var result = new StringBuilder(this.original);
        int lastStart = int.MaxValue;
        foreach (var (span, text) in edits)
        {
            if (span.End > lastStart)
            {
                throw new InvalidOperationException($"overlapping edits in {this.rel} at {span}");
            }

            result.Remove(span.Start, span.Length);
            result.Insert(span.Start, text);
            lastStart = span.Start;
        }

        return result.ToString();
    }

    private static int SiteStart(Site s) => s.First?.SpanStart ?? s.InlineSpan.Start;

    private static StatementSyntax? NextSibling(StatementSyntax s)
    {
        switch (s.Parent)
        {
            case BlockSyntax b:
            {
                int idx = b.Statements.IndexOf(s);
                return idx + 1 < b.Statements.Count ? b.Statements[idx + 1] : null;
            }

            case SwitchSectionSyntax sec:
            {
                int idx = sec.Statements.IndexOf(s);
                return idx + 1 < sec.Statements.Count ? sec.Statements[idx + 1] : null;
            }

            case GlobalStatementSyntax g when g.Parent is CompilationUnitSyntax cu:
            {
                int idx = cu.Members.IndexOf(g);
                return idx + 1 < cu.Members.Count && cu.Members[idx + 1] is GlobalStatementSyntax ng ? ng.Statement : null;
            }

            default:
                return null;
        }
    }

    private static bool OnlyWhitespace(StatementSyntax a, StatementSyntax b, out int newlines)
    {
        newlines = 0;
        foreach (var t in a.GetTrailingTrivia().Concat(b.GetLeadingTrivia()))
        {
            if (t.IsKind(SyntaxKind.EndOfLineTrivia))
            {
                newlines++;
            }
            else if (!t.IsKind(SyntaxKind.WhitespaceTrivia))
            {
                return false;
            }
        }

        return true;
    }

    private static bool OnlySingleNewlineBetween(StatementSyntax a, StatementSyntax b) => OnlyWhitespace(a, b, out int n) && n == 1;

    private string LineIndent(int position)
    {
        int lineStart = position;
        while (lineStart > 0 && this.original[lineStart - 1] != '\n')
        {
            lineStart--;
        }

        int end = lineStart;
        while (end < this.original.Length && (this.original[end] == ' ' || this.original[end] == '\t'))
        {
            end++;
        }

        return this.original.Substring(lineStart, end - lineStart);
    }

    private string Reindent(string call)
    {
        if (!call.Contains('\n'))
        {
            return call;
        }

        var parsed = SyntaxFactory.ParseExpression(call);
        foreach (var tok in parsed.DescendantTokens())
        {
            if (tok.Text.Contains('\n') && !tok.IsKind(SyntaxKind.MultiLineRawStringLiteralToken)
                && !tok.IsKind(SyntaxKind.InterpolatedRawStringEndToken) && !tok.IsKind(SyntaxKind.InterpolatedMultiLineRawStringStartToken))
            {
                return call;
            }

            if (tok.IsKind(SyntaxKind.InterpolatedStringTextToken) || tok.IsKind(SyntaxKind.InterpolatedVerbatimStringStartToken))
            {
                if (parsed.ToFullString().Contains("@\"", StringComparison.Ordinal))
                {
                    return call;
                }
            }
        }

        return call.Replace("\n", "\n    ", StringComparison.Ordinal);
    }

    private void Rep(string kind, SyntaxNode node, string detail)
    {
        var pos = node.GetLocation().GetLineSpan().StartLinePosition;
        string lineText = this.root.SyntaxTree.GetText().Lines[pos.Line].ToString().Trim();
        this.report.Add($"{kind}\t{this.rel}:{pos.Line + 1}\t{detail}\t{lineText}");
    }

    private void Stat(Site s, string shape) => this.stats.Add($"{this.rel}:{s.Line}\t{s.Method}\t{s.How}\t{shape}");

    private Site? TrySite(InvocationExpressionSyntax inv, ExpressionSyntax recvExpr)
    {
        var symInfo = this.model.GetSymbolInfo(inv);
        var sym = symInfo.Symbol as IMethodSymbol ?? symInfo.CandidateSymbols.OfType<IMethodSymbol>().FirstOrDefault();
        if (sym is null)
        {
            this.Rep("UNBOUND", inv, "no symbol");
            return null;
        }

        if (this.npgColl is null || !SymbolEqualityComparer.Default.Equals(sym.ContainingType, this.npgColl))
        {
            this.Rep("NONNPGSQL", inv, sym.ContainingType.ToDisplayString());
            return null;
        }

        var argList = inv.ArgumentList.Arguments;
        if (argList.Any(a => a.NameColon is not null) || argList.Count != sym.Parameters.Length)
        {
            this.Rep("FORM", inv, "named or mismatched arguments");
            return null;
        }

        ArgumentSyntax? nameArg = null;
        ArgumentSyntax? typeArg = null;
        ArgumentSyntax valueArg = argList[^1];
        for (int p = 0; p < sym.Parameters.Length - 1; p++)
        {
            var pt = sym.Parameters[p].Type;
            if (pt.SpecialType == SpecialType.System_String && p == 0)
            {
                nameArg = argList[p];
            }
            else if (pt.Name == "NpgsqlDbType")
            {
                typeArg = argList[p];
            }
            else
            {
                this.Rep("FORM", inv, "unsupported overload " + sym.ToDisplayString());
                return null;
            }
        }

        string recv = recvExpr.ToString();
        if (recv.Contains('\n'))
        {
            this.Rep("FORM", inv, "multi-line receiver");
            return null;
        }

        if (inv.DescendantNodes().OfType<AwaitExpressionSyntax>().Any())
        {
            this.Rep("AWAIT", inv, "await inside arguments");
            return null;
        }

        // Context classification.
        StatementSyntax? first = null;
        StatementSyntax? last = null;
        TextSpan inlineSpan = default;
        ExpressionSyntax? pinnedExpr = typeArg?.Expression;
        var parent = inv.Parent;
        switch (parent)
        {
            case ExpressionStatementSyntax es:
                first = last = es;
                break;
            case MemberAccessExpressionSyntax { Name.Identifier.Text: "NpgsqlDbType" } pma
                when pma.Expression == inv && pma.Parent is AssignmentExpressionSyntax asg && asg.Left == pma && asg.Parent is ExpressionStatementSyntax es2 && typeArg is null:
                first = last = es2;
                pinnedExpr = asg.Right;
                break;
            case AssignmentExpressionSyntax { Left: IdentifierNameSyntax { Identifier.Text: "_" } } dasg when dasg.Parent is ExpressionStatementSyntax es3:
                first = last = es3;
                break;
            case LambdaExpressionSyntax lam when lam.ExpressionBody == inv:
            {
                var conv = this.model.GetTypeInfo(lam).ConvertedType as INamedTypeSymbol;
                if (conv?.DelegateInvokeMethod is not { ReturnsVoid: true })
                {
                    this.Rep("RESULT", inv, "lambda returns value: " + conv?.ToDisplayString());
                    return null;
                }

                inlineSpan = inv.Span;
                break;
            }

            case ArrowExpressionClauseSyntax arrow:
            {
                bool isVoid = arrow.Parent switch
                {
                    MethodDeclarationSyntax m => m.ReturnType is PredefinedTypeSyntax { Keyword.Text: "void" },
                    LocalFunctionStatementSyntax lf => lf.ReturnType is PredefinedTypeSyntax { Keyword.Text: "void" },
                    _ => false,
                };
                if (!isVoid)
                {
                    this.Rep("RESULT", inv, "expression-bodied member returns value");
                    return null;
                }

                inlineSpan = inv.Span;
                break;
            }

            case EqualsValueClauseSyntax { Parent: VariableDeclaratorSyntax { Parent: VariableDeclarationSyntax { Variables.Count: 1, Parent: LocalDeclarationStatementSyntax lds } } vd }
                when typeArg is null:
            {
                var next = NextSibling(lds);
                string local = vd.Identifier.Text;
                if (next is ExpressionStatementSyntax
                    {
                        Expression: AssignmentExpressionSyntax
                        {
                            Left: MemberAccessExpressionSyntax { Expression: IdentifierNameSyntax lid, Name.Identifier.Text: "NpgsqlDbType" },
                        } pinAsg,
                    } nextEs
                    && lid.Identifier.Text == local
                    && lds.Parent!.DescendantNodes().OfType<IdentifierNameSyntax>().Count(id => id.Identifier.Text == local) == 1
                    && OnlyWhitespace(lds, nextEs, out _))
                {
                    first = lds;
                    last = nextEs;
                    pinnedExpr = pinAsg.Right;
                    break;
                }

                this.Rep("RESULT", inv, "local result used beyond a NpgsqlDbType pin");
                return null;
            }

            default:
                this.Rep("RESULT", inv, "result used: " + parent?.Kind());
                return null;
        }

        string? pinned = null;
        if (pinnedExpr is not null)
        {
            pinned = PinnedName(pinnedExpr);
            if (pinned is null)
            {
                this.Rep("PINNED", inv, "unrecognised NpgsqlDbType expression " + pinnedExpr);
                return null;
            }
        }

        var line = inv.GetLocation().GetLineSpan().StartLinePosition.Line + 1;
        string key = $"{this.rel}:{line}";
        string method;
        string valueText;
        string how;
        string? pre = null;
        if (this.overrides.TryGetValue(key, out var ov))
        {
            method = ov[0];
            valueText = ov.Length > 1 && ov[1].Length > 0 ? ov[1] : this.Strip(valueArg.Expression).ToString();
            pre = ov.Length > 2 && ov[2].Length > 0 ? ov[2] : null;
            how = "override";
            if (pre is not null && first is null)
            {
                this.Rep("FORM", inv, "override with pre-statement on inline site");
                return null;
            }
        }
        else
        {
            var info = this.Analyze(valueArg.Expression);
            if (info.Unsupported is not null)
            {
                if (info.Unsupported == "DBNull" && pinned is not null && PinnedNullCall(pinned) is { } nullCall)
                {
                    method = nullCall.Method;
                    valueText = nullCall.Value;
                    how = "typed-null";
                }
                else
                {
                    this.Rep("VALUE", inv, info.Unsupported + (pinned is null ? string.Empty : " pinned=" + pinned));
                    return null;
                }
            }
            else
            {
                string? mapped = pinned is null ? Map(info.Type!, info.Nullable) : MapPinned(pinned, info.Type!, info.Nullable);
                if (mapped is null)
                {
                    this.Rep("TYPE", inv, info.Type!.ToDisplayString() + (info.Nullable ? " (nullable)" : string.Empty) + (pinned is null ? string.Empty : " pinned=" + pinned));
                    return null;
                }

                method = mapped;
                valueText = info.Text;
                how = info.How + (pinned is null ? string.Empty : "+pinned");
            }
        }

        // Build the argument list text, preserving layout.
        var listSpan = inv.ArgumentList.Span;
        var sb = new StringBuilder(this.original.Substring(listSpan.Start, listSpan.Length));
        var subEdits = new List<(int Start, int Length, string Text)>
        {
            (valueArg.Span.Start - listSpan.Start, valueArg.Span.Length, valueText),
        };
        if (typeArg is not null)
        {
            int idx = argList.IndexOf(typeArg);
            int end = argList[idx + 1].SpanStart;
            subEdits.Add((typeArg.SpanStart - listSpan.Start, end - typeArg.SpanStart, string.Empty));
        }

        foreach (var (start, length, text) in subEdits.OrderByDescending(e => e.Start))
        {
            sb.Remove(start, length);
            sb.Insert(start, text);
        }

        string call = method + sb;
        return new Site(first, last, inlineSpan, recv, call, method, how, line, pre);
    }

    private static string? PinnedName(ExpressionSyntax e)
    {
        switch (e)
        {
            case MemberAccessExpressionSyntax { Expression: IdentifierNameSyntax { Identifier.Text: "NpgsqlDbType" } } m:
                return m.Name.Identifier.Text;
            case MemberAccessExpressionSyntax { Expression: MemberAccessExpressionSyntax { Name.Identifier.Text: "NpgsqlDbType" } } m2:
                return m2.Name.Identifier.Text;
            case BinaryExpressionSyntax b when b.IsKind(SyntaxKind.BitwiseOrExpression):
            {
                string? l = PinnedName(b.Left);
                string? r = PinnedName(b.Right);
                if (l is null || r is null)
                {
                    return null;
                }

                return l == "Array" ? "Array|" + r : r == "Array" ? "Array|" + l : null;
            }

            case ParenthesizedExpressionSyntax p:
                return PinnedName(p.Expression);
            default:
                return null;
        }
    }

    private static (string Method, string Value)? PinnedNullCall(string pinned) => pinned switch
    {
        "Jsonb" => ("Jsonb", "null"),
        "Text" => ("Text", "null"),
        "Uuid" => ("Uuid", "null"),
        "Bigint" => ("BigInt", "null"),
        "Integer" => ("Int", "null"),
        "Smallint" => ("SmallInt", "null"),
        "Boolean" => ("Bool", "null"),
        "TimestampTz" => ("TimestampTz", "(DateTimeOffset?)null"),
        "Interval" => ("Interval", "null"),
        "Double" => ("Double", "null"),
        "Numeric" => ("Numeric", "null"),
        "Bytea" => ("Bytea", "null"),
        "Array|Text" => ("TextArray", "null"),
        _ => null,
    };

    private static string Kind(ITypeSymbol t)
    {
        switch (t.SpecialType)
        {
            case SpecialType.System_String: return "string";
            case SpecialType.System_Int64: return "long";
            case SpecialType.System_Int32: return "int";
            case SpecialType.System_Int16: return "short";
            case SpecialType.System_Boolean: return "bool";
            case SpecialType.System_Double: return "double";
            case SpecialType.System_Single: return "float";
            case SpecialType.System_Decimal: return "decimal";
            case SpecialType.System_DateTime: return "DateTime";
        }

        if (t is IArrayTypeSymbol { Rank: 1 } arr)
        {
            if (arr.ElementType.SpecialType == SpecialType.System_Byte)
            {
                return "byte[]";
            }

            if (arr.ElementType.SpecialType == SpecialType.System_String && arr.ElementNullableAnnotation != NullableAnnotation.Annotated)
            {
                return "string[]";
            }

            return "other";
        }

        string full = t.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat.WithMiscellaneousOptions(SymbolDisplayMiscellaneousOptions.None));
        return full switch
        {
            "global::System.Guid" => "Guid",
            "global::System.DateTimeOffset" => "DateTimeOffset",
            "global::System.TimeSpan" => "TimeSpan",
            "global::System.ReadOnlyMemory<global::System.Byte>" => "rom",
            "global::System.ReadOnlyMemory<byte>" => "rom",
            _ => "other",
        };
    }

    private static string? Map(ITypeSymbol t, bool nullable) => Kind(t) switch
    {
        "string" => "Text",
        "long" => "BigInt",
        "int" => "Int",
        "short" => "SmallInt",
        "bool" => "Bool",
        "double" => "Double",
        "float" => nullable ? null : "Real",
        "decimal" => "Numeric",
        "DateTime" or "DateTimeOffset" => "TimestampTz",
        "Guid" => "Uuid",
        "TimeSpan" => "Interval",
        "byte[]" => "Bytea",
        "rom" => nullable ? null : "Bytea",
        "string[]" => "TextArray",
        _ => null,
    };

    private static string? MapPinned(string pinned, ITypeSymbol t, bool nullable)
    {
        string k = Kind(t);
        return (pinned, k) switch
        {
            ("Jsonb", "string") => "Jsonb",
            ("Jsonb", "byte[]") => "JsonbBytes",
            ("Text", "string") => "Text",
            ("Uuid", "Guid") => "Uuid",
            ("Bigint", "long" or "int" or "short") => "BigInt",
            ("Integer", "int" or "short") => "Int",
            ("Smallint", "short") => "SmallInt",
            ("Boolean", "bool") => "Bool",
            ("TimestampTz", "DateTimeOffset" or "DateTime") => "TimestampTz",
            ("Interval", "TimeSpan") => "Interval",
            ("Double", "double" or "float") => "Double",
            ("Real", "float") => nullable ? null : "Real",
            ("Numeric", "decimal" or "int" or "long") => "Numeric",
            ("Bytea", "byte[]") => "Bytea",
            ("Bytea", "rom") => nullable ? null : "Bytea",
            ("Array|Text", "string[]") => "TextArray",
            _ => null,
        };
    }

    private ExpressionSyntax Strip(ExpressionSyntax e)
    {
        while (true)
        {
            if (e is ParenthesizedExpressionSyntax p)
            {
                e = p.Expression;
            }
            else if (e is CastExpressionSyntax c && this.model.GetTypeInfo(c.Type).Type?.SpecialType == SpecialType.System_Object)
            {
                e = c.Expression;
            }
            else
            {
                return e;
            }
        }
    }

    private bool IsDbNull(ExpressionSyntax e)
    {
        e = this.Strip(e);
        return e is MemberAccessExpressionSyntax { Name.Identifier.Text: "Value" } m
            && this.model.GetTypeInfo(m).Type is { Name: "DBNull" };
    }

    private static (ITypeSymbol Type, bool Nullable) Unwrap(ITypeSymbol t)
    {
        if (t is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } n)
        {
            return (n.TypeArguments[0], true);
        }

        return (t, false);
    }

    private ValueInfo Analyze(ExpressionSyntax originalExpr)
    {
        var e = this.Strip(originalExpr);
        if (this.IsDbNull(e))
        {
            return new ValueInfo(null, true, e.ToString(), "dbnull", "DBNull");
        }

        if (e is BinaryExpressionSyntax b && b.IsKind(SyntaxKind.CoalesceExpression) && this.IsDbNull(b.Right))
        {
            var l = this.Strip(b.Left);
            var lt = this.model.GetTypeInfo(l).Type;
            if (lt is null || lt.TypeKind == TypeKind.Error)
            {
                return new ValueInfo(null, true, l.ToString(), "coalesce", "no type for " + l);
            }

            return new ValueInfo(Unwrap(lt).Type, true, l.ToString(), "coalesce", null);
        }

        if (e is ConditionalExpressionSyntax c && (this.IsDbNull(c.WhenTrue) ^ this.IsDbNull(c.WhenFalse)))
        {
            bool nullWhenTrue = this.IsDbNull(c.WhenTrue);
            var other = this.Strip(nullWhenTrue ? c.WhenFalse : c.WhenTrue);
            var (x, nullIfTrue, patternVar) = ParseNullTest(c.Condition);
            if (x is not null && nullIfTrue == nullWhenTrue)
            {
                string xt = x.ToString();
                string ot = other.ToString();
                if (ot == xt || ot == xt + ".Value" || ot == xt + "!" || ot == xt + "!.Value" || (patternVar is not null && ot == patternVar)
                    || ot == xt + ".GetValueOrDefault()")
                {
                    var xtype = this.model.GetTypeInfo(x).Type;
                    if (xtype is not null && xtype.TypeKind != TypeKind.Error)
                    {
                        return new ValueInfo(Unwrap(xtype).Type, true, xt, "conditional", null);
                    }
                }
            }

            var otype = this.model.GetTypeInfo(other).Type;
            if (otype is null || otype.TypeKind == TypeKind.Error)
            {
                return new ValueInfo(null, true, e.ToString(), "conditional", "no type for " + other);
            }

            return new ValueInfo(otype, true, e.ToString(), "conditional-generic", "generic conditional over " + otype.ToDisplayString());
        }

        var ty = this.model.GetTypeInfo(e).Type;
        if (ty is null || ty.TypeKind == TypeKind.Error)
        {
            return new ValueInfo(null, false, e.ToString(), "direct", "no natural type (" + e.Kind() + ")");
        }

        var (core, nullable) = Unwrap(ty);
        return new ValueInfo(core, nullable, e.ToString(), nullable ? "direct-nullable" : "direct", null);
    }

    private static (ExpressionSyntax? X, bool NullIfTrue, string? PatternVar) ParseNullTest(ExpressionSyntax cond)
    {
        while (cond is ParenthesizedExpressionSyntax p)
        {
            cond = p.Expression;
        }

        switch (cond)
        {
            case IsPatternExpressionSyntax { Pattern: ConstantPatternSyntax { Expression: LiteralExpressionSyntax lit } } ip when lit.IsKind(SyntaxKind.NullLiteralExpression):
                return (ip.Expression, true, null);
            case IsPatternExpressionSyntax { Pattern: UnaryPatternSyntax { Pattern: ConstantPatternSyntax { Expression: LiteralExpressionSyntax lit2 } } } ip2 when lit2.IsKind(SyntaxKind.NullLiteralExpression):
                return (ip2.Expression, false, null);
            case IsPatternExpressionSyntax { Pattern: RecursivePatternSyntax { Designation: SingleVariableDesignationSyntax d, PropertyPatternClause.Subpatterns.Count: 0, Type: null } } ip3:
                return (ip3.Expression, false, d.Identifier.Text);
            case IsPatternExpressionSyntax { Pattern: RecursivePatternSyntax { Designation: null, PropertyPatternClause.Subpatterns.Count: 0, Type: null } } ip4:
                return (ip4.Expression, false, null);
            case BinaryExpressionSyntax be when be.IsKind(SyntaxKind.EqualsExpression) && be.Right.IsKind(SyntaxKind.NullLiteralExpression):
                return (be.Left, true, null);
            case BinaryExpressionSyntax be2 when be2.IsKind(SyntaxKind.NotEqualsExpression) && be2.Right.IsKind(SyntaxKind.NullLiteralExpression):
                return (be2.Left, false, null);
            case MemberAccessExpressionSyntax { Name.Identifier.Text: "HasValue" } hv:
                return (hv.Expression, false, null);
            case PrefixUnaryExpressionSyntax { Operand: MemberAccessExpressionSyntax { Name.Identifier.Text: "HasValue" } hv2 } pu when pu.IsKind(SyntaxKind.LogicalNotExpression):
                return (hv2.Expression, true, null);
            default:
                return (null, false, null);
        }
    }

    private (TextSpan Span, string Text)? UsingEdit(string ns)
    {
        var allUsings = this.root.DescendantNodes(n => n is CompilationUnitSyntax or BaseNamespaceDeclarationSyntax).OfType<UsingDirectiveSyntax>().ToList();
        if (allUsings.Any(u => u.Alias is null && u.StaticKeyword.IsKind(SyntaxKind.None) && u.Name?.ToString() == ns))
        {
            return null;
        }

        foreach (var nsDecl in this.root.DescendantNodes(n => n is CompilationUnitSyntax or BaseNamespaceDeclarationSyntax).OfType<BaseNamespaceDeclarationSyntax>())
        {
            if (nsDecl.Name.ToString() == ns)
            {
                return null;
            }
        }

        var plain = allUsings.Where(u => u.Alias is null && u.StaticKeyword.IsKind(SyntaxKind.None) && u.GlobalKeyword.IsKind(SyntaxKind.None)).ToList();
        if (plain.Count == 0)
        {
            if (allUsings.Count > 0)
            {
                var firstUsing = allUsings[0];
                return (new TextSpan(firstUsing.SpanStart, 0), $"using {ns};{this.newline}{this.LineIndent(firstUsing.SpanStart)}");
            }

            var firstMember = this.root.Members.FirstOrDefault();
            if (firstMember is null)
            {
                return null;
            }

            return (new TextSpan(firstMember.SpanStart, 0), $"using {ns};{this.newline}{this.newline}");
        }

        static bool IsSystem(string name) => name == "System" || name.StartsWith("System.", StringComparison.Ordinal);
        foreach (var u in plain)
        {
            string name = u.Name!.ToString();
            if (IsSystem(name))
            {
                continue;
            }

            if (string.Compare(name, ns, StringComparison.OrdinalIgnoreCase) > 0)
            {
                return (new TextSpan(u.SpanStart, 0), $"using {ns};{this.newline}{this.LineIndent(u.SpanStart)}");
            }
        }

        var lastPlain = plain[^1];
        return (new TextSpan(lastPlain.Span.End, 0), $"{this.newline}{this.LineIndent(lastPlain.SpanStart)}using {ns};");
    }
}
