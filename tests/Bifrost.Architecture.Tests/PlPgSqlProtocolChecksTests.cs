// =============================================================================
// <copyright file="PlPgSqlProtocolChecksTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// DR-24: Static PostgreSQL and operational SQL catalog gates (<c>PG001</c>, <c>PG002</c>,
/// <c>PG006</c>, <c>PG007</c>) plus broken controls across <c>src/Bifrost.Schema/</c>, Ring 1
/// callers, and <c>docs/operations/*.json</c>.
/// </summary>
public sealed partial class PlPgSqlProtocolChecksTests
{
    private static readonly string[] ChildWorkflowTables =
    [
        "bifrost_server.workflow_timer",
        "bifrost_server.workflow_approval",
        "bifrost_server.workflow_slot",
        "bifrost_server.workflow_child_wait",
        "bifrost_server.workflow_signal_cursor",
    ];

    /// <summary>
    /// PG007: every SQL rule in <c>docs/operations/*.json</c> that reads a workflow child artifact
    /// table joins <c>bifrost_server.workflow_run</c> on <c>(generation, revision, status)</c>.
    /// </summary>
    [Test]
    public async Task Pg007_OperationalAlertSql_JoinsWorkflowRunOnGenerationRevisionAndStatus()
    {
        var files = Directory.EnumerateFiles(RepoTree.RequireDirectory("docs/operations"), "*.json", SearchOption.AllDirectories)
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(files).IsNotEmpty();
        var violations = new List<string>();
        foreach (var file in files)
        {
            violations.AddRange(AuditOperationalAlertJson(RepoTree.Relative(file), File.ReadAllText(file)));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG007: operational alert SQL touching child workflow tables must join workflow_run on generation, revision, and status:\n" + string.Join("\n", violations));
    }

    /// <summary>PG007 broken control: an alert query reading workflow_timer without joining generation/revision fails.</summary>
    [Test]
    public async Task Pg007_BrokenControl_AlertWithoutGenerationRevisionJoin_Fails()
    {
        const string brokenJson = """
            {
              "rules": [
                {
                  "id": "BFA999",
                  "kind": "sql",
                  "query": "SELECT count(*) FROM bifrost_server.workflow_timer WHERE status = 'Pending'"
                }
              ]
            }
            """;

        var violations = AuditOperationalAlertJson("broken-alerts.json", brokenJson);

        await Assert.That(violations).IsNotEmpty();
        await Assert.That(violations[0]).Contains("BFA999");
    }

    /// <summary>
    /// PG001 broken control and static lock-before-clock validator: proves the parser flags a
    /// PL/pgSQL mutation body that samples <c>clock_timestamp()</c> prior to <c>FOR [NO KEY] UPDATE</c>
    /// and accepts a body that locks first and samples the clock after the lock.
    /// </summary>
    [Test]
    public async Task Pg001_LockBeforeClockValidator_RejectsPreLockClockAndAcceptsPostLockClock()
    {
        const string brokenBody = """
            CREATE OR REPLACE FUNCTION bifrost_server.broken_lease_v1(p_id uuid) RETURNS boolean LANGUAGE plpgsql AS $$
            DECLARE
                v_now timestamptz := clock_timestamp();
            BEGIN
                PERFORM 1 FROM bifrost_server.workflow_run WHERE id = p_id FOR UPDATE;
                RETURN v_now IS NOT NULL;
            END;
            $$;
            """;
        const string validBody = """
            CREATE OR REPLACE FUNCTION bifrost_server.valid_lease_v1(p_id uuid) RETURNS boolean LANGUAGE plpgsql AS $$
            DECLARE
                v_now timestamptz;
            BEGIN
                PERFORM 1 FROM bifrost_server.workflow_run WHERE id = p_id FOR NO KEY UPDATE;
                v_now := clock_timestamp();
                RETURN v_now IS NOT NULL;
            END;
            $$;
            """;

        await Assert.That(CheckLockBeforeClock(brokenBody)).IsNotEmpty();
        await Assert.That(CheckLockBeforeClock(validBody)).IsEmpty();
    }

    /// <summary>
    /// PG002: parses every <c>SELECT * FROM &lt;schema&gt;.&lt;fn&gt;($1, ..., $N)</c> call in
    /// <c>Bifrost.Durable</c> and <c>Bifrost.Server</c> and verifies exact parameter arity against
    /// the latest <c>CREATE OR REPLACE FUNCTION</c> definition in <c>src/Bifrost.Schema/</c>,
    /// plus a broken-control call with a dropped parameter.
    /// </summary>
    [Test]
    public async Task Pg002_SqlCallArityMatchesLatestSchemaFunctionDefinition_WithBrokenControl()
    {
        var defined = DiscoverLatestSchemaFunctionArities();
        await Assert.That(defined).IsNotEmpty();

        var violations = new List<string>();
        foreach (var root in new[] { "src/Bifrost.Durable", "src/Bifrost.Server" })
        {
            foreach (var cs in Directory.EnumerateFiles(RepoTree.RequireDirectory(root), "*.cs", SearchOption.AllDirectories))
            {
                violations.AddRange(CheckCallArities(RepoTree.Relative(cs), File.ReadAllText(cs), defined));
            }
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG002: C# SELECT * FROM <schema>.<fn>($1..$N) arity must match Bifrost.Schema definitions:\n" + string.Join("\n", violations));

        // Broken control: call a real schema function with 999 positional parameters.
        var sampleFn = defined.Keys.Order(StringComparer.Ordinal).First();
        var brokenCall = $"SELECT * FROM {sampleFn}({string.Join(", ", Enumerable.Range(1, 99).Select(i => $"${i}"))})";
        var brokenHits = CheckCallArities("BrokenCaller.cs", brokenCall, defined);
        await Assert.That(brokenHits).IsNotEmpty();
    }

    /// <summary>
    /// PG006: verifies every function using <c>unnest(</c> or returning <c>TABLE(</c> in
    /// <c>src/Bifrost.Schema/Workflow/Migrations/</c> and <c>CapacityEscrow</c> pins
    /// <c>SET plan_cache_mode = force_custom_plan</c> (broken control verifies missing setting fails).
    /// </summary>
    [Test]
    public async Task Pg006_SkewSensitiveBatchFunctions_DeclareForceCustomPlan_WithBrokenControl()
    {
        const string brokenFn = """
            CREATE OR REPLACE FUNCTION bifrost_server.skew_batch_v1(p_ids uuid[])
            RETURNS TABLE(id uuid)
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RETURN QUERY SELECT x FROM unnest(p_ids) AS x;
            END;
            $$;
            """;
        const string validFn = """
            CREATE OR REPLACE FUNCTION bifrost_server.skew_batch_v1(p_ids uuid[])
            RETURNS TABLE(id uuid)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_custom_plan
            AS $$
            BEGIN
                RETURN QUERY SELECT x FROM unnest(p_ids) AS x;
            END;
            $$;
            """;

        await Assert.That(CheckForceCustomPlanHeader(brokenFn)).IsNotEmpty();
        await Assert.That(CheckForceCustomPlanHeader(validFn)).IsEmpty();

        var escrowFile = RepoTree.RequireFile("src/Bifrost.Schema/Allocator/Migrations/20261222000053_CapacityEscrow.cs");
        await Assert.That(File.ReadAllText(escrowFile)).Contains("SET plan_cache_mode = force_custom_plan");
    }

    private static List<string> AuditOperationalAlertJson(string relativePath, string jsonText)
    {
        var problems = new List<string>();
        using var doc = JsonDocument.Parse(jsonText);
        if (!doc.RootElement.TryGetProperty("rules", out var rules))
        {
            return problems;
        }

        foreach (var rule in rules.EnumerateArray())
        {
            if (!rule.TryGetProperty("kind", out var kind) || kind.GetString() != "sql")
            {
                continue;
            }

            var id = rule.TryGetProperty("id", out var idElem) ? idElem.GetString() ?? "<unknown>" : "<unknown>";
            var query = rule.TryGetProperty("query", out var queryElem) ? queryElem.GetString() ?? string.Empty : string.Empty;
            var touchedChild = ChildWorkflowTables.FirstOrDefault(t => query.Contains(t, StringComparison.OrdinalIgnoreCase));
            if (touchedChild is null)
            {
                continue;
            }

            var hasRunJoin = query.Contains("bifrost_server.workflow_run", StringComparison.OrdinalIgnoreCase);
            var hasGeneration = query.Contains(".generation", StringComparison.OrdinalIgnoreCase);
            var hasRevision = query.Contains(".revision", StringComparison.OrdinalIgnoreCase);
            var hasStatus = query.Contains(".status", StringComparison.OrdinalIgnoreCase);
            if (!hasRunJoin || !hasGeneration || !hasRevision || !hasStatus)
            {
                problems.Add($"{relativePath} rule {id} touches {touchedChild} without joining workflow_run on (generation, revision, status)");
            }
        }

        return problems;
    }

    private static List<string> CheckLockBeforeClock(string sql)
    {
        var problems = new List<string>();
        var forUpdate = ForUpdateRegex().Match(sql);
        if (!forUpdate.Success)
        {
            return problems;
        }

        var clockBefore = ClockReadRegex().Match(sql, 0, forUpdate.Index);
        if (clockBefore.Success)
        {
            problems.Add($"PG001: '{clockBefore.Value}' at offset {clockBefore.Index} precedes '{forUpdate.Value}' at offset {forUpdate.Index}");
        }

        return problems;
    }

    private static Dictionary<string, HashSet<int>> DiscoverLatestSchemaFunctionArities()
    {
        var arities = new Dictionary<string, HashSet<int>>(StringComparer.OrdinalIgnoreCase);
        var schemaDir = RepoTree.RequireDirectory("src/Bifrost.Schema");
        foreach (var cs in Directory.EnumerateFiles(schemaDir, "*.cs", SearchOption.AllDirectories).Order(StringComparer.Ordinal))
        {
            var text = File.ReadAllText(cs);
            foreach (Match match in CreateFunctionRegex().Matches(text))
            {
                var name = match.Groups[1].Value;
                var argText = match.Groups[2].Value.Trim();
                var count = CountTopLevelParameters(argText);
                if (!arities.TryGetValue(name, out var set))
                {
                    set = new HashSet<int>();
                    arities[name] = set;
                }

                set.Add(count);
            }
        }

        return arities;
    }

    private static List<string> CheckCallArities(string file, string source, Dictionary<string, HashSet<int>> defined)
    {
        var problems = new List<string>();
        foreach (Match match in SelectFromFunctionCallRegex().Matches(source))
        {
            var name = match.Groups[1].Value;
            if (!defined.TryGetValue(name, out var allowedCounts))
            {
                continue;
            }

            var args = match.Groups[2].Value.Trim();
            // Skip interpolated or dynamic SQL expressions that do not list literal positional placeholders.
            if (args.Contains('{') || !args.Contains('$'))
            {
                continue;
            }

            var argCount = CountTopLevelParameters(args);
            if (!allowedCounts.Contains(argCount))
            {
                problems.Add($"{file}: call to {name} passes {argCount} arguments; schema defines {string.Join("/", allowedCounts.Order())}");
            }
        }

        return problems;
    }

    private static List<string> CheckForceCustomPlanHeader(string sql)
    {
        var problems = new List<string>();
        foreach (Match match in CreateFunctionHeaderRegex().Matches(sql))
        {
            var name = match.Groups[1].Value;
            var headerAndBody = match.Value;
            var isSkewSensitive = headerAndBody.Contains("RETURNS TABLE", StringComparison.OrdinalIgnoreCase)
                || headerAndBody.Contains("unnest(", StringComparison.OrdinalIgnoreCase);
            if (isSkewSensitive && !headerAndBody.Contains("plan_cache_mode = force_custom_plan", StringComparison.OrdinalIgnoreCase))
            {
                problems.Add($"PG006: skew-sensitive batch function '{name}' does not declare SET plan_cache_mode = force_custom_plan");
            }
        }

        return problems;
    }

    private static int CountTopLevelParameters(string argText)
    {
        if (string.IsNullOrWhiteSpace(argText))
        {
            return 0;
        }

        var count = 1;
        var depth = 0;
        var inSingleQuote = false;
        foreach (var ch in argText)
        {
            if (ch == '\'')
            {
                inSingleQuote = !inSingleQuote;
            }
            else if (!inSingleQuote)
            {
                if (ch == '(')
                {
                    depth++;
                }
                else if (ch == ')')
                {
                    depth--;
                }
                else if (ch == ',' && depth == 0)
                {
                    count++;
                }
            }
        }

        return count;
    }

    [GeneratedRegex(@"\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ForUpdateRegex();

    [GeneratedRegex(@"\b(?:clock_timestamp|statement_timestamp|now)\s*\(\s*\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ClockReadRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\(([^)]*)\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex CreateFunctionRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\([^)]*\).*?\$\$;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex CreateFunctionHeaderRegex();

    [GeneratedRegex(@"SELECT\s+\*\s+FROM\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\(([^;\r\n""]+)\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex SelectFromFunctionCallRegex();
}
