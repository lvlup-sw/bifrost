// =============================================================================
// <copyright file="PlPgSqlProtocolChecksTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// DR-24: Static PostgreSQL and operational SQL catalog gates (<c>PG001</c>, <c>PG002</c>,
/// <c>PG006</c>, <c>PG007</c>, <c>PG008</c>) plus broken controls across <c>src/Bifrost.Schema/</c>, Ring 1
/// callers, <c>docs/operations/*.json</c>, and the SQL of test fixtures.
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
                ProcessMatch(arities, match);
            }
        }

        return arities;

        static void ProcessMatch(Dictionary<string, HashSet<int>> arities, Match match)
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
            ProcessCh(ref count, ref depth, ref inSingleQuote, ch);
        }

        return count;

        static void ProcessCh(ref int count, ref int depth, ref bool inSingleQuote, char ch)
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
    }

    [Test]
    public async Task PG004_ReplayCasesTsvMatchesEveryDurableReceiptAndInboxTable()
    {
        var declared = ReadReplayCasesTsv();
        var discovered = DiscoverDurableReplayTables();
        var problems = CompareReplayTables(declared, discovered);
        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    [Test]
    public async Task PG004_BrokenControl_DetectsOmittedOrStaleReplayTable()
    {
        var declared = new HashSet<string>(ReadReplayCasesTsv(), StringComparer.Ordinal);
        declared.Remove("bifrost_server.workflow_delivery_receipt");
        declared.Add("bifrost_server.nonexistent_receipt");
        var discovered = DiscoverDurableReplayTables();
        var problems = CompareReplayTables(declared, discovered);
        await Assert.That(problems).Contains(p => p.Contains("bifrost_server.workflow_delivery_receipt", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("bifrost_server.nonexistent_receipt", StringComparison.Ordinal));
    }

    private static HashSet<string> ReadReplayCasesTsv()
    {
        var path = RepoTree.RequireFile("scripts/ci/replay-cases.tsv");
        var tables = new HashSet<string>(StringComparer.Ordinal);
        foreach (var rawLine in File.ReadAllLines(path))
        {
            var line = rawLine.Trim();
            if (string.IsNullOrEmpty(line) || line.StartsWith('#'))
            {
                continue;
            }

            var parts = line.Split('\t');
            if (parts.Length < 3)
            {
                throw new InvalidOperationException($"PG004: malformed replay-cases.tsv line '{line}'.");
            }

            if (parts[1] is not ("content-checked" or "identity-only"))
            {
                throw new InvalidOperationException($"PG004: unknown replay mode '{parts[1]}' for '{parts[0]}'.");
            }

            tables.Add(parts[0]);
        }

        return tables;
    }

    private static HashSet<string> DiscoverDurableReplayTables()
    {
        var results = new HashSet<string>(StringComparer.Ordinal);
        string[] roots =
        [
            "src/Bifrost.Schema",
            "src/Bifrost.Durable.EntityFrameworkCore",
            "src/Bifrost.Durable.RabbitMQ",
        ];
        foreach (var root in roots)
        {
            var dir = RepoTree.RequireDirectory(root);
            foreach (var cs in Directory.EnumerateFiles(dir, "*.cs", SearchOption.AllDirectories))
            {
                ProcessCs(results, dir, cs);
            }
        }

        return results;

        static void ProcessCs(HashSet<string> results, string dir, string cs)
        {
            var rel = Path.GetRelativePath(dir, cs);
            if (rel.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                || rel.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            {
                return;
            }

            var text = File.ReadAllText(cs);
            foreach (Match match in CreateTableRegex().Matches(text))
            {
                var table = match.Groups[1].Value.ToLowerInvariant();
                if (IsReplayTable(table))
                {
                    results.Add(table);
                }
            }
        }
    }

    private static bool IsReplayTable(string table) =>
        table is "bifrost_producer.command"
        || table.Contains("receipt", StringComparison.Ordinal)
        || table.Contains("inbox", StringComparison.Ordinal)
        || table.Contains("inline_operation", StringComparison.Ordinal)
        || table.Contains("resize_decision", StringComparison.Ordinal)
        || table.Contains("decision_failure", StringComparison.Ordinal)
        || table.Contains("compensation_ledger", StringComparison.Ordinal)
        || table.Contains("workflow_rollback", StringComparison.Ordinal)
        || table.Contains("workflow_work_rerun", StringComparison.Ordinal)
        || table == "bifrost_server.workflow_signal";

    private static List<string> CompareReplayTables(HashSet<string> declared, HashSet<string> discovered)
    {
        var problems = new List<string>();
        foreach (var missing in discovered.Except(declared, StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            problems.Add($"PG004: replay table '{missing}' is missing from scripts/ci/replay-cases.tsv");
        }

        foreach (var stale in declared.Except(discovered, StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            problems.Add($"PG004: stale entry '{stale}' in scripts/ci/replay-cases.tsv has no CREATE TABLE definition");
        }

        return problems;
    }

    [Test]
    public async Task PG003_LockWaitCasesTsvCoversEveryRegisteredLockWaitTestCase()
    {
        var problems = ValidateLockWaitCasesTsv(ReadLockWaitCaseLines());
        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    [Test]
    public async Task PG003_BrokenControl_DetectsMissingOrOrphanLockWaitCase()
    {
        var lines = ReadLockWaitCaseLines()
            .Where(line => !line.Contains("kernel wait registration", StringComparison.Ordinal))
            .Append("Bifrost.Nonexistent.Tests\torphan case")
            .ToList();
        var problems = ValidateLockWaitCasesTsv(lines);
        await Assert.That(problems).Contains(p => p.Contains("kernel wait registration", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("Bifrost.Nonexistent.Tests", StringComparison.Ordinal));
    }

    [Test]
    public async Task PG005_SqlCounterConservationOracleEnforcesExactCountAndCeilings()
    {
        var schemaText = string.Join(
            "\n",
            Directory.EnumerateFiles(RepoTree.RequireDirectory("src/Bifrost.Schema"), "*.cs", SearchOption.AllDirectories)
                .Order(StringComparer.Ordinal)
                .Select(File.ReadAllText));

        await Assert.That(schemaText).Contains("pool_tenant_active");
        await Assert.That(schemaText).Contains("open_work");

        var validSnapshot = new CounterConservationSnapshot(
            PoolCeiling: 16,
            PerTenantCeiling: 8,
            RecordedPoolCount: 5,
            ActualOpenWorkRows: 5,
            RecordedTenantCount: 3,
            ActualTenantOpenWorkRows: 3,
            RecordedCarrierCount: 2,
            ActualCarrierRows: 2,
            RecordedPoolPendingCount: 12,
            ActualPoolQueueRows: 12,
            RecordedTenantPendingCount: 4,
            ActualTenantQueueRows: 4);
        await Assert.That(CheckCounterConservation(validSnapshot)).IsEmpty();
        await Assert.That(schemaText).Contains("workflow_pool_pending_count");
        await Assert.That(schemaText).Contains("workflow_pool_tenant_pending_count");

        var drifted = validSnapshot with
        {
            RecordedPoolCount = 17,
            ActualTenantOpenWorkRows = 4,
            RecordedPoolPendingCount = 10,
            ActualTenantQueueRows = 5,
        };
        var problems = CheckCounterConservation(drifted);
        await Assert.That(problems).Contains(p => p.Contains("pool_count", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("ceiling", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("tenant_count", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("workflow_pending_count", StringComparison.Ordinal));
        await Assert.That(problems).Contains(p => p.Contains("workflow_tenant_pending_count", StringComparison.Ordinal));
    }

    /// <summary>
    /// PG009: forbids un-<c>LIMIT</c>ed <c>COUNT(*)</c>, <c>SUM</c>, <c>MIN</c>, or <c>MAX</c> scans over hot runtime
    /// tables in the active PL/pgSQL functions under <c>src/Bifrost.Schema/Workflow/Migrations/</c>, with broken controls
    /// proving violations are rejected and <c>LIMIT</c>-bounded probes or maintained counters pass (#770 PR 1.1).
    /// </summary>
    [Test]
    public async Task PG009_HotRuntimeSqlFunctionsContainNoUnboundedHotTableAggregates_WithBrokenControl()
    {
        var latestFunctions = DiscoverLatestWorkflowSchemaFunctions();
        await Assert.That(latestFunctions).IsNotEmpty();

        var violations = new List<string>();
        foreach (var (name, body) in latestFunctions.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            if (IsExemptHistoricalOrColdHorizonFunction(name))
            {
                continue;
            }

            violations.AddRange(CheckNoUnboundedHotTableAggregates(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG009: hot runtime SQL functions must not execute un-LIMITed aggregates over hot runtime tables:\n" + string.Join("\n", violations));

        const string brokenQueueCount = """
            BEGIN
                RETURN (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1);
            END;
            """;
        const string brokenRunSum = """
            BEGIN
                RETURN (SELECT sum(attempt)::int FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1);
            END;
            """;
        const string validCounterAndBoundedProbe = """
            BEGIN
                RETURN COALESCE((SELECT pc.pending_count FROM bifrost_server.workflow_pool_pending_count AS pc WHERE pc.pool = $1), 0)
                    + (SELECT count(*)::int FROM (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1 LIMIT $2) AS lim);
            END;
            """;
        const string brokenUnboundedSubquery = """
            BEGIN
                RETURN COALESCE((SELECT pc.pending_count FROM bifrost_server.workflow_pool_pending_count AS pc WHERE pc.pool = $1), 0)
                    + (SELECT count(*)::int FROM (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1) AS lim);
            END;
            """;
        const string brokenNestedExistsLimit = """
            BEGIN
                RETURN (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_server.workflow_queue
                    WHERE EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run LIMIT 1
                    )
                ) AS q);
            END;
            """;

        await Assert.That(CheckNoUnboundedHotTableAggregates("bifrost_server.broken_queue_count_v1", brokenQueueCount)).IsNotEmpty();
        await Assert.That(CheckNoUnboundedHotTableAggregates("bifrost_server.broken_run_sum_v1", brokenRunSum)).IsNotEmpty();
        await Assert.That(CheckNoUnboundedHotTableAggregates("bifrost_server.broken_unbounded_subquery_v1", brokenUnboundedSubquery)).IsNotEmpty();
        await Assert.That(CheckNoUnboundedHotTableAggregates("bifrost_server.broken_nested_exists_limit_v1", brokenNestedExistsLimit)).IsNotEmpty();
        await Assert.That(CheckNoUnboundedHotTableAggregates("bifrost_server.valid_counter_v1", validCounterAndBoundedProbe)).IsEmpty();
    }

    private static bool IsExemptHistoricalOrColdHorizonFunction(string functionName) =>
        functionName.Equals("bifrost_server.advance_leases_v1", StringComparison.OrdinalIgnoreCase)
        || functionName.Equals("bifrost_server.read_wake_plan_v1", StringComparison.OrdinalIgnoreCase);

    private static Dictionary<string, string> DiscoverLatestWorkflowSchemaFunctions()
    {
        var functions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var dir = RepoTree.RequireDirectory("src/Bifrost.Schema/Workflow/Migrations");
        foreach (var cs in Directory.EnumerateFiles(dir, "*.cs", SearchOption.TopDirectoryOnly).Order(StringComparer.Ordinal))
        {
            var text = File.ReadAllText(cs);
            foreach (Match match in CreateFunctionBodyRegex().Matches(text))
            {
                functions[match.Groups[1].Value] = match.Groups[3].Value;
            }
        }

        return functions;
    }

    private static List<string> CheckNoUnboundedHotTableAggregates(string functionName, string body)
    {
        var problems = new List<string>();
        foreach (Match match in UnboundedHotTableAggregateRegex().Matches(body))
        {
            var agg = match.Groups[1].Value;
            var table = match.Groups[2].Value;
            problems.Add($"PG009: {functionName} executes un-LIMITed {agg}(...) directly FROM {table}");
        }

        CheckUnboundedDerivedTableAggregates(functionName, body, problems);
        return problems;
    }

    private static void CheckUnboundedDerivedTableAggregates(string functionName, string body, List<string> problems)
    {
        foreach (Match match in AggregateFromDerivedTableRegex().Matches(body))
        {
            int openIndex = match.Index + match.Length - 1;
            string? subquery = ExtractBalancedParenthesized(body, openIndex);
            if (subquery is null)
            {
                continue;
            }

            var tableMatch = HotRuntimeTableFromRegex().Match(subquery);
            if (!tableMatch.Success || HasOuterLimit(subquery))
            {
                continue;
            }

            string agg = match.Groups[1].Value;
            string table = tableMatch.Groups[1].Value;
            problems.Add($"PG009: {functionName} executes un-LIMITed {agg}(...) over derived table FROM {table}");
        }
    }

    private static bool HasOuterLimit(string subquery)
    {
        string topLevel = StripNestedParentheses(subquery);
        if (SqlLimitRegex().IsMatch(topLevel))
        {
            return true;
        }

        if (!topLevel.Contains("UNION", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var arms = ExtractTopLevelParenthesizedGroups(subquery);
        return arms.Count > 0 && arms.All(HasOuterLimit);
    }

    private static string StripNestedParentheses(string text)
    {
        var sb = new StringBuilder(text.Length);
        int depth = 0;
        foreach (char c in text)
        {
            if (c == '(')
            {
                depth++;
                continue;
            }

            if (c == ')')
            {
                depth = Math.Max(0, depth - 1);
                continue;
            }

            if (depth == 0)
            {
                sb.Append(c);
            }
        }

        return sb.ToString();
    }

    private static List<string> ExtractTopLevelParenthesizedGroups(string text)
    {
        var groups = new List<string>();
        int depth = 0;
        int start = -1;
        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            if (c == '(')
            {
                start = depth == 0 ? i + 1 : start;
                depth++;
                continue;
            }

            if (c != ')')
            {
                continue;
            }

            depth--;
            if (depth != 0 || start < 0)
            {
                continue;
            }

            groups.Add(text.Substring(start, i - start));
            start = -1;
        }

        return groups;
    }

    private static string? ExtractBalancedParenthesized(string text, int openIndex)
    {
        if (openIndex < 0 || openIndex >= text.Length || text[openIndex] != '(')
        {
            return null;
        }

        int depth = 0;
        for (int i = openIndex; i < text.Length; i++)
        {
            char c = text[i];
            if (c == '(')
            {
                depth++;
                continue;
            }

            if (c != ')')
            {
                continue;
            }

            depth--;
            if (depth == 0)
            {
                return text.Substring(openIndex + 1, i - openIndex - 1);
            }
        }

        return null;
    }

    private static List<string> ReadLockWaitCaseLines()
    {
        var path = RepoTree.RequireFile("scripts/ci/lock-wait-cases.tsv");
        return File.ReadAllLines(path)
            .Select(line => line.Trim())
            .Where(line => !string.IsNullOrEmpty(line) && !line.StartsWith('#'))
            .ToList();
    }

    private static List<string> ValidateLockWaitCasesTsv(IReadOnlyList<string> lines)
    {
        var problems = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var caseNames = new HashSet<string>(StringComparer.Ordinal);

        foreach (var line in lines)
        {
            var parts = line.Split('\t');
            if (parts.Length != 2 || string.IsNullOrWhiteSpace(parts[0]) || string.IsNullOrWhiteSpace(parts[1]))
            {
                problems.Add($"PG003: malformed lock-wait-cases.tsv line '{line}'");
                continue;
            }

            if (!seen.Add(line))
            {
                problems.Add($"PG003: duplicate lock-wait case '{line}'");
            }

            var testProjectDir = Path.Combine(RepoTree.Root, "tests", parts[0]);
            if (!Directory.Exists(testProjectDir))
            {
                problems.Add($"PG003: lock-wait assembly '{parts[0]}' has no directory under tests/");
            }

            caseNames.Add(parts[1]);
        }

        string[] requiredFamilies =
        [
            "carrier rotate",
            "carrier park",
            "kernel rotate_carrier_v1, carried step",
            "kernel park_carrier_v1, carried step",
            "kernel wait registration",
            "kernel wait input",
            "kernel finish",
            "kernel carrier finish",
            "kernel hand-off",
            "kernel carrier hand-off",
            "kernel cross-pool hand-off",
            "kernel carrier retry rotation",
            "kernel carrier park",
            "kernel carrier yield",
            "kernel carrier release",
            "kernel lease renewal",
            "kernel migrate",
            "kernel abandon",
            "kernel carrier materialize",
            "effect journal lease decision",
            "kernel batch settle",
            "server memo, kernel lease",
            "server effect authorization, carrier lease",
            "agent session commit",
        ];

        foreach (var family in requiredFamilies)
        {
            if (!caseNames.Any(name => name.StartsWith(family, StringComparison.Ordinal)))
            {
                problems.Add($"PG003: required lease-expiry family '{family}' is missing from scripts/ci/lock-wait-cases.tsv");
            }
        }

        return problems;
    }

    private static List<string> CheckCounterConservation(CounterConservationSnapshot snapshot)
    {
        var problems = new List<string>();
        if (snapshot.RecordedPoolCount != snapshot.ActualOpenWorkRows)
        {
            problems.Add($"PG005: pool_count ({snapshot.RecordedPoolCount}) != COUNT(*) open_work ({snapshot.ActualOpenWorkRows})");
        }

        if (snapshot.RecordedTenantCount != snapshot.ActualTenantOpenWorkRows)
        {
            problems.Add($"PG005: tenant_count ({snapshot.RecordedTenantCount}) != COUNT(*) tenant open_work ({snapshot.ActualTenantOpenWorkRows})");
        }

        if (snapshot.RecordedCarrierCount != snapshot.ActualCarrierRows)
        {
            problems.Add($"PG005: carrier_count ({snapshot.RecordedCarrierCount}) != COUNT(*) carriers ({snapshot.ActualCarrierRows})");
        }

        if (snapshot.RecordedPoolCount > snapshot.PoolCeiling || snapshot.RecordedPoolCount < 0)
        {
            problems.Add($"PG005: pool_count ({snapshot.RecordedPoolCount}) exceeds pool ceiling ({snapshot.PoolCeiling})");
        }

        if (snapshot.RecordedTenantCount > snapshot.PerTenantCeiling || snapshot.RecordedTenantCount < 0)
        {
            problems.Add($"PG005: tenant_count ({snapshot.RecordedTenantCount}) exceeds per-tenant ceiling ({snapshot.PerTenantCeiling})");
        }

        if (snapshot.RecordedPoolPendingCount != snapshot.ActualPoolQueueRows || snapshot.RecordedPoolPendingCount < 0)
        {
            problems.Add($"PG005: workflow_pending_count ({snapshot.RecordedPoolPendingCount}) != COUNT(*) workflow_queue ({snapshot.ActualPoolQueueRows})");
        }

        if (snapshot.RecordedTenantPendingCount != snapshot.ActualTenantQueueRows || snapshot.RecordedTenantPendingCount < 0)
        {
            problems.Add($"PG005: workflow_tenant_pending_count ({snapshot.RecordedTenantPendingCount}) != COUNT(*) tenant workflow_queue ({snapshot.ActualTenantQueueRows})");
        }

        return problems;
    }

    private sealed record CounterConservationSnapshot(
        int PoolCeiling,
        int PerTenantCeiling,
        int RecordedPoolCount,
        int ActualOpenWorkRows,
        int RecordedTenantCount,
        int ActualTenantOpenWorkRows,
        int RecordedCarrierCount,
        int ActualCarrierRows,
        int RecordedPoolPendingCount = 0,
        int ActualPoolQueueRows = 0,
        int RecordedTenantPendingCount = 0,
        int ActualTenantQueueRows = 0);

    /// <summary>
    /// PG010 (#770 PR 4.3): caller-transaction admission SQL functions (<c>enqueue_caller_tx_run_v1</c>)
    /// must be lock-free append-only and must never lock or update shared <c>bifrost_allocation.pool</c>,
    /// <c>bifrost_allocation.pool_tenant_active</c>, or pool pending-count rows, plus a broken control.
    /// </summary>
    [Test]
    public async Task Pg010_CallerTxAdmissionSql_LocksNoSharedPoolRows_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        await Assert.That(bodies.TryGetValue("bifrost_server.enqueue_caller_tx_run_v1", out var enqueueBody)).IsTrue()
            .Because("PG010: migration #23 must define bifrost_server.enqueue_caller_tx_run_v1");

        var violations = CheckCallerTxPoolLocks("bifrost_server.enqueue_caller_tx_run_v1", enqueueBody!);
        await Assert.That(violations).IsEmpty()
            .Because("PG010: caller-tx admission must not lock shared pool or pending-count rows:\n" + string.Join("\n", violations));

        const string brokenForUpdate = """
            BEGIN
                PERFORM 1 FROM bifrost_allocation.pool WHERE pool = p_pool FOR NO KEY UPDATE;
                RETURN QUERY SELECT true, p_run_id, clock_timestamp();
            END;
            """;
        const string brokenCounterUpdate = """
            BEGIN
                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES (p_pool, p_tenant, 1)
                ON CONFLICT (pool, tenant) DO UPDATE SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
                RETURN QUERY SELECT true, p_run_id, clock_timestamp();
            END;
            """;
        const string brokenInsertDoNothing = """
            BEGIN
                INSERT INTO bifrost_allocation.pool (pool)
                VALUES (p_pool)
                ON CONFLICT DO NOTHING;
                RETURN QUERY SELECT true, p_run_id, clock_timestamp();
            END;
            """;

        await Assert.That(CheckCallerTxPoolLocks("broken_for_update", brokenForUpdate)).IsNotEmpty();
        await Assert.That(CheckCallerTxPoolLocks("broken_counter_update", brokenCounterUpdate)).IsNotEmpty();
        await Assert.That(CheckCallerTxPoolLocks("broken_insert_do_nothing", brokenInsertDoNothing)).IsNotEmpty();
    }

    private static List<string> CheckCallerTxPoolLocks(string fnName, string body)
    {
        var problems = new List<string>();
        if (CallerTxSharedPoolLockRegex().IsMatch(body))
        {
            problems.Add($"PG010: '{fnName}' locks or mutates a shared pool/counter row inside caller-tx admission.");
        }

        return problems;
    }

    /// <summary>
    /// PG001 (U-10 extension): batch CTE functions that lock lease rows must sample <c>clock_timestamp()</c>
    /// once in a 1-row timing CTE or scalar assignment, never per-row inside a CTE scanning <c>locked</c>.
    /// </summary>
    [Test]
    public async Task Pg001_LockedLeaseCtesSampleStorageTimeOncePerOperation_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        var violations = new List<string>();
        foreach (var (name, body) in bodies.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            violations.AddRange(CheckPerRowLockedClockRead(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG001: CTEs reading locked lease rows must sample storage time once (U-10):\n" + string.Join("\n", violations));

        const string brokenPerRowClock = """
            BEGIN
                RETURN QUERY
                WITH locked AS MATERIALIZED (
                    SELECT r.ord FROM req AS r FOR SHARE
                ),
                checked AS MATERIALIZED (
                    SELECT l.ord, clock_timestamp() AS observed_at
                    FROM locked AS l
                    WHERE l.lease_expires_at > clock_timestamp()
                )
                SELECT ord FROM checked;
            END;
            """;
        const string brokenLimitLockBarrier = """
            BEGIN
                RETURN QUERY
                WITH locked AS MATERIALIZED (
                    SELECT r.ord FROM req AS r FOR SHARE
                ),
                timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS observed_at
                    FROM (SELECT 1 FROM locked LIMIT 1) AS lock_barrier
                )
                SELECT l.ord, t.observed_at FROM locked AS l CROSS JOIN timing AS t;
            END;
            """;

        await Assert.That(CheckPerRowLockedClockRead("broken_per_row_clock", brokenPerRowClock)).IsNotEmpty();
        await Assert.That(CheckPerRowLockedClockRead("broken_limit_lock_barrier", brokenLimitLockBarrier)).IsNotEmpty();
    }

    /// <summary>
    /// PG007 (U-13 &amp; U-17 extension): PL/pgSQL functions updating <c>workflow_signal_cursor</c> or
    /// <c>workflow_approval</c> by UUID must bind full parent-run identity
    /// (<c>tenant</c>, <c>workflow_name</c>, <c>workflow_version</c>, <c>scope</c>, <c>generation</c>, <c>revision</c>),
    /// and settled approval lookups must not filter <c>workflow_approval</c> on current <c>workflow_run.revision</c>
    /// in the <c>SELECT ... FOR UPDATE</c> predicate so idempotent replays after run advance still resolve.
    /// </summary>
    [Test]
    public async Task Pg007_PlPgSqlChildArtifactUpdatesBindParentRunIdentity_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        var violations = new List<string>();
        foreach (var (name, body) in bodies.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            violations.AddRange(CheckPlPgSqlChildArtifactIdentity(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG007: PL/pgSQL child artifact updates must bind full parent-run identity and preserve replay lookups (U-13, U-17):\n" + string.Join("\n", violations));

        const string brokenUnboundApproval = """
            BEGIN
                UPDATE bifrost_server.workflow_approval
                SET status = 'Approved'
                WHERE approval_id = p_approval_id
                  AND status = 'Pending';
            END;
            """;
        const string brokenRevisionFilteredApprovalLookup = """
            BEGIN
                SELECT wa.status
                INTO v_app_status
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id = p_approval_id
                  AND wa.tenant = p_tenant
                  AND wa.workflow_name = p_wf_name
                  AND wa.workflow_version = p_wf_ver
                  AND wa.scope = p_scope
                  AND wa.generation = v_gen
                  AND wa.revision = v_rev
                FOR UPDATE;
            END;
            """;

        const string brokenMismatchedPriorApprovalLock = """
            BEGIN
                SELECT wa.status, wa.revision
                INTO v_app_status, v_app_rev
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id = p_other_approval_id
                  AND wa.tenant = p_tenant
                  AND wa.workflow_name = p_wf_name
                  AND wa.workflow_version = p_wf_ver
                  AND wa.scope = p_scope
                  AND wa.generation = v_gen
                FOR UPDATE;

                UPDATE bifrost_server.workflow_approval
                SET status = 'Approved'
                WHERE approval_id = p_approval_id;
            END;
            """;

        await Assert.That(CheckPlPgSqlChildArtifactIdentity("broken_unbound_approval", brokenUnboundApproval)).IsNotEmpty();
        await Assert.That(CheckPlPgSqlChildArtifactIdentity("broken_revision_filtered_approval_lookup", brokenRevisionFilteredApprovalLookup)).IsNotEmpty();
        await Assert.That(CheckPlPgSqlChildArtifactIdentity("broken_mismatched_prior_lock", brokenMismatchedPriorApprovalLock)).IsNotEmpty();
    }

    /// <summary>
    /// PG011 (U-12, U-13, U-14): enforces (a) shared <c>*_batch_v*</c> functions locking <c>workflow_run</c>
    /// support <c>SKIP LOCKED</c> directly on each <c>workflow_run</c> lock (across both <c>FROM</c>/<c>JOIN</c> and
    /// update/share lock modes, with explicit documentation for owner-held lease-fenced batches); (b)
    /// <c>bifrost_server.*</c> functions incrementing <c>bifrost_allocation.pool.active_count</c> lock pool rows
    /// before <c>workflow_run</c> and check ceilings; and (c) functions inserting
    /// <c>bifrost_allocation.generation ... ON CONFLICT DO NOTHING</c> before
    /// <c>INSERT INTO bifrost_server.workflow_run</c> fence generation 1 with <c>FOR SHARE</c> or <c>RETURNING</c> <c>JOIN</c>.
    /// </summary>
    [Test]
    public async Task Pg011_BatchSkipLockedCapacityAndGenerationFencing_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        var violations = new List<string>();
        foreach (var (name, body) in bodies.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            violations.AddRange(CheckPg011Protocol(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG011: PL/pgSQL batch lock, capacity, and generation-1 fencing invariants:\n" + string.Join("\n", violations));

        const string brokenBlockingBatch = """
            BEGIN
                PERFORM 1 FROM bifrost_server.workflow_run WHERE tenant = ANY(p_tenant) FOR NO KEY UPDATE;
            END;
            """;
        const string brokenUnrelatedSkipLockedBatch = """
            BEGIN
                PERFORM 1 FROM bifrost_allocation.generation WHERE tenant = ANY(p_tenant) FOR SHARE SKIP LOCKED;
                PERFORM 1 FROM bifrost_server.workflow_run WHERE tenant = ANY(p_tenant) FOR NO KEY UPDATE;
            END;
            """;
        const string brokenJoinUpdateBatch = """
            BEGIN
                PERFORM 1
                FROM req AS r
                JOIN bifrost_server.workflow_run AS wr ON wr.tenant = r.tenant
                FOR NO KEY UPDATE OF wr;
            END;
            """;
        const string brokenJoinShareBatch = """
            BEGIN
                PERFORM 1
                FROM bifrost_server.workflow_slot AS s
                JOIN bifrost_server.workflow_run AS wr ON wr.tenant = s.tenant
                FOR SHARE OF wr;
            END;
            """;
        const string brokenUncappedIncrement = """
            BEGIN
                PERFORM 1 FROM bifrost_server.workflow_run WHERE run_id = p_run_id FOR NO KEY UPDATE;
                UPDATE bifrost_allocation.pool SET active_count = active_count + 1 WHERE pool = p_pool;
            END;
            """;
        const string brokenUnfencedGen1 = """
            BEGIN
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES (p_tenant, p_scope, 1)
                ON CONFLICT DO NOTHING;
                INSERT INTO bifrost_server.workflow_run (run_id) VALUES (p_run_id);
            END;
            """;
        const string brokenLongSubqueryWithSiblingFence = """
            BEGIN
                IF $43 THEN
                    WITH input AS MATERIALIZED (SELECT 1 AS ord),
                    gen AS (
                        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                        SELECT d.tenant, d.scope, 1
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                            FROM input AS inp
                        ) AS d
                        ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                        ON CONFLICT (tenant, scope) DO NOTHING
                    ),
                    inserted AS MATERIALIZED (
                        INSERT INTO bifrost_server.workflow_run (run_id)
                        SELECT inp.run_id FROM input AS inp
                    )
                    SELECT 1;
                ELSE
                    WITH gen AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                        VALUES (p_tenant, p_scope, 1)
                        ON CONFLICT (tenant, scope) DO NOTHING
                        RETURNING tenant, scope
                    ),
                    inserted AS MATERIALIZED (
                        INSERT INTO bifrost_server.workflow_run (run_id)
                        SELECT inp.run_id FROM input AS inp JOIN gen ON gen.tenant = inp.tenant
                    )
                    SELECT 1;
                END IF;
            END;
            """;

        await Assert.That(CheckPg011Protocol("bifrost_server.broken_batch_v1", brokenBlockingBatch)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_unrelated_skip_batch_v1", brokenUnrelatedSkipLockedBatch)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_join_update_batch_v1", brokenJoinUpdateBatch)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_join_share_batch_v1", brokenJoinShareBatch)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_uncapped_v1", brokenUncappedIncrement)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_unfenced_v1", brokenUnfencedGen1)).IsNotEmpty();
        await Assert.That(CheckPg011Protocol("bifrost_server.broken_sibling_unfenced_v1", brokenLongSubqueryWithSiblingFence)).IsNotEmpty();
    }

    /// <summary>
    /// PG012: forbids partial-index-defeating <c>(not_before IS NULL OR not_before &lt;= ...)</c> predicates
    /// on <c>bifrost_server.workflow_queue</c>, requiring separate ready/due partial-index probes.
    /// </summary>
    [Test]
    public async Task Pg012_WorkflowQueueQueriesAvoidPartialIndexBreakingOr_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        var violations = new List<string>();
        foreach (var (name, body) in bodies.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            violations.AddRange(CheckWorkflowQueuePartialIndexOr(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG012: workflow_queue predicates must split ready and due partial-index probes:\n" + string.Join("\n", violations));

        const string brokenQueueOr = """
            BEGIN
                PERFORM 1
                FROM bifrost_server.workflow_queue AS q
                WHERE q.pool = $1
                  AND (q.not_before IS NULL OR q.not_before <= v_now);
            END;
            """;

        await Assert.That(CheckWorkflowQueuePartialIndexOr("bifrost_server.broken_queue_or_v1", brokenQueueOr)).IsNotEmpty();
    }

    /// <summary>
    /// PG013 (U-12): verifies that capacity-denied <c>Running</c> successor inserts into
    /// <c>bifrost_server.workflow_queue</c> use <c>queue_kind = 3</c> (matching <c>claim_queued_leases_v2</c>'s
    /// <c>Running</c>/<c>active_work_id IS NULL</c> predicate) and never <c>queue_kind = 1</c> (<c>Waiting</c> only).
    /// </summary>
    [Test]
    public async Task Pg013_WorkflowQueueKindMatchesWorkflowRunRecoveryPredicate_WithBrokenControl()
    {
        var bodies = DiscoverLatestWorkflowSchemaFunctions();
        var violations = new List<string>();
        foreach (var (name, body) in bodies.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
        {
            violations.AddRange(CheckWorkflowQueueKindParity(name, body));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG013: workflow_queue queue_kind must match workflow_run state accepted by claim_queued_leases_v2 (U-12):\n" + string.Join("\n", violations));

        const string brokenRunningKind1 = """
            BEGIN
                ELSIF p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '' THEN
                    INSERT INTO bifrost_server.workflow_queue (
                        pool, tenant, workflow_name, workflow_version, scope,
                        invocation_id, queued_at, not_before, queue_kind)
                    VALUES (
                        p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope,
                        p_next_invocation, v_now, NULL::timestamptz, 1::smallint)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
                END IF;
            END;
            """;

        await Assert.That(CheckWorkflowQueueKindParity("bifrost_server.broken_running_kind1_v1", brokenRunningKind1)).IsNotEmpty();
    }

    private static List<string> CheckPerRowLockedClockRead(string fnName, string body)
    {
        var problems = new List<string>();
        if (PerRowLockedClockRegex().IsMatch(body))
        {
            problems.Add($"PG001: '{fnName}' calls clock_timestamp() directly in a CTE scanning locked rows instead of sampling storage time once.");
        }

        if (LazyLimitLockBarrierRegex().IsMatch(body))
        {
            problems.Add($"PG001: '{fnName}' uses LIMIT inside a locked timing barrier before clock_timestamp(); consume all locked rows via count(*) so every row is locked first.");
        }

        return problems;
    }

    private static List<string> CheckPlPgSqlChildArtifactIdentity(string fnName, string body)
    {
        var problems = new List<string>();
        foreach (Match match in ChildArtifactUpdateByIdRegex().Matches(body))
        {
            string table = match.Groups[1].Value;
            string idColumn = match.Groups[2].Value;
            string idExpr = match.Groups[3].Value;
            string statement = match.Value;
            if (HasFullParentRunIdentityPredicates(statement)
                || HasPriorLockedParentRunIdentityCheck(body, match.Index, table, idColumn, idExpr))
            {
                continue;
            }

            problems.Add($"PG007: '{fnName}' updates {table} by UUID without binding tenant, workflow_name, workflow_version, scope, generation, and revision.");
        }

        if (ApprovalLookupRevisionFilterRegex().IsMatch(body))
        {
            problems.Add($"PG007: '{fnName}' filters workflow_approval SELECT FOR UPDATE on current run revision, breaking settled approval replay after the run advances (U-17).");
        }

        return problems;
    }

    private static List<string> CheckWorkflowQueueKindParity(string fnName, string body)
    {
        var problems = new List<string>();
        if (RunningSuccessorQueueKind1Regex().IsMatch(body))
        {
            problems.Add($"PG013: '{fnName}' inserts queue_kind = 1 for a Running successor; use queue_kind = 3 so claim_queued_leases_v2 does not discard the recovery entry (U-12).");
        }

        return problems;
    }

    private static bool HasPriorLockedParentRunIdentityCheck(
        string body,
        int updateIndex,
        string table,
        string idColumn,
        string idExpr)
    {
        string prefix = body[..updateIndex];
        foreach (Match selectMatch in PriorLockedArtifactSelectRegex().Matches(prefix))
        {
            if (MatchesLockedArtifactIdentity(body, updateIndex, selectMatch, table, idColumn, idExpr))
            {
                return true;
            }
        }

        return false;
    }

    private static bool MatchesLockedArtifactIdentity(
        string body,
        int updateIndex,
        Match selectMatch,
        string table,
        string idColumn,
        string idExpr)
    {
        if (!string.Equals(selectMatch.Groups[1].Value, table, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string selectSql = selectMatch.Value;
        string escapedId = Regex.Escape(idExpr);
        bool bindsSameId = Regex.IsMatch(selectSql, $@"\b{Regex.Escape(idColumn)}\s*=\s*{escapedId}\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)
            || Regex.IsMatch(selectSql, $@"\bINTO\b[^;]*?\b{escapedId}\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline);
        return bindsSameId && HasFullParentRunIdentityPredicates(body[selectMatch.Index..updateIndex]);
    }

    private static bool HasFullParentRunIdentityPredicates(string statement) =>
        statement.Contains("tenant", StringComparison.OrdinalIgnoreCase)
        && statement.Contains("workflow_name", StringComparison.OrdinalIgnoreCase)
        && statement.Contains("workflow_version", StringComparison.OrdinalIgnoreCase)
        && statement.Contains("scope", StringComparison.OrdinalIgnoreCase)
        && statement.Contains("generation", StringComparison.OrdinalIgnoreCase)
        && statement.Contains("revision", StringComparison.OrdinalIgnoreCase);

    private static List<string> CheckPg011Protocol(string fnName, string body)
    {
        var problems = new List<string>();
        CheckBatchSkipLocked(fnName, body, problems);
        CheckPoolIncrementCapAndLockOrder(fnName, body, problems);
        CheckGenerationOneAdmissionFence(fnName, body, problems);
        return problems;
    }

    private static void CheckBatchSkipLocked(string fnName, string body, List<string> problems)
    {
        if (!fnName.Contains("_batch_v", StringComparison.OrdinalIgnoreCase)
            || IsOwnerHeldBlockingBatchFunction(fnName))
        {
            return;
        }

        var locks = WorkflowRunLockRegex().Matches(body);
        if (locks.Count == 0)
        {
            return;
        }

        bool hasWorkflowRunSkipLocked = locks.Cast<Match>()
            .Any(static m => m.Value.Contains("SKIP LOCKED", StringComparison.OrdinalIgnoreCase));
        foreach (Match lockMatch in locks)
        {
            if (lockMatch.Value.Contains("SKIP LOCKED", StringComparison.OrdinalIgnoreCase)
                || (hasWorkflowRunSkipLocked && IsInsideWaitBranch(body, lockMatch.Index)))
            {
                continue;
            }

            problems.Add($"PG011: batch function '{fnName}' locks workflow_run without SKIP LOCKED on that lock (head-of-line blocking hazard).");
        }
    }

    private static bool IsInsideWaitBranch(string body, int index)
    {
        int start = Math.Max(0, index - 1600);
        return body[start..index].Contains("IF p_wait THEN", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Identifies owner-held lease-fenced batch functions that intentionally wait on <c>workflow_run</c> rather than
    /// skipping locked rows: <c>rotate_step_leases_batch_v1</c> (skipping a transiently locked row would falsely report
    /// <c>LeaseLost</c> and abort a live step retry) and <c>write_attempt_step_memos_batch_v1</c> (required by
    /// <c>PG003</c>/U-10 <c>ServerMemoLeaseLockWaitTests</c> to block on <c>FOR SHARE</c> behind concurrent lease-expiry
    /// holders before sampling <c>clock_timestamp()</c>).
    /// </summary>
    private static bool IsOwnerHeldBlockingBatchFunction(string fnName) =>
        fnName.Equals("bifrost_server.rotate_step_leases_batch_v1", StringComparison.OrdinalIgnoreCase)
        || fnName.Equals("bifrost_server.write_attempt_step_memos_batch_v1", StringComparison.OrdinalIgnoreCase);

    private static void CheckPoolIncrementCapAndLockOrder(string fnName, string body, List<string> problems)
    {
        if (!PoolActiveCountIncrementRegex().IsMatch(body))
        {
            return;
        }

        int poolLockIndex = PoolTableLockRegex().Match(body) is { Success: true } pm ? pm.Index : -1;
        int runLockIndex = WorkflowRunLockRegex().Match(body) is { Success: true } rm ? rm.Index : -1;
        if (runLockIndex >= 0 && (poolLockIndex < 0 || poolLockIndex > runLockIndex))
        {
            problems.Add($"PG011: '{fnName}' increments bifrost_allocation.pool.active_count without locking pool before workflow_run.");
        }

        bool checksCap = body.Contains("pool_cap", StringComparison.OrdinalIgnoreCase)
            || body.Contains("p_pool_cap", StringComparison.OrdinalIgnoreCase)
            || body.Contains("v_room", StringComparison.OrdinalIgnoreCase)
            || body.Contains("pool_limit", StringComparison.OrdinalIgnoreCase)
            || body.Contains("p_pool_limit", StringComparison.OrdinalIgnoreCase)
            || body.Contains("v_pool_limit", StringComparison.OrdinalIgnoreCase)
            || body.Contains("$4::integer", StringComparison.OrdinalIgnoreCase);
        if (!checksCap)
        {
            problems.Add($"PG011: '{fnName}' increments bifrost_allocation.pool.active_count without checking pool capacity limits.");
        }
    }

    private static void CheckGenerationOneAdmissionFence(string fnName, string body, List<string> problems)
    {
        if (fnName.Equals("bifrost_server.advance_leases_v1", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        var matches = GenerationInsertDoNothingRegex().Matches(body);
        if (matches.Count == 0 || !WorkflowRunInsertRegex().IsMatch(body))
        {
            return;
        }

        for (int i = 0; i < matches.Count; i++)
        {
            Match current = matches[i];
            int nextLimit = i + 1 < matches.Count ? matches[i + 1].Index : body.Length;
            int windowEnd = Math.Min(nextLimit, current.Index + 4000);
            string window = body[current.Index..windowEnd];
            if (!WorkflowRunInsertRegex().IsMatch(window) || HasGenerationOneFence(window, current.Length))
            {
                continue;
            }

            problems.Add($"PG011: '{fnName}' inserts into bifrost_allocation.generation ON CONFLICT DO NOTHING before workflow_run without FOR SHARE generation-1 or RETURNING JOIN fencing.");
        }
    }

    private static bool HasGenerationOneFence(string window, int insertMatchLength)
    {
        bool hasForShareFence = GenerationForShareRegex().IsMatch(window)
            && (window.Contains("IS DISTINCT FROM 1", StringComparison.OrdinalIgnoreCase)
                || window.Contains("<> 1", StringComparison.OrdinalIgnoreCase)
                || window.Contains("!= 1", StringComparison.OrdinalIgnoreCase)
                || window.Contains("= 1", StringComparison.OrdinalIgnoreCase));
        if (hasForShareFence)
        {
            return true;
        }

        int afterInsertEnd = Math.Min(window.Length, insertMatchLength + 200);
        if (RowCountDiagnosticsRegex().IsMatch(window[..afterInsertEnd]))
        {
            return true;
        }

        return window[..afterInsertEnd].Contains("RETURNING", StringComparison.OrdinalIgnoreCase)
            && GenerationReturningInnerJoinRegex().IsMatch(window);
    }

    private static List<string> CheckWorkflowQueuePartialIndexOr(string fnName, string body)
    {
        var problems = new List<string>();
        if (!body.Contains("bifrost_server.workflow_queue", StringComparison.OrdinalIgnoreCase))
        {
            return problems;
        }

        foreach (Match match in WorkflowQueueNotBeforeOrRegex().Matches(body))
        {
            int fromIndex = body.LastIndexOf("bifrost_server.workflow_queue", match.Index, StringComparison.OrdinalIgnoreCase);
            if (fromIndex < 0)
            {
                continue;
            }

            string window = body[fromIndex..match.Index];
            if (window.Contains("queued_seq =", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            problems.Add($"PG012: '{fnName}' uses (not_before IS NULL OR not_before <= ...) on workflow_queue, defeating partial indexes.");
        }

        return problems;
    }

    [GeneratedRegex(@"\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ForUpdateRegex();

    [GeneratedRegex(@"(?:\bINSERT\s+INTO\s+(?:bifrost_allocation\.pool(?:_tenant_active)?|bifrost_server\.workflow_pool(?:_tenant)?_pending_count)\b|(?:FROM|UPDATE)\s+(?:bifrost_allocation\.pool(?:_tenant_active)?|bifrost_server\.workflow_pool(?:_tenant)?_pending_count)\b[\s\S]{0,240}?(?:FOR\s+(?:NO\s+KEY\s+)?UPDATE|SET\s+))", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex CallerTxSharedPoolLockRegex();

    [GeneratedRegex(@"\bSELECT\b(?:(?!\bFROM\s*\().){0,400}?\bclock_timestamp\s*\(\s*\)(?:(?!\bFROM\s*\().){0,200}?\bFROM\s+locked\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex PerRowLockedClockRegex();

    [GeneratedRegex(@"\bclock_timestamp\s*\(\s*\)[^;]{0,160}?\bFROM\s*\(\s*SELECT\b[^;]{0,120}?\bFROM\s+locked\b[^;]{0,80}?\bLIMIT\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex LazyLimitLockBarrierRegex();

    [GeneratedRegex(@"\bUPDATE\s+bifrost_server\.(workflow_signal_cursor|workflow_approval)\b[\s\S]{0,600}?\bWHERE\b[^;]*?\b(cursor_id|approval_id)\s*=\s*([a-z0-9_.]+)[^;]*;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ChildArtifactUpdateByIdRegex();

    [GeneratedRegex(@"\bSELECT\b[^;]{0,1200}?\bFROM\s+bifrost_server\.(workflow_signal_cursor|workflow_approval)\b[^;]{0,800}?\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b[^;]*;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex PriorLockedArtifactSelectRegex();

    [GeneratedRegex(@"\bFROM\s+bifrost_server\.workflow_approval\b[^;]{0,500}?\brevision\s*=\s*v_r?rev\b[^;]{0,200}?\bFOR\s+UPDATE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex ApprovalLookupRevisionFilterRegex();

    [GeneratedRegex(@"\bp_next_status\s*=\s*'Running'[^;]{0,400}?\bINSERT\s+INTO\s+bifrost_server\.workflow_queue\b[^;]{0,400}?\b1(?:::smallint)?\s*\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex RunningSuccessorQueueKind1Regex();

    [GeneratedRegex(@"\b(?:FROM|JOIN)\s+bifrost_server\.workflow_run\b[^;]{0,600}?\bFOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)(?:\s+OF\s+[a-z0-9_]+)?(?:\s+SKIP\s+LOCKED)?\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex WorkflowRunLockRegex();

    [GeneratedRegex(@"\bFROM\s+bifrost_allocation\.pool\b[\s\S]{0,240}?\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex PoolTableLockRegex();

    [GeneratedRegex(@"\b(?:UPDATE|INSERT\s+INTO)\s+bifrost_allocation\.pool\b[\s\S]{0,300}?\bactive_count\s*=\s*(?:bifrost_allocation\.pool\.)?active_count\s*\+", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex PoolActiveCountIncrementRegex();

    [GeneratedRegex(@"\bINSERT\s+INTO\s+bifrost_allocation\.generation\b[^;]{0,1600}?\bON\s+CONFLICT[^;]{0,120}?\bDO\s+NOTHING\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex GenerationInsertDoNothingRegex();

    [GeneratedRegex(@"\bINSERT\s+INTO\s+bifrost_server\.workflow_run\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex WorkflowRunInsertRegex();

    [GeneratedRegex(@"\b(?:FROM|JOIN)\s+bifrost_allocation\.generation\b[^;]{0,800}?\bFOR\s+SHARE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex GenerationForShareRegex();

    [GeneratedRegex(@"(?<!\bLEFT\s+)(?<!\bRIGHT\s+)(?<!\bFULL\s+)(?<!\bOUTER\s+)\bJOIN\s+gen\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex GenerationReturningInnerJoinRegex();

    [GeneratedRegex(@"\bGET\s+DIAGNOSTICS\s+[a-z0-9_]+\s*=\s*ROW_COUNT\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex RowCountDiagnosticsRegex();

    [GeneratedRegex(@"\bnot_before\s+IS\s+NULL\s+OR\s+[a-z0-9_.]*not_before\s*<=", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex WorkflowQueueNotBeforeOrRegex();

    [GeneratedRegex(@"\b(?:clock_timestamp|statement_timestamp|now)\s*\(\s*\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ClockReadRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\(([^)]*)\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex CreateFunctionRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\([^)]*\).*?AS\s+(\$[a-z0-9_]*\$)(.*?)\2\s*;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex CreateFunctionBodyRegex();

    [GeneratedRegex(@"\b(count|sum|min|max)\s*\([^)]*\)\s*(?:FILTER\s*\([^)]*\)\s*)?(?:::[a-z0-9_]+\s*)?FROM\s+(bifrost_server\.workflow_run|bifrost_server\.workflow_queue|bifrost_server\.workflow_checkpoint|bifrost_allocation\.workflow_pending|bifrost_allocation\.open_work|bifrost_allocation\.intent|bifrost_effects\.attempt_step_memo)\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex UnboundedHotTableAggregateRegex();

    [GeneratedRegex(@"\b(count|sum|min|max)\s*\([^)]*\)\s*(?:FILTER\s*\([^)]*\)\s*)?(?:::[a-z0-9_]+\s*)?FROM\s*\(", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex AggregateFromDerivedTableRegex();

    [GeneratedRegex(@"\bFROM\s+(bifrost_server\.workflow_run|bifrost_server\.workflow_queue|bifrost_server\.workflow_checkpoint|bifrost_allocation\.workflow_pending|bifrost_allocation\.open_work|bifrost_allocation\.intent|bifrost_effects\.attempt_step_memo)\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex HotRuntimeTableFromRegex();

    [GeneratedRegex(@"\bLIMIT\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex SqlLimitRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\([^)]*\).*?\$\$;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex CreateFunctionHeaderRegex();

    [GeneratedRegex(@"SELECT\s+\*\s+FROM\s+(bifrost_[a-z0-9_]+\.[a-z0-9_]+)\s*\(([^;\r\n""]+)\)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex SelectFromFunctionCallRegex();

    [GeneratedRegex(@"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(bifrost_[a-z0-9_]+\.[a-z0-9_]+)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex CreateTableRegex();
}
