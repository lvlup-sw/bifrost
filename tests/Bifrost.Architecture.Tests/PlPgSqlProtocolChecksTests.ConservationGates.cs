// =============================================================================
// <copyright file="PlPgSqlProtocolChecksTests.ConservationGates.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// U-22 PostgreSQL schema conservation gates (<c>PG006</c> rewired, <c>PG014</c>, <c>PG015</c>, <c>PG016</c>)
/// evaluated against the active schema state obtained by replaying <c>Workflow/Migrations</c> and
/// <c>Allocator/Migrations</c> in chronological order.
/// </summary>
public sealed partial class PlPgSqlProtocolChecksTests
{
    private static readonly HashSet<string> Pg006ExemptTriggerFunctions = new(StringComparer.OrdinalIgnoreCase)
    {
        "bifrost_server.raise_catalog_epoch",
    };

    private static readonly string[] RetiredWorkflowFunctions =
    [
        "bifrost_server.advance_leases_v1",
        "bifrost_server.hand_off_v1",
        "bifrost_server.hand_off_lease_v1",
        "bifrost_server.finish_carriers_v1",
        "bifrost_server.release_slot_v1",
        "bifrost_server.claim_expired_leases_v1",
        "bifrost_server.claim_queued_leases_v1",
        "bifrost_server.claim_due_waits_v1",
        "bifrost_server.register_wait_v1",
        "bifrost_server.start_children_v1",
        "bifrost_server.deliver_signal_and_claim_v1",
        "bifrost_server.record_approval_and_claim_v1",
        "bifrost_server.finish_parallel_arm_and_fold_join_v1",
    ];

    private static readonly HashSet<string> Pg014HotRuntimeTables = new(StringComparer.OrdinalIgnoreCase)
    {
        "bifrost_server.workflow_run",
        "bifrost_server.workflow_queue",
        "bifrost_server.workflow_slot",
        "bifrost_server.workflow_checkpoint",
        "bifrost_allocation.open_work",
        "bifrost_allocation.intent",
        "bifrost_server.attempt_step_memo",
    };

    private static readonly HashSet<string> Pg015ColdCarrierOrProjectionFunctions = new(StringComparer.OrdinalIgnoreCase)
    {
        "bifrost_server.abandon_run_v1",
        "bifrost_server.apply_wait_inputs_v1",
        "bifrost_server.capture_operations_workflow_run",
        "bifrost_server.commit_transition_v1",
        "bifrost_server.enqueue_caller_tx_run_v1",
        "bifrost_server.hand_off_cross_pool_v1",
        "bifrost_server.kernel_advance_waiting_v1",
        "bifrost_server.kernel_side_records_v1",
        "bifrost_server.materialize_carrier_v2",
        "bifrost_server.migrate_run_v1",
        "bifrost_server.read_wake_plan_v1",
        "bifrost_server.record_no_progress_fault_v1",
        "bifrost_server.settle_batch_group_v1",
        "bifrost_server.write_attempt_step_memos_batch_v1",
    };

    private static readonly HashSet<string> Pg016NonArrayAllowedFunctions = new(StringComparer.OrdinalIgnoreCase)
    {
        "bifrost_server.apply_wait_inputs_v1",
        "bifrost_server.claim_queued_leases_v2",
        "bifrost_server.commit_transition_v1",
        "bifrost_server.hand_off_cross_pool_v1",
        "bifrost_server.kernel_advance_waiting_v1",
        "bifrost_server.start_children_batch_v1",
        "bifrost_server.sync_workflow_queue_pending_counts_del_v1",
        "bifrost_server.sync_workflow_queue_pending_counts_ins_v1",
        "bifrost_server.sync_workflow_queue_pending_counts_upd_v1",
    };

    private static readonly string[] AllSchemaMigrationDirectories =
    [
        "src/Bifrost.Schema/Allocator/Migrations",
        "src/Bifrost.Schema/Catalog/Migrations",
        "src/Bifrost.Schema/Control/Migrations",
        "src/Bifrost.Schema/Effects/Migrations",
        "src/Bifrost.Schema/Runner/Migrations",
        "src/Bifrost.Schema/Scheduler/Migrations",
        "src/Bifrost.Schema/Workflow/Migrations",
    ];

    private sealed record ActiveSchemaFunction(
        string Name,
        string ArgText,
        string BodySql,
        string DefinitionSql,
        List<string> AlterStatements,
        string SourceFile)
    {
        public string FullSql => this.AlterStatements.Count == 0
            ? this.DefinitionSql
            : this.DefinitionSql + "\n" + string.Join("\n", this.AlterStatements);

        public bool IsTriggerFunction => ReturnsTriggerRegex().IsMatch(this.DefinitionSql);
    }

    private sealed record ActiveSchemaTrigger(string TableName, string TriggerName, string DefinitionSql, string SourceFile);

    private sealed record ActiveSchemaState(
        Dictionary<string, ActiveSchemaFunction> Functions,
        Dictionary<(string Table, string Trigger), ActiveSchemaTrigger> Triggers);

    private static async Task VerifyPg006FullSchemaPlanCacheAndControlsAsync()
    {
        var schema = ReplayActiveSchema(["src/Bifrost.Schema/Workflow/Migrations", "src/Bifrost.Schema/Allocator/Migrations"]);
        await Assert.That(schema.Functions).IsNotEmpty();

        var violations = new List<string>();
        foreach (var fn in schema.Functions.Values.OrderBy(f => f.Name, StringComparer.OrdinalIgnoreCase))
        {
            if (!fn.Name.StartsWith("bifrost_server.", StringComparison.OrdinalIgnoreCase)
                || Pg006ExemptTriggerFunctions.Contains(fn.Name))
            {
                continue;
            }

            violations.AddRange(CheckPg006GenericPlanFunction(fn.Name, fn.FullSql));
        }

        foreach (var retired in RetiredWorkflowFunctions)
        {
            if (schema.Functions.ContainsKey(retired))
            {
                violations.Add($"PG006: retired scalar/v1 function '{retired}' is still active in the schema.");
            }
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG006: every active non-trigger bifrost_server function must pin enable_seqscan = off, jit = off, and force_generic_plan, and retired v1 functions must stay dropped:\n" + string.Join("\n", violations));

        var escrowFile = RepoTree.RequireFile("src/Bifrost.Schema/Allocator/Migrations/20261222000053_CapacityEscrow.cs");
        await Assert.That(File.ReadAllText(escrowFile)).Contains("SET plan_cache_mode = force_custom_plan");

        const string missingGenericControl = """
            CREATE OR REPLACE FUNCTION bifrost_server.broken_oltp_v1(p_ids uuid[])
            RETURNS TABLE(id uuid)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_custom_plan
            AS $$
            BEGIN
                RETURN QUERY SELECT x FROM unnest(p_ids) AS x;
            END;
            $$;
            """;
        const string validGenericControl = """
            CREATE OR REPLACE FUNCTION bifrost_server.valid_oltp_v1(p_ids uuid[])
            RETURNS TABLE(id uuid)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_generic_plan
            AS $$
            BEGIN
                RETURN QUERY SELECT x FROM unnest(p_ids) AS x;
            END;
            $$;
            """;

        await Assert.That(CheckPg006GenericPlanFunction("bifrost_server.broken_oltp_v1", missingGenericControl)).IsNotEmpty();
        const string validName = "bifrost_server.valid_oltp_v1";
        const string custom = "ALTER FUNCTION bifrost_server.valid_oltp_v1(uuid[]) SET plan_cache_mode TO force_custom_plan;";
        const string generic = "ALTER FUNCTION bifrost_server.valid_oltp_v1(uuid[]) SET plan_cache_mode = force_generic_plan;";
        await Assert.That(CheckPg006GenericPlanFunction(validName, validGenericControl)).IsEmpty();
        await Assert.That(CheckPg006GenericPlanFunction(validName, validGenericControl + custom)).IsNotEmpty();
        await Assert.That(CheckPg006GenericPlanFunction(validName, validGenericControl + custom + generic)).IsEmpty();
        await Assert.That(CheckPg006GenericPlanFunction(validName, validGenericControl + "ALTER FUNCTION bifrost_server.valid_oltp_v1(uuid[]) RESET jit;")).IsNotEmpty();
        await Assert.That(CheckPg006GenericPlanFunction(validName, validGenericControl + "ALTER FUNCTION bifrost_server.valid_oltp_v1(uuid[]) RESET ALL;")).IsNotEmpty();
    }

    /// <summary>
    /// PG014 (U-22): every active <c>FOR EACH ROW</c> <c>UPDATE</c> trigger on a hot runtime table
    /// guards a change of the same column with <c>IS DISTINCT FROM</c> or a strict revision transition.
    /// </summary>
    [Test]
    public async Task Pg014_HotTableForEachRowUpdateTriggers_RequireWhenGuard_WithBrokenControl()
    {
        var schema = ReplayActiveSchema(["src/Bifrost.Schema/Workflow/Migrations", "src/Bifrost.Schema/Allocator/Migrations"]);
        await Assert.That(schema.Triggers).IsNotEmpty();

        var violations = new List<string>();
        foreach (var trigger in schema.Triggers.Values.OrderBy(t => t.TableName, StringComparer.OrdinalIgnoreCase).ThenBy(t => t.TriggerName, StringComparer.OrdinalIgnoreCase))
        {
            violations.AddRange(CheckPg014HotTrigger(trigger.TableName, trigger.TriggerName, trigger.DefinitionSql));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG014: every active FOR EACH ROW UPDATE trigger on a hot runtime table must guard an OLD to NEW change in WHEN:\n" + string.Join("\n", violations));

        const string unguardedTrigger = """
            CREATE TRIGGER bad_run_update
            AFTER UPDATE ON bifrost_server.workflow_run
            FOR EACH ROW
            EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();
            """;
        const string guardedTrigger = """
            CREATE TRIGGER good_run_update
            AFTER UPDATE OF status ON bifrost_server.workflow_run
            FOR EACH ROW
            WHEN (NEW.status IS DISTINCT FROM OLD.status)
            EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();
            """;

        await Assert.That(CheckPg014HotTrigger("bifrost_server.workflow_run", "bad_run_update", unguardedTrigger)).IsNotEmpty();
        var nullOnly = guardedTrigger.Replace("IS DISTINCT FROM OLD.status", "IS NOT NULL", StringComparison.Ordinal);
        var unrelated = guardedTrigger.Replace("OLD.status", "OLD.run_id", StringComparison.Ordinal);
        await Assert.That(CheckPg014HotTrigger("bifrost_server.workflow_run", "null_only", nullOnly)).IsNotEmpty();
        await Assert.That(CheckPg014HotTrigger("bifrost_server.workflow_run", "unrelated", unrelated)).IsNotEmpty();
        await Assert.That(CheckPg014HotTrigger("bifrost_server.workflow_run", "good_run_update", guardedTrigger)).IsEmpty();
    }

    /// <summary>
    /// PG015 (U-22): rejects <c>::jsonb</c>, <c>jsonb_build_object</c>, and <c>jsonb_agg</c> inside
    /// active hot write-path <c>bifrost_server</c> PL/pgSQL functions and active <c>work_result</c>/<c>visit_record</c> writers.
    /// </summary>
    [Test]
    public async Task Pg015_HotWriteFunctions_AvoidJsonbReparseAndAggregation_WithBrokenControl()
    {
        var schema = ReplayActiveSchema(["src/Bifrost.Schema/Workflow/Migrations", "src/Bifrost.Schema/Allocator/Migrations"]);
        var violations = new List<string>();
        foreach (var fn in schema.Functions.Values.OrderBy(f => f.Name, StringComparer.OrdinalIgnoreCase))
        {
            if (fn.Name.StartsWith("bifrost_server.", StringComparison.OrdinalIgnoreCase)
                && !Pg015ColdCarrierOrProjectionFunctions.Contains(fn.Name))
            {
                violations.AddRange(CheckPg015HotWriteJsonb(fn.Name, fn.DefinitionSql));
                continue;
            }

            if (WritesWorkResultOrVisitRecordRegex().IsMatch(fn.DefinitionSql))
            {
                violations.AddRange(CheckPg015HotWriteJsonb(fn.Name, fn.DefinitionSql));
            }
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG015: hot write-path SQL functions must not use ::jsonb, jsonb_build_object, or jsonb_agg:\n" + string.Join("\n", violations));

        const string brokenHotWrite = """
            CREATE OR REPLACE FUNCTION bifrost_server.bad_hot_write_v1(p_payload text[])
            RETURNS void LANGUAGE plpgsql AS $$
            BEGIN
                UPDATE bifrost_server.workflow_checkpoint SET state_envelope = (p_payload[1])::jsonb::text;
            END;
            $$;
            """;
        const string validHotWrite = """
            CREATE OR REPLACE FUNCTION bifrost_server.good_hot_write_v1(p_payload text[])
            RETURNS void LANGUAGE plpgsql AS $$
            BEGIN
                UPDATE bifrost_server.workflow_checkpoint SET state_envelope = p_payload[1];
            END;
            $$;
            """;

        await Assert.That(CheckPg015HotWriteJsonb("bifrost_server.bad_hot_write_v1", brokenHotWrite)).IsNotEmpty();
        await Assert.That(CheckPg015HotWriteJsonb("bifrost_server.good_hot_write_v1", validHotWrite)).IsEmpty();
    }

    /// <summary>
    /// PG016 (U-22): active <c>bifrost_server</c> PL/pgSQL functions mutating shared contention tables
    /// (<c>bifrost_allocation.pool</c>, <c>pool_tenant_active</c>, <c>workflow_pool*_pending_count</c>,
    /// or <c>workflow_join_barrier</c>) must take array (<c>[]</c>) <c>unnest</c> batch inputs and aggregate
    /// deltas per key with <c>GROUP BY</c>.
    /// </summary>
    [Test]
    public async Task Pg016_SharedContentionRowWriters_AmortizeDeltasInArrayBatches_WithBrokenControl()
    {
        var schema = ReplayActiveSchema(["src/Bifrost.Schema/Workflow/Migrations"]);
        var violations = new List<string>();
        foreach (var fn in schema.Functions.Values.OrderBy(f => f.Name, StringComparer.OrdinalIgnoreCase))
        {
            if (Pg016NonArrayAllowedFunctions.Contains(fn.Name))
            {
                continue;
            }

            violations.AddRange(CheckPg016SharedRowAmortization(fn.Name, fn.DefinitionSql));
        }

        await Assert.That(violations).IsEmpty()
            .Because("PG016: active bifrost_server functions mutating shared pool or join-barrier rows must accept array unnest batch inputs and aggregate deltas with GROUP BY:\n" + string.Join("\n", violations));

        const string brokenScalarPoolWrite = """
            CREATE OR REPLACE FUNCTION bifrost_server.bad_scalar_pool_v1(p_pool text)
            RETURNS void LANGUAGE plpgsql AS $$
            BEGIN
                UPDATE bifrost_allocation.pool SET active_count = active_count + 1 WHERE name = p_pool;
            END;
            $$;
            """;
        const string brokenLoop = """
            CREATE FUNCTION bifrost_server.bad_loop_v1(p_pools text[])
            RETURNS void LANGUAGE plpgsql AS $$
            DECLARE item text;
            BEGIN
                PERFORM x FROM unnest(p_pools) AS x GROUP BY x;
                FOREACH item IN ARRAY p_pools LOOP
                    UPDATE bifrost_allocation.pool SET active_count = active_count + 1 WHERE name = item;
                END LOOP;
            END;
            $$;
            """;
        const string validBatchedPoolWrite = """
            CREATE OR REPLACE FUNCTION bifrost_server.good_batch_pool_v1(p_pools text[])
            RETURNS void LANGUAGE plpgsql AS $$
            BEGIN
                WITH deltas AS (
                    SELECT pool_name, count(*)::integer AS delta
                    FROM unnest(p_pools) AS pool_name
                    GROUP BY pool_name
                )
                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + d.delta
                FROM deltas AS d
                WHERE p.name = d.pool_name;
            END;
            $$;
            """;

        await Assert.That(CheckPg016SharedRowAmortization("bifrost_server.bad_scalar_pool_v1", brokenScalarPoolWrite)).IsNotEmpty();
        await Assert.That(CheckPg016SharedRowAmortization("bifrost_server.bad_loop_v1", brokenLoop)).IsNotEmpty();
        await Assert.That(CheckPg016SharedRowAmortization("bifrost_server.good_batch_pool_v1", validBatchedPoolWrite)).IsEmpty();
    }

    private static List<string> CheckPg006GenericPlanFunction(string fnName, string fullSql)
    {
        var problems = new List<string>();
        var settings = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var options = FunctionBodyRegex().Replace(fullSql, string.Empty);
        foreach (Match clause in FunctionSettingRegex().Matches(options))
        {
            string key = clause.Groups["key"].Value;
            if (key.Equals("all", StringComparison.OrdinalIgnoreCase))
            {
                settings.Clear();
                continue;
            }

            settings[key] = clause.Groups["value"].Value;
        }

        if (!string.Equals(settings.GetValueOrDefault("enable_seqscan"), "off", StringComparison.OrdinalIgnoreCase))
        {
            problems.Add($"PG006: '{fnName}' is missing 'SET enable_seqscan = off'.");
        }

        if (!string.Equals(settings.GetValueOrDefault("jit"), "off", StringComparison.OrdinalIgnoreCase))
        {
            problems.Add($"PG006: '{fnName}' is missing 'SET jit = off'.");
        }

        if (!string.Equals(settings.GetValueOrDefault("plan_cache_mode"), "force_generic_plan", StringComparison.OrdinalIgnoreCase))
        {
            problems.Add($"PG006: '{fnName}' is missing 'SET plan_cache_mode = force_generic_plan'.");
        }

        return problems;
    }

    private static List<string> CheckPg014HotTrigger(string tableName, string triggerName, string definitionSql)
    {
        var problems = new List<string>();
        if (!Pg014HotRuntimeTables.Contains(tableName)
            || !ForEachRowRegex().IsMatch(definitionSql)
            || !TriggerUpdateEventRegex().IsMatch(definitionSql))
        {
            return problems;
        }

        if (!TriggerWhenGuardRegex().IsMatch(definitionSql))
        {
            problems.Add($"PG014: FOR EACH ROW UPDATE trigger '{triggerName}' on hot table '{tableName}' lacks a change comparison in WHEN.");
        }

        return problems;
    }

    private static List<string> CheckPg015HotWriteJsonb(string fnName, string definitionSql)
    {
        var problems = new List<string>();
        var match = HotWriteJsonbRegex().Match(definitionSql);
        if (match.Success)
        {
            problems.Add($"PG015: hot write function '{fnName}' uses forbidden JSONB construct '{match.Value}'.");
        }

        return problems;
    }

    private static List<string> CheckPg016SharedRowAmortization(string fnName, string definitionSql)
    {
        var problems = new List<string>();
        var sharedMatch = SharedContentionMutationRegex().Match(definitionSql);
        if (!sharedMatch.Success)
        {
            return problems;
        }

        int returnsIdx = definitionSql.IndexOf("RETURNS", StringComparison.OrdinalIgnoreCase);
        string header = returnsIdx > 0 ? definitionSql[..returnsIdx] : definitionSql;
        bool hasArrayInput = header.Contains("[]", StringComparison.Ordinal);
        bool groupedMutation = definitionSql.Split(';').Any(static statement =>
            SharedContentionMutationRegex().IsMatch(statement) && GroupedUnnestRegex().IsMatch(statement));
        if (!hasArrayInput || !groupedMutation)
        {
            problems.Add($"PG016: '{fnName}' mutates shared contention table '{sharedMatch.Groups[1].Value}' without array inputs and grouped unnest deltas in the mutation.");
        }

        return problems;
    }

    /// <summary>
    /// PG018 (U-23): enforces at most one live <c>_v&lt;N&gt;</c> SQL function generation per callable stem
    /// in the active replayed schema and in <c>eng/Bifrost.Analyzers/scopes.json</c> (<c>BFI001</c>),
    /// and verifies every <c>_v&lt;N&gt;</c> function listed in <c>scopes.json</c> exists in the active schema.
    /// </summary>
    [Test]
    public async Task Pg018_ActiveSchemaAndScopes_AllowSingleGenerationPerFunctionStem_WithBrokenControl()
    {
        var schema = ReplayActiveSchema(AllSchemaMigrationDirectories);
        var scopeTargets = ReadBfi001ScopeTargets();
        var activeCallables = schema.Functions.Values
            .Where(static fn => !fn.IsTriggerFunction)
            .Select(static fn => fn.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var violations = CheckPg018SingleFunctionGenerations(activeCallables, scopeTargets);
        await Assert.That(violations).IsEmpty()
            .Because("PG018 (U-23): at most one _v<N> SQL function generation per callable stem may exist in Bifrost.Schema or scopes.json:\n" + string.Join("\n", violations));

        var brokenActive = new HashSet<string>(activeCallables, StringComparer.OrdinalIgnoreCase)
        {
            "bifrost_server.claim_due_waits_v1",
        };
        await Assert.That(CheckPg018SingleFunctionGenerations(brokenActive, scopeTargets))
            .Contains(static p => p.Contains("claim_due_waits", StringComparison.OrdinalIgnoreCase));

        var brokenScopes = new HashSet<string>(scopeTargets, StringComparer.OrdinalIgnoreCase)
        {
            "bifrost_server.advance_leases_v1",
        };
        await Assert.That(CheckPg018SingleFunctionGenerations(activeCallables, brokenScopes))
            .Contains(static p => p.Contains("advance_leases_v1", StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// PG017 (U-23): every active SQL function across all schema stores must be reachable from production
    /// C# code in <c>src/</c> (excluding <c>src/Bifrost.Schema/</c>), an active trigger, or another active SQL function.
    /// </summary>
    [Test]
    public async Task Pg017_AllActiveSchemaFunctions_AreReachableFromProductionCodeOrTriggers_WithBrokenControl()
    {
        var schema = ReplayActiveSchema(AllSchemaMigrationDirectories);
        var productionWords = CollectProductionSourceIdentifiers();
        var triggerTargets = CollectActiveTriggerFunctionNames(schema.Triggers.Values);
        var activeFunctions = schema.Functions.Values.ToList();

        var unreachable = FindUnreachableSchemaFunctions(activeFunctions, productionWords, triggerTargets);
        await Assert.That(unreachable).IsEmpty()
            .Because("PG017 (U-23): every active SQL function must be reachable from src/ production code, an active trigger, or another active SQL function:\n" + string.Join("\n", unreachable));

        var brokenFunctions = new List<ActiveSchemaFunction>(activeFunctions)
        {
            new(
                "bifrost_server.unwired_phantom_helper_v1",
                string.Empty,
                "BEGIN RETURN; END;",
                "CREATE FUNCTION bifrost_server.unwired_phantom_helper_v1() RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$;",
                [],
                "src/Bifrost.Schema/Workflow/Migrations/Fake.cs"),
        };
        await Assert.That(FindUnreachableSchemaFunctions(brokenFunctions, productionWords, triggerTargets))
            .Contains(static p => p.Contains("unwired_phantom_helper_v1", StringComparison.OrdinalIgnoreCase));
    }

    private static HashSet<string> CollectProductionSourceIdentifiers()
    {
        var words = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in RepoTree.Files("src", "*.cs"))
        {
            if (!RepoTree.Relative(file).StartsWith("src/Bifrost.Schema/", StringComparison.Ordinal))
            {
                AddIdentifiersFromFile(file, words);
            }
        }

        return words;
    }

    private static void AddIdentifiersFromFile(string file, HashSet<string> words)
    {
        string text = File.ReadAllText(file);
        foreach (Match match in SqlIdentifierWordRegex().Matches(text))
        {
            words.Add(match.Value);
        }
    }

    private static HashSet<string> CollectActiveTriggerFunctionNames(IEnumerable<ActiveSchemaTrigger> triggers)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var trigger in triggers)
        {
            var match = TriggerExecuteFunctionRegex().Match(trigger.DefinitionSql);
            if (match.Success)
            {
                names.Add(match.Groups[1].Value);
            }
        }

        return names;
    }

    private static List<string> FindUnreachableSchemaFunctions(
        IReadOnlyList<ActiveSchemaFunction> activeFunctions,
        HashSet<string> productionWords,
        HashSet<string> triggerTargets)
    {
        var problems = new List<string>();
        foreach (var fn in activeFunctions.OrderBy(static f => f.Name, StringComparer.OrdinalIgnoreCase))
        {
            if (!IsActiveSchemaFunctionReachable(fn, activeFunctions, productionWords, triggerTargets))
            {
                problems.Add($"PG017: active SQL function '{fn.Name}' ({fn.SourceFile}) has no caller in src/, active triggers, or other active SQL functions.");
            }
        }

        return problems;
    }

    private static bool IsActiveSchemaFunctionReachable(
        ActiveSchemaFunction candidate,
        IReadOnlyList<ActiveSchemaFunction> allFunctions,
        HashSet<string> productionWords,
        HashSet<string> triggerTargets)
    {
        string shortName = UnqualifiedFunctionName(candidate.Name);
        if (productionWords.Contains(shortName) || triggerTargets.Contains(candidate.Name))
        {
            return true;
        }

        return IsCalledByAnotherSqlFunction(candidate.Name, shortName, allFunctions);
    }

    private static bool IsCalledByAnotherSqlFunction(
        string qualifiedName,
        string shortName,
        IReadOnlyList<ActiveSchemaFunction> allFunctions)
    {
        var pattern = new Regex(@"\b" + Regex.Escape(shortName) + @"\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);
        foreach (var other in allFunctions)
        {
            if (!string.Equals(other.Name, qualifiedName, StringComparison.OrdinalIgnoreCase)
                && pattern.IsMatch(other.BodySql))
            {
                return true;
            }
        }

        return false;
    }

    private static string UnqualifiedFunctionName(string qualifiedName)
    {
        int dot = qualifiedName.IndexOf('.');
        return dot >= 0 ? qualifiedName[(dot + 1)..] : qualifiedName;
    }

    private static List<string> CheckPg018SingleFunctionGenerations(
        IReadOnlySet<string> activeCallableFunctions,
        IReadOnlySet<string> scopeTargets)
    {
        var problems = new List<string>();
        CollectMultiGenerationStemProblems("active schema", activeCallableFunctions, problems);
        CollectMultiGenerationStemProblems("scopes.json (BFI001)", scopeTargets, problems);
        CollectStaleVersionedScopeTargets(activeCallableFunctions, scopeTargets, problems);
        return problems;
    }

    private static void CollectMultiGenerationStemProblems(
        string sourceLabel,
        IEnumerable<string> names,
        List<string> problems)
    {
        var byStem = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        foreach (var raw in names.Order(StringComparer.OrdinalIgnoreCase))
        {
            string stem = VersionSuffixRegex().Replace(raw, string.Empty);
            AddToStemGroup(byStem, stem, raw);
        }

        foreach (var (stem, group) in byStem.OrderBy(static kv => kv.Key, StringComparer.OrdinalIgnoreCase))
        {
            if (group.Count > 1)
            {
                problems.Add($"PG018: {sourceLabel} carries multiple function generations for stem '{stem}': {string.Join(", ", group)}.");
            }
        }
    }

    private static void AddToStemGroup(
        Dictionary<string, List<string>> byStem,
        string stem,
        string raw)
    {
        if (!byStem.TryGetValue(stem, out var list))
        {
            list = [];
            byStem[stem] = list;
        }

        list.Add(raw);
    }

    private static void CollectStaleVersionedScopeTargets(
        IReadOnlySet<string> activeCallableFunctions,
        IEnumerable<string> scopeTargets,
        List<string> problems)
    {
        foreach (var target in scopeTargets.Order(StringComparer.OrdinalIgnoreCase))
        {
            if (VersionSuffixRegex().IsMatch(target) && !activeCallableFunctions.Contains(target))
            {
                problems.Add($"PG018: scopes.json (BFI001) lists retired or missing versioned SQL function '{target}'.");
            }
        }
    }

    private static HashSet<string> ReadBfi001ScopeTargets()
    {
        var targets = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        using var doc = System.Text.Json.JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json")));
        var restrictions = doc.RootElement.GetProperty("rules").GetProperty("BFI001").GetProperty("restrictions");
        foreach (var restriction in restrictions.EnumerateArray())
        {
            CollectRestrictionTargets(restriction, targets);
        }

        return targets;
    }

    private static void CollectRestrictionTargets(System.Text.Json.JsonElement restriction, HashSet<string> targets)
    {
        if (!restriction.TryGetProperty("tables", out var tablesObj))
        {
            return;
        }

        foreach (var ownerProp in tablesObj.EnumerateObject())
        {
            AddJsonArrayStrings(ownerProp.Value, targets);
        }
    }

    private static void AddJsonArrayStrings(System.Text.Json.JsonElement array, HashSet<string> targets)
    {
        foreach (var item in array.EnumerateArray())
        {
            if (item.GetString() is { Length: > 0 } value)
            {
                targets.Add(value.ToLowerInvariant());
            }
        }
    }

    private static ActiveSchemaState ReplayActiveSchema(string[] directories)
    {
        var functions = new Dictionary<string, ActiveSchemaFunction>(StringComparer.OrdinalIgnoreCase);
        var triggers = new Dictionary<(string Table, string Trigger), ActiveSchemaTrigger>();
        foreach (var dir in directories)
        {
            ReplayMigrationDirectory(dir, functions, triggers);
        }

        return new ActiveSchemaState(functions, triggers);
    }

    private static void ReplayMigrationDirectory(
        string dir,
        Dictionary<string, ActiveSchemaFunction> functions,
        Dictionary<(string Table, string Trigger), ActiveSchemaTrigger> triggers)
    {
        var files = Directory.EnumerateFiles(RepoTree.RequireDirectory(dir), "*.cs", SearchOption.TopDirectoryOnly)
            .Order(StringComparer.Ordinal);
        foreach (var file in files)
        {
            ApplyMigrationFile(file, functions, triggers);
        }
    }

    private static string StripMigrationDownMethod(string source)
    {
        var match = MigrationDownMethodRegex().Match(source);
        return match.Success ? source[..match.Index] : source;
    }

    private static void ApplyMigrationFile(
        string file,
        Dictionary<string, ActiveSchemaFunction> functions,
        Dictionary<(string Table, string Trigger), ActiveSchemaTrigger> triggers)
    {
        string text = StripMigrationDownMethod(File.ReadAllText(file));
        string relative = RepoTree.Relative(file);
        var events = CollectMigrationEvents(text);
        events.Sort(static (left, right) => left.Offset.CompareTo(right.Offset));
        foreach (var ev in events)
        {
            ApplyEvent(ev, relative, functions, triggers);
        }
    }

    private readonly record struct MigrationEvent(
        int Offset,
        string Kind,
        string PrimaryKey,
        string SecondaryKey,
        string ArgText,
        string BodySql,
        string Sql);

    private static List<MigrationEvent> CollectMigrationEvents(string text)
    {
        var events = new List<MigrationEvent>();
        foreach (Match m in ActiveCreateFunctionRegex().Matches(text))
        {
            events.Add(new MigrationEvent(
                m.Index,
                "create_fn",
                m.Groups[1].Value.ToLowerInvariant(),
                string.Empty,
                m.Groups[2].Value,
                m.Groups[4].Value,
                m.Value));
        }

        foreach (Match m in ActiveAlterFunctionRegex().Matches(text))
        {
            events.Add(new MigrationEvent(m.Index, "alter_fn", m.Groups[1].Value.ToLowerInvariant(), string.Empty, string.Empty, string.Empty, m.Value));
        }

        foreach (Match m in ActiveDropFunctionRegex().Matches(text))
        {
            events.Add(new MigrationEvent(m.Index, "drop_fn", m.Groups[1].Value.ToLowerInvariant(), string.Empty, string.Empty, string.Empty, m.Value));
        }

        foreach (Match m in ActiveCreateTriggerRegex().Matches(text))
        {
            events.Add(new MigrationEvent(m.Index, "create_trg", m.Groups[2].Value.ToLowerInvariant(), m.Groups[1].Value.ToLowerInvariant(), string.Empty, string.Empty, m.Value));
        }

        foreach (Match m in ActiveDropTriggerRegex().Matches(text))
        {
            events.Add(new MigrationEvent(m.Index, "drop_trg", m.Groups[2].Value.ToLowerInvariant(), m.Groups[1].Value.ToLowerInvariant(), string.Empty, string.Empty, m.Value));
        }

        return events;
    }

    private static void ApplyEvent(
        MigrationEvent ev,
        string relative,
        Dictionary<string, ActiveSchemaFunction> functions,
        Dictionary<(string Table, string Trigger), ActiveSchemaTrigger> triggers)
    {
        if (ev.Kind == "create_fn")
        {
            functions[ev.PrimaryKey] = new ActiveSchemaFunction(ev.PrimaryKey, ev.ArgText, ev.BodySql, ev.Sql, [], relative);
            return;
        }

        if (ev.Kind == "alter_fn")
        {
            if (functions.TryGetValue(ev.PrimaryKey, out var existing))
            {
                existing.AlterStatements.Add(ev.Sql);
            }

            return;
        }

        if (ev.Kind == "drop_fn")
        {
            functions.Remove(ev.PrimaryKey);
            return;
        }

        if (ev.Kind == "create_trg")
        {
            triggers[(ev.PrimaryKey, ev.SecondaryKey)] = new ActiveSchemaTrigger(ev.PrimaryKey, ev.SecondaryKey, ev.Sql, relative);
            return;
        }

        triggers.Remove((ev.PrimaryKey, ev.SecondaryKey));
    }

    [GeneratedRegex(@"\boverride\s+void\s+Down\s*\(", RegexOptions.CultureInvariant)]
    private static partial Regex MigrationDownMethodRegex();

    [GeneratedRegex(@"\bRETURNS\s+trigger\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ReturnsTriggerRegex();

    [GeneratedRegex(@"_v\d+$", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex VersionSuffixRegex();

    [GeneratedRegex(@"\b[a-z_][a-z0-9_]*\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex SqlIdentifierWordRegex();

    [GeneratedRegex(@"EXECUTE\s+FUNCTION\s+([a-z0-9_]+\.[a-z0-9_]+)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex TriggerExecuteFunctionRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+([a-z0-9_]+\.[a-z0-9_]+)\s*\(([\s\S]*?)\)(?:(?!CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION)[\s\S])*?AS\s+\$([a-z0-9_]*)\$([\s\S]*?)\$\3\$[^;]*;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ActiveCreateFunctionRegex();

    [GeneratedRegex(@"ALTER\s+FUNCTION\s+([a-z0-9_]+\.[a-z0-9_]+)\s*\([^;]*?\b(?:SET|RESET)\s+[^;]+;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ActiveAlterFunctionRegex();

    [GeneratedRegex(@"DROP\s+FUNCTION\s+(?:IF\s+EXISTS\s+)?([a-z0-9_]+\.[a-z0-9_]+)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ActiveDropFunctionRegex();

    [GeneratedRegex(@"CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\s+([a-z0-9_]+)[\s\S]*?ON\s+([a-z0-9_]+\.[a-z0-9_]+)[\s\S]*?EXECUTE\s+FUNCTION[^;]+;", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ActiveCreateTriggerRegex();

    [GeneratedRegex(@"DROP\s+TRIGGER\s+(?:IF\s+EXISTS\s+)?([a-z0-9_]+)\s+ON\s+([a-z0-9_]+\.[a-z0-9_]+)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ActiveDropTriggerRegex();

    [GeneratedRegex(@"\bAS\s+\$(\w*)\$[\s\S]*?\$\1\$", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex FunctionBodyRegex();

    [GeneratedRegex(@"\b(?:SET\s+(?<key>enable_seqscan|jit|plan_cache_mode)\s*(?:=|\bTO\b)\s*'?(?<value>\w+)|RESET\s+(?<key>enable_seqscan|jit|plan_cache_mode|all)\b)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex FunctionSettingRegex();

    [GeneratedRegex(@"\bunnest\s*\([\s\S]*?\bGROUP\s+BY\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex GroupedUnnestRegex();

    [GeneratedRegex(@"\bFOR\s+EACH\s+ROW\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex ForEachRowRegex();

    [GeneratedRegex(@"\bUPDATE\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex TriggerUpdateEventRegex();

    [GeneratedRegex(@"\bWHEN\s*\([\s\S]*?\b(?:OLD\.(\w+)\s+IS\s+DISTINCT\s+FROM\s+NEW\.\1\b|NEW\.(\w+)\s+IS\s+DISTINCT\s+FROM\s+OLD\.\2\b|OLD\.(\w+)\s*=\s*(\d+)\s+AND\s+NEW\.\3\s*>\s*\4\b)", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex TriggerWhenGuardRegex();

    [GeneratedRegex(@"::jsonb\b|\bjsonb_build_object\s*\(|\bjsonb_agg\s*\(", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex HotWriteJsonbRegex();

    [GeneratedRegex(@"\b(?:INSERT\s+INTO|UPDATE)\s+bifrost_allocation\.(?:work_result|visit_record)\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex WritesWorkResultOrVisitRecordRegex();

    [GeneratedRegex(@"\b(?:UPDATE|INSERT\s+INTO|DELETE\s+FROM)\s+(bifrost_allocation\.pool(?:_tenant_active)?|bifrost_server\.workflow_pool(?:_tenant)?_pending_count|bifrost_server\.workflow_join_barrier)\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase)]
    private static partial Regex SharedContentionMutationRegex();
}
