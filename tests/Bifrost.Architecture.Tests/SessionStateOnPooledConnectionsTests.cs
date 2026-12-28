// =============================================================================
// <copyright file="SessionStateOnPooledConnectionsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Guards the <c>NoResetOnClose = true</c> assumption on Bifrost PostgreSQL data sources by banning
/// session-scoped PostgreSQL state on pooled connections across <c>src/</c>: session <c>SET</c> /
/// <c>set_config(..., false)</c>, <c>LISTEN</c> outside <c>PostgresWakeNotifier</c>, temporary tables,
/// and session-scoped advisory locks.
/// </summary>
public sealed class SessionStateOnPooledConnectionsTests
{
    private const string PeerMailboxPath = "src/Bifrost.Durable/Workflow/Effects/DurablePeerMailbox.cs";

    private const string WakeNotifierPath = "src/Bifrost.Durable/Allocation/PostgresWakeNotifier.cs";

    private const string RelaxedCollapsePath = "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs";

    private static readonly Regex ListenStatement = new(
        @"(?:^|[;\r\n])\s*LISTEN\s+[A-Za-z_][A-Za-z0-9_]*\b",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    private static readonly Regex TempTableStatement = new(
        @"\bCREATE\s+(?:(?:LOCAL|GLOBAL)\s+)?TEMP(?:ORARY)?\s+TABLE\b|\bINTO\s+(?:(?:LOCAL|GLOBAL)\s+)?TEMP(?:ORARY)?\s+(?:TABLE\s+)?[A-Za-z_]",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    private static readonly Regex SessionAdvisoryLock = new(
        @"\bpg_(?:try_)?advisory_lock(?:_shared)?\s*\(",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    private static readonly Regex SessionSetConfig = new(
        @"\bset_config\s*\(\s*(?<name>'[^']*'|\$[0-9]+|[A-Za-z_][A-Za-z0-9_.]*)\s*,(?:[^()]|\((?<depth>)|\)(?<-depth>))*?(?(depth)(?!)),\s*false\s*\)",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    private static readonly Regex SessionSetCommand = new(
        @"(?:^|;)\s*(?:SET|set)\s+(?:(?:SESSION|session)\s+)?(?!LOCAL\b|local\b|TRANSACTION\b|transaction\b|CONSTRAINTS\b|constraints\b)(?<guc>[a-z_][a-z0-9_.]*)\s*(?:=\s*\S|(?:TO|to)\s+(?:'|DEFAULT\b|default\b|ON\b|on\b|OFF\b|off\b|TRUE\b|true\b|FALSE\b|false\b|[0-9]|[a-z_][a-z0-9_]*\s*(?:;|,|\r|\n|$)))",
        RegexOptions.CultureInvariant);

    /// <summary>
    /// Verifies that no C# SQL literal in <c>src/</c> mutates session-scoped PostgreSQL state on pooled connections,
    /// except <c>PostgresWakeNotifier</c>'s dedicated listener, the transaction-ID-tagged <c>bifrost.turn_lock_high</c>,
    /// and the pool-tagged <c>bifrost.relaxed_collapse</c> that each shard session clears when it opens and closes.
    /// The set_config rule balances nested parentheses, but a string literal with an unbalanced parenthesis hides a match.
    /// </summary>
    [Test]
    public async Task PooledPostgresConnectionsNeverMutateSessionScopedState()
    {
        var files = RepoTree.Files("src", "*.cs");
        await Assert.That(files).IsNotEmpty();

        var violations = new List<Hit>();
        int dedicatedPeerLocks = 0;
        int seenAllowedListen = 0;
        int seenAllowedTurnLockHigh = 0;
        int seenAllowedRelaxedCollapse = 0;

        foreach (string file in files)
        {
            ProcessFile(violations, ref dedicatedPeerLocks, ref seenAllowedListen, ref seenAllowedTurnLockHigh, ref seenAllowedRelaxedCollapse, file);
        }

        await Assert.That(dedicatedPeerLocks).IsEqualTo(1)
            .Because("only the peer mailbox may take this lock and PeerOwnsOneConnection verifies it rejects pooled sources");
        await Assert.That(seenAllowedListen).IsGreaterThan(0)
            .Because("the scan must locate PostgresWakeNotifier's LISTEN literal so the rule cannot silently go blind");
        await Assert.That(seenAllowedTurnLockHigh).IsGreaterThan(0)
            .Because("the scan must locate bifrost.turn_lock_high in Allocator migrations so set_config(..., false) coverage is proven");
        await Assert.That(seenAllowedRelaxedCollapse).IsEqualTo(1)
            .Because("the scan must see the pool-tagged bifrost.relaxed_collapse setting through its nested parentheses");
        await Assert.That(violations).IsEmpty()
            .Because($"NoResetOnClose=true requires zero session-scoped state on pooled connections:\n{RepoTree.Format(violations)}");

        static void ProcessFile(
            List<Hit> violations,
            ref int dedicatedPeerLocks,
            ref int seenAllowedListen,
            ref int seenAllowedTurnLockHigh,
            ref int seenAllowedRelaxedCollapse,
            string file)
        {
            string relative = RepoTree.Relative(file);
            string source = File.ReadAllText(file);
            if (!source.Contains("LISTEN", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("TEMP", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("advisory_lock", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("set_config", StringComparison.OrdinalIgnoreCase)
                && !source.Contains("SET ", StringComparison.OrdinalIgnoreCase))
            {
                return;
            }

            foreach (var (text, line) in ExtractStringLiterals(source))
            {
                if (ListenStatement.IsMatch(text))
                {
                    CheckListen(violations, ref seenAllowedListen, relative, text, line);
                }

                if (TempTableStatement.IsMatch(text))
                {
                    violations.Add(new Hit(relative, line, "Temporary table on pooled connection: " + TrimSingleLine(text)));
                }

                bool advisoryLock = SessionAdvisoryLock.IsMatch(text);
                if (advisoryLock && IsDedicatedPeerLock(relative, source, text))
                {
                    dedicatedPeerLocks++;
                    continue;
                }

                if (advisoryLock)
                {
                    violations.Add(new Hit(relative, line, "Session-scoped advisory lock (use pg_advisory_xact_lock): " + TrimSingleLine(text)));
                }

                foreach (Match match in SessionSetConfig.Matches(text))
                {
                    CheckSetConfig(violations, ref seenAllowedTurnLockHigh, ref seenAllowedRelaxedCollapse, relative, line, match);
                }

                foreach (Match match in SessionSetCommand.Matches(text))
                {
                    CheckSetCommand(violations, relative, text, line, match);
                }
            }

            static bool IsDedicatedPeerLock(string relative, string source, string text) =>
                string.Equals(relative, PeerMailboxPath, StringComparison.Ordinal)
                    && text.Trim() == "SELECT pg_try_advisory_lock(hashtextextended($1, 721035)) FROM bifrost_effects.provider_authority WHERE id=$2"
                    && source.Contains("if (settings.Pooling || settings.Multiplexing || settings.NoResetOnClose)", StringComparison.Ordinal);

            static void CheckSetCommand(List<Hit> violations, string relative, string text, int line, Match match)
            {
                if (!IsFunctionHeaderGucAttachment(text, match.Index))
                {
                    violations.Add(new Hit(relative, line, "Session SET command (use SET LOCAL): " + TrimSingleLine(match.Value)));
                }
            }

            static void CheckSetConfig(
                List<Hit> violations,
                ref int seenAllowedTurnLockHigh,
                ref int seenAllowedRelaxedCollapse,
                string relative,
                int line,
                Match match)
            {
                string settingName = match.Groups["name"].Value;
                if (string.Equals(settingName, "'bifrost.turn_lock_high'", StringComparison.Ordinal))
                {
                    seenAllowedTurnLockHigh++;
                }
                else if (string.Equals(settingName, "'bifrost.relaxed_collapse'", StringComparison.Ordinal) &&
                    string.Equals(relative, RelaxedCollapsePath, StringComparison.Ordinal))
                {
                    seenAllowedRelaxedCollapse++;
                }
                else
                {
                    violations.Add(new Hit(relative, line, $"Session set_config({settingName}, ..., false): " + TrimSingleLine(match.Value)));
                }
            }

            static void CheckListen(List<Hit> violations, ref int seenAllowedListen, string relative, string text, int line)
            {
                if (string.Equals(relative, WakeNotifierPath, StringComparison.Ordinal))
                {
                    seenAllowedListen++;
                }
                else
                {
                    violations.Add(new Hit(relative, line, "LISTEN outside PostgresWakeNotifier: " + TrimSingleLine(text)));
                }
            }
        }
    }

    private static IEnumerable<(string Text, int Line)> ExtractStringLiterals(string source)
    {
        int i = 0;
        int line = 1;
        while (i < source.Length)
        {
            char c = source[i];
            char next = i + 1 < source.Length ? source[i + 1] : '\0';
            if (c == '\n')
            {
                line++;
                i++;
            }
            else if (c == '/' && next == '/')
            {
                int end = source.IndexOf('\n', i + 2);
                i = end < 0 ? source.Length : end;
            }
            else if (c == '/' && next == '*')
            {
                int close = source.IndexOf("*/", i + 2, StringComparison.Ordinal);
                int end = close < 0 ? source.Length : close + 2;
                line += CountNewlines(source, i, end);
                i = end;
            }
            else if (c == '"' && next == '"' && i + 2 < source.Length && source[i + 2] == '"')
            {
                int quotes = 0;
                ApplyExtractStringLiterals(source, i, ref quotes);

                string fence = new('"', quotes);
                int close = source.IndexOf(fence, i + quotes, StringComparison.Ordinal);
                int contentEnd = close < 0 ? source.Length : close;
                int literalEnd = close < 0 ? source.Length : close + quotes;
                int startLine = line;
                yield return (source.Substring(i + quotes, contentEnd - (i + quotes)), startLine);
                line += CountNewlines(source, i, literalEnd);
                i = literalEnd;
            }
            else if (c == '@' && next == '"')
            {
                int startLine = line;
                int cursor = i + 2;
                UpdateCursor(source, ref cursor);

                string content = source.Substring(i + 2, cursor - (i + 2)).Replace("\"\"", "\"", StringComparison.Ordinal);
                yield return (content, startLine);
                int literalEnd = Math.Min(source.Length, cursor + 1);
                line += CountNewlines(source, i, literalEnd);
                i = literalEnd;
            }
            else if (c == '"')
            {
                int startLine = line;
                int cursor = i + 1;
                HandleUpdateCursor(source, ref cursor);

                yield return (source.Substring(i + 1, Math.Max(0, Math.Min(cursor, source.Length) - (i + 1))), startLine);
                int literalEnd = Math.Min(source.Length, cursor + 1);
                line += CountNewlines(source, i, literalEnd);
                i = literalEnd;
            }
            else if (c == '\'')
            {
                ProcessSource(source, ref i, ref line);
            }
            else
            {
                i++;
            }
        }

        static void ProcessSource(string source, ref int i, ref int line)
        {
            int cursor = i + 1;
            if (cursor < source.Length && source[cursor] == '\\')
            {
                cursor++;
            }

            int close = source.IndexOf('\'', Math.Min(cursor + 1, source.Length));
            int end = close < 0 || close - i > 12 ? i + 1 : close + 1;
            line += CountNewlines(source, i, end);
            i = end;
        }

        static void UpdateCursor(string source, ref int cursor)
        {
            while (cursor < source.Length)
            {
                if (source[cursor] != '"')
                {
                    cursor++;
                    continue;
                }

                if (cursor + 1 == source.Length || source[cursor + 1] != '"')
                {
                    break;
                }

                cursor += 2;
            }
        }

        static void HandleUpdateCursor(string source, ref int cursor)
        {
            while (cursor < source.Length)
            {
                if (source[cursor] == '\\')
                {
                    cursor += 2;
                    continue;
                }

                if (source[cursor] == '"' || source[cursor] == '\n')
                {
                    break;
                }

                cursor++;
            }
        }

        static void ApplyExtractStringLiterals(string source, int i, ref int quotes)
        {
            while (i + quotes < source.Length && source[i + quotes] == '"')
            {
                quotes++;
            }
        }
    }

    private static int CountNewlines(string source, int start, int end)
    {
        int count = 0;
        for (int idx = start; idx < end && idx < source.Length; idx++)
        {
            if (source[idx] == '\n')
            {
                count++;
            }
        }

        return count;
    }

    private static bool IsFunctionHeaderGucAttachment(string sql, int setIndex)
    {
        int stmtStart = sql.LastIndexOf(';', Math.Max(0, setIndex - 1));
        string prefix = sql.Substring(stmtStart + 1, setIndex - (stmtStart + 1));
        return prefix.Contains("ALTER FUNCTION", StringComparison.OrdinalIgnoreCase)
            || prefix.Contains("CREATE FUNCTION", StringComparison.OrdinalIgnoreCase)
            || prefix.Contains("CREATE OR REPLACE FUNCTION", StringComparison.OrdinalIgnoreCase);
    }

    private static string TrimSingleLine(string value)
    {
        string collapsed = Regex.Replace(value.Trim(), @"\s+", " ");
        return collapsed.Length <= 120 ? collapsed : collapsed[..120] + "...";
    }
}
