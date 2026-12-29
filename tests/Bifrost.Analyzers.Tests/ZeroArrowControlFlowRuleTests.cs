// =============================================================================
// <copyright file="ZeroArrowControlFlowRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The zero-arrow rule (U-21): for each of its five checks, a fixture that fails with the message and the line,
/// and the nearest valid fixture. The fixtures put the construct under test into a small type, and the helpers
/// name the line by a marker text so that a fixture can change without a count of lines.
/// </summary>
public sealed class ZeroArrowControlFlowRuleTests
{
    private const string HotList = """ "lists": { "hotPathProjects": ["Fixture.Product"] } """;

    private static readonly string Plain = AnalyzerHarness.Scope(BfiCatalog.Bfi019, string.Empty);

    private static readonly string Hot = AnalyzerHarness.Scope(BfiCatalog.Bfi019, HotList);

    /// <summary>Each construct that adds a level fails when two levels already hold it, with its own name in the message.</summary>
    /// <param name="snippet">The construct, which the fixture puts inside a <c>lock</c> inside a <c>foreach</c>.</param>
    /// <param name="shape">The name of the construct in the message.</param>
    [Test]
    [Arguments("if (i > 0) { Work(); }", "'if at control-flow depth 3, deepest 3, maximum 2'")]
    [Arguments("if (i > 0) { Work(); } else { this.total++; }", "'if at control-flow depth 3")]
    [Arguments("if (i > 0) { Work(); return 1; }", "'if at control-flow depth 3")]
    [Arguments("for (var k = 0; k < i; k++) { Work(); }", "'for at control-flow depth 3")]
    [Arguments("foreach (var k in xs) { this.total += k; }", "'foreach at control-flow depth 3")]
    [Arguments("while (Ready()) { Work(); }", "'while at control-flow depth 3")]
    [Arguments("do { Work(); } while (Ready());", "'do at control-flow depth 3")]
    [Arguments("switch (i) { case 1: Work(); break; default: break; }", "'switch at control-flow depth 3")]
    [Arguments("try { Work(); } catch (InvalidOperationException) { Work(); } finally { Work(); }", "'try at control-flow depth 3")]
    [Arguments("lock (xs) { Work(); }", "'lock at control-flow depth 3")]
    [Arguments("using (Open()) { Work(); }", "'using block at control-flow depth 3")]
    [Arguments("using (Open()) Work();", "'using block at control-flow depth 3")]
    [Arguments("checked { this.total++; }", "'checked block at control-flow depth 3")]
    [Arguments("unchecked { this.total++; }", "'unchecked block at control-flow depth 3")]
    [Arguments("{ this.total++; }", "'block at control-flow depth 3")]
    [Arguments("Action run = () => Work(); run();", "'lambda at control-flow depth 3")]
    [Arguments("Action run = static () => Work(); run();", "'lambda at control-flow depth 3")]
    [Arguments("Action run = delegate { Work(); }; run();", "'anonymous method at control-flow depth 3")]
    [Arguments("void Local() => this.total++; Local();", "'local function at control-flow depth 3")]
    [Arguments("this.total += xs.Count(x => x > 1);", "'LINQ call Count at control-flow depth 3")]
    [Arguments("this.total += xs.OrderBy(x => x).First();", "'LINQ call OrderBy at control-flow depth 3")]
    [Arguments("this.total += (from x in xs where x > 1 select x).First();", "'query expression at control-flow depth 3")]
    [Arguments("this.total += i > 0 ? 1 : i < 0 ? 2 : 3;", "'nested conditional expression at control-flow depth 3")]
    [Arguments("this.total += i switch { 1 => xs.Count switch { 0 => 1, _ => 2 }, _ => 3 };", "'nested switch expression at control-flow depth 3")]
    public async Task AThirdLevelFailsForEachConstructThatAddsOne(string snippet, string shape)
    {
        var source = AtDepthTwo(snippet);

        await AssertOneAsync(source, snippet, shape);
    }

    /// <summary>The constructs that add no level are valid where a third level would fail.</summary>
    /// <param name="snippet">The construct, which the fixture puts inside a <c>lock</c> inside a <c>foreach</c>.</param>
    [Test]
    [Arguments("if (i > 0) continue;")]
    [Arguments("if (i > 0) { continue; }")]
    [Arguments("if (i > 0) break;")]
    [Arguments("if (i > 0) return 1;")]
    [Arguments("if (i > 0) throw new InvalidOperationException();")]
    [Arguments("if (i > 0) Fail();")]
    [Arguments("if (i > 0) { Fail(); }")]
    [Arguments("if (i > 0) Fail(i > 1 ? 1 : 2);")]
    [Arguments("using var scope = Open();")]
    [Arguments("this.total += i > 0 ? 1 : 2;")]
    [Arguments("this.total += i switch { 1 => 2, _ => 3 };")]
    [Arguments("this.total += xs.Count();")]
    [Arguments("this.total += xs.Count(IsPositive);")]
    [Arguments("static void Local(List<int> ys) { foreach (var y in ys) { if (y > 0) { Work(); } Work(); } } Local(xs);")]
    [Arguments("this.total++;")]
    public async Task AGuardClauseAndTheOtherFreeConstructsAreValidAtTheMaximumDepth(string snippet)
    {
        await AssertCleanAsync(AtDepthTwo(snippet));
    }

    /// <summary>The first construct past the maximum is reported once, and its message carries the deepest level below it.</summary>
    [Test]
    public async Task OnlyTheFirstConstructPastTheMaximumIsReportedWithTheDeepestLevel()
    {
        var source = Subject("""
            public void Run(List<int> xs)
            {
                foreach (var x in xs)
                {
                    if (x > 0)
                    {
                        while (Ready())
                        {
                            for (var k = 0; k < x; k++)
                            {
                                if (k > 1) { Work(); }
                                Work();
                            }
                            Work();
                        }
                        Work();
                    }
                    Work();
                }
            }
            """);

        await AssertOneAsync(source, "while (Ready())", "'while at control-flow depth 3, deepest 5, maximum 2' breaks the zero-arrow line of sight in Subject.Run; use guard clauses, or a private static helper that holds the inner block, instead");
    }

    /// <summary>A lambda and a non-static local function add a level only inside a nested block; a static local function is a root of its own.</summary>
    /// <param name="closure">The declaration of the lambda or local function <c>run</c>.</param>
    /// <param name="nestedFails">Whether the same declaration fails inside an <c>if</c> block.</param>
    [Test]
    [Arguments("Action run = () => { foreach (var x in xs) { if (x > 0) { Work(); } Work(); } };", true)]
    [Arguments("void run() { foreach (var x in xs) { if (x > 0) { Work(); } Work(); } }", true)]
    [Arguments("static void run() { foreach (var x in new[] { 1 }) { if (x > 0) { Work(); } Work(); } }", false)]
    public async Task AClosureAddsALevelOnlyInsideANestedBlock(string closure, bool nestedFails)
    {
        var top = Subject($$"""
            public void Run(List<int> xs)
            {
                {{closure}}
                run();
            }
            """);
        var nested = Subject($$"""
            public void Run(List<int> xs)
            {
                if (xs.Count > 0)
                {
                    {{closure}}
                    run();
                }
                Work();
            }
            """);

        await AssertCleanAsync(top);
        var result = await AnalyzerHarness.RunAsync(nested, Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(nestedFails ? [BfiCatalog.Bfi019] : Array.Empty<string>());
        await Assert.That(result.Diagnostics.Select(Message).Where(message => !message.Contains("'foreach at control-flow depth 3, deepest 4", StringComparison.Ordinal))).IsEmpty();
    }

    /// <summary>A LINQ call that takes a lambda is a level at depth 0, a method of the same name outside <c>System.Linq</c> is not, and a chain of calls is one level.</summary>
    [Test]
    public async Task ALinqCallWithALambdaCountsAsALoopAndAChainCountsOnce()
    {
        const string Body = """
            x =>
                {
                    foreach (var y in ys)
                    {
                        if (y > x) { Work(); }
                        Work();
                    }
                    return true;
                }
            """;
        var linq = Subject($$"""
            public List<int> Pick(List<int> xs, List<int> ys) => xs.Where({{Body}}).ToList();
            """);
        var custom = Subject($$"""
            public List<int> Pick(List<int> xs, List<int> ys) => Filter.Where(xs, {{Body}}).ToList();
            """);
        var chain = Subject("""
            public void Run(List<int> xs)
            {
                foreach (var i in xs)
                {
                    this.total += xs.Where(x => x > i).Select(x => x * 2).Sum(x => x);
                }
            }
            """);
        var nested = Subject("""
            public void Run(List<int> xs)
            {
                foreach (var i in xs)
                {
                    this.total += xs.Count(x => xs.Any(y => y > x + i));
                }
            }
            """);

        await AssertOneAsync(linq, "if (y > x)", "'if at control-flow depth 3");
        await AssertCleanAsync(custom);
        await AssertCleanAsync(chain);
        await AssertOneAsync(nested, "xs.Count(", "'LINQ call Any at control-flow depth 3, deepest 3, maximum 2' breaks the zero-arrow line of sight in Subject.Run; use a loop in a private static helper");
    }

    /// <summary>Passing explicit predicate state cannot make a search cheaper than the equivalent LINQ call.</summary>
    [Test]
    [Arguments("Any")]
    [Arguments("All")]
    [Arguments("First")]
    [Arguments("FirstOrDefault")]
    [Arguments("Single")]
    [Arguments("SingleOrDefault")]
    public async Task StatePassingSearchAddsOneLevel(string method)
    {
        var source = $$"""
            using System;
            using Bifrost.Collections;
            namespace Bifrost.Collections
            {
                internal static class CollectionSearch
                {
                    public static bool {{method}}(this int[] items, int state, Func<int, int, bool> predicate) =>
                        predicate(items[0], state);
                }
            }

            public static class Subject
            {
                public static bool Run(int[] items) => items.{{method}}(1, static (value, state) =>
                {
                    for (int i = 0; i < value; i++)
                    {
                        if (state > i) Console.WriteLine(i);
                        Console.WriteLine(value);
                    }

                    return true;
                });
            }
            """;

        await AssertOneAsync(source, "if (state > i)", "'if at control-flow depth 3");
        await AssertCleanAsync(source.Replace("Bifrost.Collections", "Custom.Collections", StringComparison.Ordinal));
    }

    /// <summary>The first conditional or <c>switch</c> expression is free, and each one nested in it adds a level.</summary>
    [Test]
    public async Task NestedConditionalAndSwitchExpressionsAddOneLevelEach()
    {
        var conditional = Subject("""
            public int Rank(int a) =>
                a > 0 ? 1
                : a < 0 ? 2
                : a == -5 ? 3
                : a == -7 ? 4
                : 5;
            """);
        var twoConditionals = Subject("""
            public int Rank(int a) => a > 0 ? 1 : a < 0 ? 2 : a == -5 ? 3 : 4;
            """);
        var selection = Subject("""
            public int Rank(int a, int b, int c, int d) => a switch
            {
                1 => b switch
                {
                    1 => c switch
                    {
                        1 => d switch { 1 => 1, _ => 2 },
                        _ => 3,
                    },
                    _ => 4,
                },
                _ => 5,
            };
            """);
        var lambdaResets = Subject("""
            public int Rank(List<int> xs, int a)
            {
                foreach (var x in xs)
                {
                    this.total += a > x ? xs.FindIndex(y => y > a ? true : false) : 0;
                }
                return this.total;
            }
            """);

        await AssertOneAsync(conditional, ": a == -7", "'nested conditional expression at control-flow depth 3, deepest 3, maximum 2' breaks the zero-arrow line of sight in Subject.Rank; use a named local or a helper method for the inner expression");
        await AssertCleanAsync(twoConditionals);
        await AssertOneAsync(selection, "1 => d switch", "'nested switch expression at control-flow depth 3");
        await AssertCleanAsync(lambdaResets);
    }

    /// <summary>An <c>else if</c> chain, the parts of a <c>try</c>, the sections of a <c>switch</c> and a stack of <c>using</c> statements are one level each.</summary>
    /// <param name="body">The loop body.</param>
    /// <param name="marker">The text of the line that fails, or an empty text when the body is valid.</param>
    [Test]
    [Arguments("if (i == 1) { Work(); } else if (i == 2) { Work(); } else if (i == 3) { Work(); } else { this.total++; } Work();", "")]
    [Arguments("if (i == 1) { Work(); } else if (i == 2) { Work(); } else {\n if (i == 4) { Work(); }\n Work(); } Work();", "if (i == 4)")]
    [Arguments("try { Work(); } catch (InvalidOperationException) { if (i > 0) throw; Work(); } finally { Work(); }", "")]
    [Arguments("try { Work(); } catch (InvalidOperationException) {\n if (i > 0) { Work(); }\n Work(); }", "if (i > 0)")]
    [Arguments("try { Work(); } finally {\n if (i > 0) { Work(); }\n Work(); }", "if (i > 0)")]
    [Arguments("switch (i) { case 1: { Work(); break; } default: { if (i > 2) break; Work(); break; } }", "")]
    [Arguments("switch (i) { case 1:\n if (i > 0) { Work(); }\n break; }", "if (i > 0)")]
    [Arguments("using (Open()) using (Open()) { Work(); }", "")]
    [Arguments("using (Open()) {\n using (Open()) { Work(); }\n Work(); }", "using (Open()) { Work(); }")]
    public async Task SiblingPartsShareOneLevel(string body, string marker)
    {
        var source = Subject($$"""
            public void Run(List<int> xs)
            {
                foreach (var i in xs)
                {
                    {{body}}
                }
            }
            """);

        if (marker.Length == 0)
        {
            await AssertCleanAsync(source);
            return;
        }

        await AssertOneAsync(source, marker, "at control-flow depth 3");
    }

    /// <summary>Every kind of callable root is measured from depth 0, and the message names the member.</summary>
    /// <param name="member">A member with three nested levels.</param>
    /// <param name="place">The name of the member in the message.</param>
    [Test]
    [Arguments("public Subject(List<int> xs) { foreach (var x in xs) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } }", "in Subject.constructor;")]
    [Arguments("public int Size { get { foreach (var x in new[] { 1 }) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } return 0; } }", "in Subject.Size.get;")]
    [Arguments("public int this[int i] { set { foreach (var x in new[] { 1 }) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } } }", "in Subject.this[].set;")]
    [Arguments("public static Subject operator +(Subject a, Subject b) { foreach (var x in new[] { 1 }) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } return a; }", "in Subject.operator +;")]
    [Arguments("public bool Any => new[] { 1 }.Any(x => new[] { 2 }.Any(y => new[] { 3 }.Any(z => z > y + x)));", "in Subject.Any;")]
    [Arguments("private readonly Action<List<int>> walk = xs => { foreach (var x in xs) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } };", "in Subject.walk;")]
    [Arguments("public void Outer() { static void Inner(List<int> xs) { foreach (var x in xs) { if (x > 0) { while (Ready()) { Work(); } Work(); } Work(); } } Inner([]); }", "in Subject.Outer.Inner;")]
    public async Task EveryCallableRootIsMeasured(string member, string place)
    {
        var result = await AnalyzerHarness.RunAsync(Subject(member), Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi019]);
        await Assert.That(Message(result.Diagnostics[0])).Contains("at control-flow depth 3").And.Contains(place);
    }

    /// <summary>An <c>else</c> after an <c>if</c> body that cannot reach its end fails at the <c>else</c>.</summary>
    /// <param name="statement">The <c>if</c> statement, in a method that returns <see cref="int"/>.</param>
    /// <param name="inLoop">Whether the statement stands in a loop of the method, for <c>continue</c> and <c>break</c>.</param>
    [Test]
    [Arguments("if (x > 0) { return 1; }\n else { Work(); }", false)]
    [Arguments("if (x > 0) return 1;\n else if (x < 0) return 2;", false)]
    [Arguments("if (x > 0) { Work(); continue; }\n else { Work(); }", true)]
    [Arguments("if (x > 0) break;\n else Work();", true)]
    [Arguments("if (x > 0) throw new InvalidOperationException();\n else Work();", false)]
    [Arguments("if (x > 0) { Fail(); }\n else { Work(); }", false)]
    [Arguments("if (x > 0) { lock (this.gate) { return 1; } }\n else { Work(); }", false)]
    [Arguments("if (x > 0) { switch (x) { case 1: return 1; default: return 2; } }\n else { Work(); }", false)]
    [Arguments("if (x > 0) { while (true) { Work(); } }\n else { Work(); }", false)]
    [Arguments("if (x > 0) { try { return 1; } finally { Work(); } }\n else { Work(); }", false)]
    public async Task AnElseAfterABodyThatAlwaysExitsFails(string statement, bool inLoop)
    {
        var source = inLoop ? InLoop(statement) : InMethod(statement);

        await AssertOneAsync(source, " else", "'else after an if body that always exits' breaks the zero-arrow line of sight in Subject.Run; use the else body on the left margin after the if, without else, instead");
    }

    /// <summary>An <c>else</c> after a body that can reach its end is valid.</summary>
    /// <param name="statement">The <c>if</c> statement, in a method that returns <see cref="int"/>.</param>
    [Test]
    [Arguments("if (x > 0) { Work(); } else { this.total++; }")]
    [Arguments("if (x > 0) { if (x > 5) return 1; Work(); } else { Work(); }")]
    [Arguments("if (x > 0) { switch (x) { case 1: return 1; default: break; } } else { Work(); }")]
    [Arguments("if (x > 0) { Ready(); } else { Work(); }")]
    public async Task AnElseAfterABodyThatCanCompleteIsValid(string statement)
    {
        await AssertCleanAsync(InMethod(statement));
    }

    /// <summary>An <c>if</c> whose only statement is another <c>if</c>, both without <c>else</c>, fails once, at the outer one.</summary>
    /// <param name="statement">The outer statement, which is not the last statement of its method.</param>
    /// <param name="marker">The text of the line that fails.</param>
    [Test]
    [Arguments("if (a > 0) { if (a < 9) { Work(); } }", "if (a > 0)")]
    [Arguments("if (a > 0) if (a < 9) Work();", "if (a > 0)")]
    [Arguments("if (a > 0) { if (a < 9) return 1; }", "if (a > 0)")]
    [Arguments("if (a > 5) { Work(); }\n else if (a > 0) { if (a < 3) { Work(); } }", " else if (a > 0)")]
    public async Task AStaircaseIfFails(string statement, string marker)
    {
        var source = Subject($$"""
            public int Run(int a)
            {
                {{statement}}
                Work();
                return this.total;
            }
            """);

        await AssertOneAsync(source, marker, "'staircase if, an if whose only statement is another if,' breaks the zero-arrow line of sight in Subject.Run; use one condition joined with && or a recursive pattern, or sequential guard clauses, instead");
    }

    /// <summary>A staircase at the end of a method is reported as a staircase only, and the joined forms are valid.</summary>
    [Test]
    public async Task AStaircaseAtTheTailIsReportedOnceAndTheJoinedFormsAreValid()
    {
        var tail = Subject("""
            public void Run(int a)
            {
                if (a > 0) { if (a < 9) { Work(); } }
            }
            """);
        var valid = Subject("""
            public int Run(int a, string? text)
            {
                if (a > 0 && a < 9) { Work(); }
                if (text is { Length: > 3 }) { Work(); }
                if (a > 0) { if (a < 9) { Work(); } } else { Work(); }
                if (a > 0) { if (a < 9) { Work(); } else { this.total++; } }
                if (a > 0) { Work(); if (a < 9) { Work(); } }
                Work();
                return this.total;
            }
            """);

        await AssertOneAsync(tail, "if (a > 0)", "'staircase if");
        await AssertCleanAsync(valid);
    }

    /// <summary>An <c>if</c> without <c>else</c> that wraps the end of a callable or of a loop body fails.</summary>
    /// <param name="member">The member.</param>
    /// <param name="shape">The message text that names the body and the place.</param>
    [Test]
    [Arguments("public void Run(int a) { Work();\n if (a > 0) { Work(); this.total++; } }", "'tail-wrapping if with 2 statements at the end of the callable'")]
    [Arguments("public void Run(int a) { Work();\n if (a > 0) { Work(); this.total++; Work(); }\n return; }", "'tail-wrapping if with 3 statements at the end of the callable'")]
    [Arguments("public int Run(int a) { Work();\n if (a > 0) { Work(); this.total++; }\n return 0; }", "with 2 statements at the end of the callable")]
    [Arguments("public int Run(int a) { Work();\n if (a > 0) { Work(); return 1; }\n return -1; }", "with 2 statements at the end of the callable")]
    [Arguments("public bool Run(int a) { Work();\n if (a > 0) { Work(); return true; }\n return false; }", "with 2 statements at the end of the callable")]
    [Arguments("public string? Run(int a) { Work();\n if (a > 0) { Work(); this.total++; }\n return null; }", "with 2 statements at the end of the callable")]
    [Arguments("public Subject? Run(int a) { Work();\n if (a > 0) { Work(); this.total++; }\n return default; }", "with 2 statements at the end of the callable")]
    [Arguments("public IEnumerable<int> Run(int a) { yield return 1;\n if (a > 0) { yield return 2; yield return 3; }\n yield break; }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run(List<int> xs) { foreach (var x in xs) { Work();\n if (x > 0) { Work(); this.total++; } } }", "'tail-wrapping if with 2 statements at the end of the loop body'")]
    [Arguments("public void Run(List<int> xs) { foreach (var x in xs) { Work();\n if (x > 0) { Work(); this.total++; }\n continue; } }", "with 2 statements at the end of the loop body")]
    [Arguments("public void Run() { while (Ready()) {\n if (Ready()) { Work(); continue; } return; } }", "with 2 statements at the end of the loop body")]
    [Arguments("public bool Run() { while (true) {\n if (Ready()) { Work(); return false; } return true; } }", "with 2 statements at the end of the loop body")]
    [Arguments("public int Run() { for (;;) {\n if (Ready()) { Work(); continue; } return default; } }", "with 2 statements at the end of the loop body")]
    [Arguments("public void Run() {\n if (Ready()) { Local(); Work(); } void Local() => this.total++; }", "with 2 statements at the end of the callable")]
    [Arguments("public int Run() {\n if (Ready()) { Local(); return 1; } static void Local() => Work(); return 0; static void Other() { } }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run() { while (Ready()) {\n if (Ready()) { Local(); Work(); } static void Local() => Work(); } }", "with 2 statements at the end of the loop body")]
    [Arguments("public void Run(List<int> xs) { for (var k = 0; k < 3; k++)\n if (k > 0) { Work(); this.total++; } }", "with 2 statements at the end of the loop body")]
    [Arguments("public void Run(List<int> xs) { Work();\n if (xs.Count > 0) { foreach (var x in xs) { this.total += x; } } }", "'tail-wrapping if around a nested foreach at the end of the callable'")]
    [Arguments("public void Run(int a) { Work();\n if (a > 0) { if (a > 5) { Work(); } else { this.total++; } } }", "'tail-wrapping if around a nested if at the end of the callable'")]
    [Arguments("public void Run(int a) { Action run = () => { Work();\n if (a > 0) { Work(); this.total++; } }; run(); Work(); }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run(int a) { void Local() { Work();\n if (a > 0) { Work(); this.total++; } } Local(); Work(); }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run(int a) { lock (this.gate) { Work();\n if (a > 0) { Work(); this.total++; } } }", "with 2 statements at the end of the callable")]
    [Arguments("public int Run(int a) { using (Open()) { Work();\n if (a > 0) { Work(); this.total++; } } return 0; }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run(int a) { try { Work();\n if (a > 0) { Work(); this.total++; } } catch (InvalidOperationException) { Work(); } }", "with 2 statements at the end of the callable")]
    [Arguments("public void Run(int a) { try { Work(); } catch (InvalidOperationException) { Work();\n if (a > 0) { Work(); this.total++; } } }", "with 2 statements at the end of the callable")]
    public async Task ATailWrappingIfFails(string member, string shape)
    {
        var source = Subject(member);

        await AssertOneAsync(source, " if (", shape);
        await AssertOneAsync(source, " if (", "use the inverted condition as a guard clause that exits, with the body on the left margin, instead");
    }

    /// <summary>A single conditional side effect, an <c>if</c> with <c>else</c>, an <c>if</c> before more work, and an <c>if</c> at the end of a body that a guard cannot leave are valid.</summary>
    /// <param name="member">The member.</param>
    [Test]
    [Arguments("public void Run(int a) { Work(); if (a > 0) Work(); }")]
    [Arguments("public void Run(int a) { Work(); if (a > 0) { this.total++; } }")]
    [Arguments("public void Run(int a) { Work(); if (a > 0) return; }")]
    [Arguments("public void Run(int a) { Work(); if (a > 0) { Work(); this.total++; } Work(); }")]
    [Arguments("public int Run(int a) { Work(); if (a > 0) { Work(); this.total++; } return this.total; }")]
    [Arguments("public void Run(int a) { Work(); if (a > 0) { Work(); this.total++; } else { Work(); } }")]
    [Arguments("public void Run(int a) { try { Work(); } finally { if (a > 0) { Work(); this.total++; } } }")]
    [Arguments("public void Run(int a) { switch (a) { case 1: if (a > 0) { Work(); this.total++; } break; } }")]
    [Arguments("public void Run(int a) { if (a > 0) { Work(); if (a > 5) { Work(); this.total++; } } else { Work(); } }")]
    [Arguments("public void Run(List<int> xs) { foreach (var x in xs) { Work(); if (x > 0) Work(); } }")]
    [Arguments("public void Run(List<int> xs) { foreach (var x in xs) { if (x > 0) continue; Work(); this.total++; } }")]
    [Arguments("public int Run() { while (true) { if (Ready()) { Work(); this.total++; } return this.total; } }")]
    [Arguments("public int Run() { while (true) { if (!Ready()) return 0; Work(); } }")]
    [Arguments("public void Run() { if (Ready()) { Local(); Work(); } static void Local() => Work(); Work(); }")]
    [Arguments("public void Run() { if (Ready()) Local(); static void Local() => Work(); }")]
    [Arguments("public void Run() { static void Local() => Work(); return; }")]
    public async Task AnIfThatDoesNotWrapTheTailIsValid(string member)
    {
        await AssertCleanAsync(Subject(member));
    }

    /// <summary>In a hot-path project a closure that captures a local, a parameter or a range variable fails, with the name of the first one.</summary>
    /// <param name="member">The member.</param>
    /// <param name="marker">The text of the line that fails.</param>
    /// <param name="shape">The message text that names the closure and the variable.</param>
    [Test]
    [Arguments("public Func<int, bool> Above(int limit) =>\n x => x > limit;", " x => x > limit", "'lambda that captures 'limit' on a hot path'")]
    [Arguments("public Action Counter() { var seen = 0;\n return () => seen++; }", " return () => seen++", "'lambda that captures 'seen' on a hot path'")]
    [Arguments("public Func<int> Fixed(int limit) =>\n delegate { return limit; };", " delegate {", "'lambda that captures 'limit' on a hot path'")]
    [Arguments("public int Shift(int offset) {\n int Add(int x) => x + offset;\n return Add(1); }", " int Add(int x)", "'local function Add that captures 'offset' on a hot path'")]
    [Arguments("public List<int> Pick(List<int> xs, int limit) => (from x in xs\n where x > limit\n select x).ToList();", " where x > limit", "'query clause that captures 'limit' on a hot path'")]
    [Arguments("public Func<int, Func<int, int>> Curry() => x =>\n y => x + y;", " y => x + y", "'lambda that captures 'x' on a hot path'")]
    public async Task ACapturingClosureFailsInAHotPathProject(string member, string marker, string shape)
    {
        var source = Subject(member);

        await AssertOneAsync(source, marker, shape, Hot);
        await AssertOneAsync(source, marker, "use a static lambda with an explicit state argument, or a synchronous private static helper that takes its inputs as parameters, instead", Hot);
        await AssertCleanAsync(source);
    }

    /// <summary>A closure that captures nothing, only <c>this</c>, a constant or a primary constructor parameter is valid in a hot-path project.</summary>
    /// <param name="member">The member.</param>
    [Test]
    [Arguments("public Func<int, bool> Positive() => static x => x > 0;")]
    [Arguments("public Func<int, bool> Positive() => x => x > 0;")]
    [Arguments("public Func<int, bool> AboveTotal() => x => x > this.total;")]
    [Arguments("public Func<string> Name(int value) => () => nameof(value);")]
    [Arguments("public Func<int, bool> Doubled() => x => { var twice = x * 2; return twice > 0; };")]
    [Arguments("public Func<int, bool> Above() { const int Limit = 3; return x => x > Limit; }")]
    [Arguments("public int Twice(int a) { static int Double(int x) => x * 2; return Double(a); }")]
    [Arguments("public int Twice(int a) { int Double(int x) => x * 2; return Double(a); }")]
    [Arguments("public List<int> Pick(List<int> xs) => (from x in xs where x > 0 select x * 2).ToList();")]
    public async Task AClosureWithoutACapturedVariableIsValidInAHotPathProject(string member)
    {
        await AssertCleanAsync(Subject(member), Hot);
    }

    [Test]
    [Arguments("public Func<int> Read = () => limit;")]
    [Arguments("public Func<int> Read { get; } = () => limit;")]
    public async Task APrimaryConstructorCaptureInAnInitializerFails(string initializer)
    {
        var source = "using System; public class Counter(int limit) { " + initializer + " }";
        await AssertOneAsync(source, "() => limit", "lambda that captures 'limit' on a hot path", Hot);
    }

    /// <summary>A primary constructor parameter read in an instance method is already instance state.</summary>
    [Test]
    public async Task APrimaryConstructorParameterIsNotACapturedLocal()
    {
        const string Source = """
            using System;
            namespace Fixture;
            public class Above(int limit)
            {
                public Func<int, bool> Test() => x => x > limit;
            }
            public class Base(Func<int, bool> test)
            {
                public Func<int, bool> Kept { get; } = test;
            }
            public sealed class Derived(int limit) : Base(
                x => x > limit);
            """;

        var result = await AnalyzerHarness.RunAsync(Source, Hot);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi019]);
        await Assert.That(Line(result.Diagnostics[0])).IsEqualTo(LineOf(Source, " x => x > limit);"));
        await Assert.That(Message(result.Diagnostics[0])).Contains("in Derived;");
    }

    /// <summary>The rule has no owner: an owner in the scope is a configuration error and exempts nothing.</summary>
    [Test]
    public async Task AnOwnerIsAConfigurationErrorAndExemptsNothing()
    {
        var source = AtDepthTwo("if (i > 0) { Work(); }");
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi019, """ "owners": ["Fixture.Subject"] """);

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi019, BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics.Select(Message)).Contains(message => message.Contains("takes no owners", StringComparison.Ordinal));
    }

    /// <summary>The hot-path list may name only projects of the rule, so the closure guard cannot be on where the rule is off.</summary>
    [Test]
    public async Task AHotPathProjectOutsideTheProjectsIsAConfigurationError()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi019, """ "lists": { "hotPathProjects": ["Fixture.Product", "Fixture.Other"] } """);

        var result = await AnalyzerHarness.RunAsync(Subject("public Func<int, bool> Positive() => static x => x > 0;"), scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Message(result.Diagnostics[0])).Contains("list 'hotPathProjects' names 'Fixture.Other', which is not one of its projects");
    }

    /// <summary>A source suppression of the rule is itself reported, so no file can turn the rule off.</summary>
    [Test]
    public async Task APragmaThatDisablesTheRuleIsReported()
    {
        var source = Subject($$"""
            #pragma warning disable {{BfiCatalog.Bfi019}}
            public void Run(int a)
            {
                if (a > 0) { if (a < 9) { Work(); } }
            }
            #pragma warning restore {{BfiCatalog.Bfi019}}
            """);

        var result = await AnalyzerHarness.RunAsync(source, Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var reported = result.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        await Assert.That(reported.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi019]);
        var guard = reported.Single(diagnostic => diagnostic.Id == BfiCatalog.Bfi000);
        await Assert.That(Message(guard)).Contains("disables " + BfiCatalog.Bfi019 + " with #pragma");
    }

    /// <summary>Generated source is not authored: the same text fails in a source file and is not checked under <c>obj/</c>.</summary>
    [Test]
    public async Task ATreeUnderObjIsNotChecked()
    {
        var source = AtDepthTwo("if (i > 0) { Work(); }");

        var authored = await AnalyzerHarness.RunAsync(source, Plain);
        var generated = await AnalyzerHarness.RunAsync(source, Plain, sourcePath: "src/Fixture.Product/obj/Debug/net10.0/Generated.g.cs");

        await Assert.That(authored.Ids).IsEquivalentTo([BfiCatalog.Bfi019]);
        await Assert.That(generated.CompilerErrors).IsEmpty();
        await Assert.That(generated.Ids).IsEmpty();
    }

    /// <summary>
    /// The plan cites <c>LocalPool.MoveAllTo</c> (P10): a word loop and a bit loop inside a <c>try</c>, with the
    /// stripe dispatch inside them. The fixture is that method before the refactor, trimmed to its control flow. The
    /// rule reports both bit loops, and the split into static helpers that the refactor made is valid.
    /// </summary>
    [Test]
    public async Task TheBitLoopOfTheLocalPoolWouldHaveFailedAndItsFlattenedFormIsValid()
    {
        var before = Pool("""
            internal void MoveAllTo(List<Attempt> target)
            {
                int remaining = this.Count;
                if (remaining <= 0)
                {
                    return;
                }

                if (remaining == 1 || this.stripeBuckets is null)
                {
                    var words = this.occupied;
                    for (int w = 0; w < words.Length; w++)
                    {
                        ulong word = words[w];
                        while (word != 0) /* fast path */
                        {
                            int bit = BitOperations.TrailingZeroCount(word);
                            this.MoveStripeTo((w << 6) + bit, target);
                            word &= word - 1;
                        }
                    }

                    return;
                }

                var rented = System.Buffers.ArrayPool<Attempt>.Shared.Rent(remaining);
                try
                {
                    int gathered = 0;
                    object? commonDep = null;
                    bool uniform = true;
                    var words = this.occupied;
                    var buckets = this.stripeBuckets;
                    for (int w = 0; w < words.Length; w++)
                    {
                        ulong word = words[w];
                        if (word == 0) continue;
                        words[w] = 0;
                        while (word != 0) /* gather path */
                        {
                            int stripe = (w << 6) + BitOperations.TrailingZeroCount(word);
                            word &= word - 1;
                            var existing = buckets[stripe];
                            buckets[stripe] = null;
                            if (existing is Attempt single)
                            {
                                if (gathered == 0) commonDep = single.Dependency;
                                else if (!ReferenceEquals(single.Dependency, commonDep)) uniform = false;
                                rented[gathered++] = single;
                            }
                            else if (existing is Bucket bucket)
                            {
                                for (int i = 0; i < bucket.Count; i++)
                                {
                                    var item = bucket.Items[i];
                                    if (gathered == 0) commonDep = item.Dependency;
                                    else if (!ReferenceEquals(item.Dependency, commonDep)) uniform = false;
                                    rented[gathered++] = item;
                                }
                            }
                        }
                    }

                    this.Count -= gathered;
                    target.AddRange(new ArraySegment<Attempt>(rented, 0, uniform ? gathered : 0));
                }
                finally
                {
                    System.Buffers.ArrayPool<Attempt>.Shared.Return(rented, clearArray: true);
                }
            }
            """);
        var after = Pool("""
            internal void MoveAllTo(List<Attempt> target)
            {
                int remaining = this.Count;
                if (remaining <= 0)
                {
                    return;
                }

                var rented = new Attempt[remaining];
                int gathered = 0;
                var words = this.occupied;
                for (int w = 0; w < words.Length; w++)
                {
                    gathered = GatherWord(words, this.stripeBuckets, w, rented, gathered);
                }

                this.Count -= gathered;
                target.AddRange(new ArraySegment<Attempt>(rented, 0, gathered));
            }

            private static int GatherWord(ulong[] words, object?[]? buckets, int w, Attempt[] rented, int gathered)
            {
                ulong word = words[w];
                words[w] = 0;
                while (word != 0)
                {
                    int stripe = (w << 6) + BitOperations.TrailingZeroCount(word);
                    word &= word - 1;
                    gathered = GatherStripe(buckets, stripe, rented, gathered);
                }

                return gathered;
            }

            private static int GatherStripe(object?[]? buckets, int stripe, Attempt[] rented, int gathered)
            {
                if (buckets?[stripe] is not Bucket bucket)
                {
                    return gathered;
                }

                buckets[stripe] = null;
                for (int i = 0; i < bucket.Count; i++)
                {
                    rented[gathered++] = bucket.Items[i];
                }

                return gathered;
            }
            """);

        var result = await AnalyzerHarness.RunAsync(before, Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Diagnostics.Select(diagnostic => (Line(diagnostic), Message(diagnostic)[..Message(diagnostic).IndexOf(" breaks", StringComparison.Ordinal)])))
            .IsEquivalentTo(
            [
                (LineOf(before, "/* fast path */"), "'while at control-flow depth 3, deepest 3, maximum 2'"),
                (LineOf(before, "/* gather path */"), "'while at control-flow depth 3, deepest 6, maximum 2'"),
            ]);
        await AssertCleanAsync(after);
    }

    /// <summary>The analyzer reads every declared project once. RepositoryEnrollmentInventoryTests checks the list against the three rings.</summary>
    [Test]
    public async Task TheRepositoryScopeActivatesTheRuleForTheThreeRings()
    {
        var text = RepositoryScope.Text;
        var problems = Configuration.ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);
        using var document = JsonDocument.Parse(text);
        var declared = document.RootElement.GetProperty("rules").GetProperty(BfiCatalog.Bfi019).GetProperty("projects")
            .EnumerateArray()
            .Select(project => project.GetString() ?? throw new InvalidOperationException("Missing project name."));

        await Assert.That(problems).IsEmpty();
        var rule = (scope ?? throw new InvalidOperationException("The repository scope file did not parse.")).Rules[BfiCatalog.Bfi019];
        await Assert.That(rule.Projects).IsEquivalentTo(declared);
        await Assert.That(rule.Projects.Distinct(StringComparer.Ordinal).Count()).IsEqualTo(rule.Projects.Length);
        await Assert.That(rule.Projects).Contains("Bifrost").And.Contains("Bifrost.Analyzers.Tests").And.Contains("bifrost-recovery");
        await Assert.That(rule.Projects).Contains("CachePolicyBenchmarks");
        await Assert.That(rule.Owners).IsEmpty();
        await Assert.That(rule.List(ZeroArrowControlFlowRule.HotPathProjects)).IsEquivalentTo(["Bifrost", "Bifrost.Durable", "Bifrost.Server"]);
    }

    private static string Message(Microsoft.CodeAnalysis.Diagnostic diagnostic) => diagnostic.GetMessage(CultureInfo.InvariantCulture);

    private static int Line(Microsoft.CodeAnalysis.Diagnostic diagnostic) => diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1;

    /// <summary>Finds the line, from 1, of the first place where a marker text stands in a source.</summary>
    private static int LineOf(string source, string marker)
    {
        var index = source.IndexOf(marker, StringComparison.Ordinal);
        return index < 0
            ? throw new InvalidOperationException("The fixture does not hold the marker '" + marker + "'.")
            : source.AsSpan(0, index + marker.Length - marker.TrimStart().Length).Count('\n') + 1;
    }

    /// <summary>Builds the fixture type around some members. Its helpers are valid under the rule.</summary>
    private static string Subject(string members) => $$"""
        using System;
        using System.Collections.Generic;
        using System.Diagnostics.CodeAnalysis;
        using System.Linq;
        namespace Fixture;
        public static class Filter
        {
            public static IEnumerable<int> Where(IEnumerable<int> source, Func<int, bool> keep) =>
                source.ToList().FindAll(new Predicate<int>(keep));
        }
        public sealed partial class Subject
        {
            private readonly object gate = new();
            private int total;
            {{members}}
            private static IDisposable Open() => new System.IO.MemoryStream();
            private static void Work() { }
            private static bool Ready() => false;
            private static bool IsPositive(int value) => value > 0;
            [DoesNotReturn]
            private static void Fail(int code = 0) => throw new InvalidOperationException(code.ToString());
        }
        """;

    /// <summary>Puts a snippet at depth 2: inside a <c>lock</c> inside a <c>foreach</c>, followed by more work so that it is not a tail.</summary>
    private static string AtDepthTwo(string snippet) => Subject($$"""
        public int Run(List<int> xs)
        {
            foreach (var i in xs)
            {
                lock (this.gate)
                {
                    {{snippet}}
                    Work();
                }
            }
            return 0;
        }
        """);

    /// <summary>Puts a statement into a loop of a method that returns <see cref="int"/>, followed by more work.</summary>
    private static string InLoop(string statement) => Subject($$"""
        public int Run(List<int> xs)
        {
            foreach (var x in xs)
            {
                {{statement}}
                Work();
            }
            return 0;
        }
        """);

    /// <summary>Puts a statement into a method that returns <see cref="int"/>, followed by more work.</summary>
    private static string InMethod(string statement) => Subject($$"""
        public int Run(int x)
        {
            {{statement}}
            Work();
            return 0;
        }
        """);

    /// <summary>Builds the trimmed pool type of the real-world fixture around one or more members.</summary>
    private static string Pool(string members) => $$"""
        using System;
        using System.Collections.Generic;
        using System.Numerics;
        namespace Fixture;
        internal sealed class Attempt { public object? Dependency; }
        internal sealed class Bucket { public Attempt[] Items = []; public int Count; }
        internal sealed class Pool
        {
            private readonly ulong[] occupied = new ulong[4];
            private object?[]? stripeBuckets;
            internal int Count;
            {{members}}
            private void MoveStripeTo(int stripe, List<Attempt> target) => this.Count -= stripe - stripe + target.Count - target.Count;
        }
        """;

    private static async Task AssertOneAsync(string source, string marker, string fragment, string? scope = null)
    {
        var result = await AnalyzerHarness.RunAsync(source, scope ?? Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi019]);
        await Assert.That(Message(result.Diagnostics[0])).Contains(fragment);
        await Assert.That(Line(result.Diagnostics[0])).IsEqualTo(LineOf(source, marker));
    }

    private static async Task AssertCleanAsync(string source, string? scope = null)
    {
        var result = await AnalyzerHarness.RunAsync(source, scope ?? Plain);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Diagnostics.Select(Message)).IsEmpty();
    }
}
