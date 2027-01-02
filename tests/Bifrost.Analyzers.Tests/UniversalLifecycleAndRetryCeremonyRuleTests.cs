// =============================================================================
// <copyright file="UniversalLifecycleAndRetryCeremonyRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>U-21 ownership, teardown and retry controls with real disposable interfaces and marker attributes.</summary>
public sealed class UniversalLifecycleAndRetryCeremonyRuleTests
{
    private const string Prelude = """
        using System;
        using System.IO;
        using System.Net.Http;
        using System.Threading;
        using System.Threading.Tasks;
        using Bifrost.Conventions;

        namespace Fixture;

        public sealed class Lease : IDisposable, IAsyncDisposable
        {
            public void Dispose() { }
            public ValueTask DisposeAsync() => default;
            public static Lease Open() => new();
            public static ValueTask<Lease> OpenAsync() => new(new Lease());
        }

        """;

    private const string TokenTypes = """
        [MustScopeResource]
        public sealed class Token : IDisposable
        {
            public static Token Open() => new();
            public static explicit operator int(Token token) => 1;
            public static implicit operator long(Token token) => 1;
            public static implicit operator Holder(Token token) => new(token);
            public void Dispose() { }
        }

        public sealed class Holder(Token token) : IDisposable
        {
            public void Dispose() => token.Dispose();
        }

        public sealed class Box(long number)
        {
            public long Number => number;
        }

        """;

    [Test]
    [Arguments("var lease = new Lease();")]
    [Arguments("Lease lease = new();")]
    [Arguments("_ = Lease.Open();")]
    [Arguments("Lease.Open();")]
    [Arguments("var lease = Lease.Open();")]
    [Arguments("var lease = await Lease.OpenAsync();")]
    [Arguments("var lease = await Lease.OpenAsync().ConfigureAwait(true);")]
    [Arguments("object lease = Lease.Open();")]
    [Arguments("var lease = DateTime.UtcNow.Day > 1 ? Lease.Open() : null;")]
    [Arguments("var lease = DateTime.UtcNow.Day switch { 1 => Lease.Open(), _ => null };")]
    [Arguments("Lease? lease = null; lease ??= Lease.Open();")]
    [Arguments("_ = (new MemoryStream()).Length;")]
    [Arguments("var lease = Factory();")]
    [Arguments("var lease = new T();")]
    public async Task AResourceNeedsAnOwnerAtTheAcquisition(string acquisition)
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, $$"""
            public sealed class Service
            {
                internal static IAsyncDisposable Factory() => Lease.Open();

                internal async Task Attempt<T>() where T : IDisposable, new()
                {
                    {{acquisition}}
                    await Task.Yield();
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
        await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("using var");
    }

    /// <summary>Even a nullable grant obtained by the owner must retire at the end of its dispatch scope.</summary>
    [Test]
    public async Task AStepDispatchTokenCannotEscapeItsAcquiringScope()
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, """
            [ResourcePrimitive]
            [MustScopeResource]
            public sealed class StepDispatchToken : IDisposable
            {
                public void Dispose() { }
            }

            public sealed class PoolGrantRegistry
            {
                public StepDispatchToken? TryActivate() => null;
            }

            public sealed class Consumer
            {
                public void Bad(PoolGrantRegistry registry)
                {
                    var token = registry.TryActivate();
                }

                public void Good(PoolGrantRegistry registry)
                {
                    using var token = registry.TryActivate();
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
        await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("using var");
    }

    /// <summary>An HTTP client borrows its request, so the acquisition still needs an owner.</summary>
    [Test]
    [Arguments("using var response = await client.SendAsync(new HttpRequestMessage(HttpMethod.Get, \"/\"), token);")]
    [Arguments("using var response = client.Send(new HttpRequestMessage(HttpMethod.Get, \"/\"), token);")]
    [Arguments("using var response = await invoker.SendAsync(new HttpRequestMessage(HttpMethod.Get, \"/\"), token);")]
    public async Task AnHttpSendDoesNotOwnItsRequest(string statement)
    {
        var result = await CheckArgumentAsync(statement);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    /// <summary>
    /// A constructor, a factory and another method take ownership of their argument. The receiver of an extension
    /// method is an argument like any other: the rule accepts it, and does not check whether the callee disposes it.
    /// </summary>
    [Test]
    [Arguments("Lease.Open().Touch();")]
    [Arguments("LeaseExtensions.Touch(Lease.Open());")]
    [Arguments("using var scope = Lease.Open().Wrap();")]
    [Arguments("using var holder = new Holder(Lease.Open());")]
    [Arguments("using var holder = Holder.Create(Lease.Open());")]
    [Arguments("holders.Add(Lease.Open());")]
    [Arguments("holders.Adopt(Lease.Open());")]
    [Arguments("using var lease = Lease.Open(); lease.Touch();")]
    [Arguments("await using var scope = Lease.Open().ConfigureAwait(true);")]
    [Arguments("await using (Lease.Open().ConfigureAwait(true)) { }")]
    [Arguments("using var request = new HttpRequestMessage(HttpMethod.Get, \"/\"); using var response = await client.SendAsync(request, token);")]
    public async Task AnOwningCallTakesItsArgument(string statement)
    {
        var result = await CheckArgumentAsync(statement);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    private static Task<FixtureResult> CheckArgumentAsync(string statement) =>
        CheckAsync(BfiCatalog.Bfi011, $$"""
            public sealed class Holder(Lease lease) : IDisposable
            {
                public static Holder Create(Lease lease) => new(lease);
                public void Dispose() => lease.Dispose();
            }

            public static class LeaseExtensions
            {
                public static void Touch(this Lease lease) { }
                public static Holder Wrap(this Lease lease) => new(lease);
                public static void Adopt(this System.Collections.Generic.List<Lease> leases, Lease lease) => leases.Add(lease);
            }

            public sealed class Service
            {
                internal async Task Attempt(
                    HttpClient client,
                    HttpMessageInvoker invoker,
                    System.Collections.Generic.List<Lease> holders,
                    CancellationToken token)
                {
                    {{statement}}
                    await Task.Yield();
                }
            }
            """);

    [Test]
    [Arguments("TryAcquire(out _);")]
    [Arguments("TryAcquire(out Permit _);")]
    [Arguments("if (TryEnter(out var held)) { Work(); }")]
    [Arguments("TryAcquire(out var held); _ = held.Granted;")]
    [Arguments("TryAcquire(out var held); held = default; Take(held);")]
    [Arguments("if (TryAcquire(out var held)) { held = default; } Take(held);")]
    [Arguments("if (!TryAcquire(out var held)) { Take(held); return; } Work();")]
    [Arguments("TryAcquire(out var held); TryAcquire(out held); Take(held);")]
    [Arguments("TryAcquire(out var held); void Uncalled() => held.Dispose();")]
    [Arguments("TryGetValue(out _);")]
    [Arguments("TryRent(out var resource);")]
    [Arguments("TryOpen(out _);")]
    public async Task AcquiredOutputsCannotBeDiscardedOrLeftWithoutAnOwner(string statement)
    {
        var result = await CheckOutputAsync(statement);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
        var location = result.Diagnostics[0].Location;
        await Assert.That(location.SourceTree?.GetText().ToString(location.SourceSpan) ?? string.Empty).StartsWith("out ");
    }

    [Test]
    [Arguments("if (!TryAcquire(out var held)) return; using var owner = held;")]
    [Arguments("if (!TryAcquire(out var held)) { held = default; return; } using var owner = held;")]
    [Arguments("if (TryAcquire(out var held)) { Take(held); } else { held = default; }")]
    [Arguments("if (TryAcquire(out var held)) { using (held) Work(); }")]
    [Arguments("if (TryEnter(out var held)) Take(held);")]
    [Arguments("Permit held; if (TryAcquire(out held)) held.Dispose();")]
    [Arguments("if (TryAcquire(out var held)) this.permit = held;")]
    [Arguments("TryAcquire(out this.permit);")]
    [Arguments("while (TryEnter(out var held)) { Take(held); }")]
    [Arguments("if (!TryAcquire(out var held)) return; while (true) { Take(held); if (!TryAcquire(out held)) break; }")]
    [Arguments("if (!TryAcquire(out var held)) return; while (true) { Take(held); if (Ready() || !TryAcquire(out held)) { break; } }")]
    [Arguments("if (TryRent(out var resource)) { using var owner = resource; Work(); }")]
    [Arguments("var cache = new System.Collections.Generic.Dictionary<int, Permit>(); cache.TryGetValue(0, out _);")]
    [Arguments("TryAcquire(42, out _);")]
    public async Task OutputOwnershipAllowsScopesHandoffsAndBorrowedLookups(string statement)
    {
        var result = await CheckOutputAsync(statement);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    private static Task<FixtureResult> CheckOutputAsync(string statement) =>
        CheckAsync(BfiCatalog.Bfi011, $$"""
            [MustScopeResource]
            public readonly struct Permit : IDisposable
            {
                public bool Granted => true;
                public void Dispose() { }
            }

            public sealed class Worker : IDisposable
            {
                private Permit permit;
                public void Dispose() => this.permit.Dispose();
                private static void Work() { }
                private static bool Ready() => false;
                private static void Take(Permit owned) => owned.Dispose();
                private static bool TryAcquire(out Permit held) { held = new Permit(); return true; }
                private static bool TryEnter(out Permit other) => TryAcquire(out other);
                private static bool TryGetValue(out Permit held) => TryAcquire(out held);
                private static bool TryRent(out Lease resource) { resource = Lease.Open(); return true; }
                private static bool TryOpen(out IDisposable resource) { resource = Lease.Open(); return true; }
                private static bool TryAcquire(int number, out int value) { value = number; return true; }
                private static Permit Open() => TryAcquire(out var held) ? held : default;
                public void Run()
                {
                    {{statement}}
                }
            }
            """);

    [Test]
    public async Task ADisposableOwnerMayHoldResourcesAndAUsingOrTransferCanCrossAnAwait()
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, """
            public sealed class Service : IAsyncDisposable
            {
                private readonly Lease first = new();
                private readonly Lease second;
                private Lease? lazy;

                public Service() => this.second = Lease.Open();

                internal static async Task RunAsync(bool test)
                {
                    using var lease = Lease.Open();
                    await using var scoped = await Lease.OpenAsync().ConfigureAwait(true);
                    using (Lease.Open()) { }
                    await using (var another = await Lease.OpenAsync()) { }
                    using var optional = test ? Lease.Open() : null;
                    using var chosen = test switch { true => new Lease(), _ => null };
                    Take(Lease.Open());
                    var work = Task.WhenAll(Task.CompletedTask);
                    await work;
                }

                internal Lease Get() => this.lazy ??= Lease.Open();
                internal static Lease Transfer() => new();
                internal static async ValueTask<Lease> ReturnAsync() => await Lease.OpenAsync();
                private static void Take(IDisposable owned) => owned.Dispose();

                public async ValueTask DisposeAsync()
                {
                    if (this.lazy is not null) await this.lazy.DisposeAsync();
                    await this.second.DisposeAsync();
                    await this.first.DisposeAsync();
                }
            }
            """);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    [Arguments("return (1, lease);")]
    [Arguments("return open ? (1, lease) : (2, lease);")]
    [Arguments("return open ? (1, lease) : eager ? (2, lease) : (3, lease);")]
    [Arguments("return open switch { true => (1, lease), _ => (2, lease) };")]
    [Arguments("if (open) { return (1, lease); } return (2, lease);")]
    [Arguments("if (open) { if (eager) return (1, lease); else return (2, lease); } return (3, lease);")]
    public async Task TupleAndConditionalReturnsHandOffTheAcquiredResource(string transfer)
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, $$"""
            public static class Factory
            {
                public static async Task<(int, Lease?)> OpenAsync(bool open, bool eager)
                {
                    var lease = await Lease.OpenAsync();
                    {{transfer}}
                }
            }
            """);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    [Arguments("return open ? (1, lease) : (2, null);")]
    [Arguments("return open switch { true => (1, lease), _ => (2, null) };")]
    [Arguments("if (open) return (1, lease); return (2, null);")]
    [Arguments("if (open) return (1, null); return (2, lease);")]
    [Arguments("return (Count(lease), null);")]
    public async Task TransferRequiresTheSameResourceOnEveryReturnPath(string transfer)
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, $$"""
            public static class Factory
            {
                private static int Count(Lease borrowed) => 1;
                public static (int, Lease?) Open(bool open)
                {
                    var lease = Lease.Open();
                    {{transfer}}
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    /// <summary>An exchange returns the only reference to the removed owner. The location of an atomic store takes nothing.</summary>
    [Test]
    [Arguments("Interlocked.Exchange(ref this.lease, null);")]
    [Arguments("_ = Interlocked.Exchange(ref this.lease, null);")]
    [Arguments("var next = Token.Open(); Interlocked.Exchange(ref this.lease, next);")]
    [Arguments("Token? taken = Token.Open(); Volatile.Write(ref taken, null);")]
    public async Task AnExchangeCannotDiscardTheRemovedOwner(string statement)
    {
        var result = await CheckTokenAsync(statement);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("Interlocked.Exchange(ref this.lease, null)?.Dispose();")]
    [Arguments("if (Interlocked.Exchange(ref this.lease, null) is { } removed) { removed.Dispose(); }")]
    [Arguments("using var removed = Interlocked.Exchange(ref this.lease, null);")]
    [Arguments("Interlocked.Exchange(ref this.lease, Token.Open())?.Dispose();")]
    [Arguments("var next = Token.Open(); Volatile.Write(ref this.lease, next);")]
    [Arguments("Interlocked.CompareExchange(ref this.lease, null, Volatile.Read(ref this.lease));")]
    public async Task AnAtomicOperationMayHandOffOrObserveAnOwner(string statement)
    {
        var result = await CheckTokenAsync(statement);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    /// <summary>A scalar that a user-defined operator computes does not own the resource.</summary>
    [Test]
    [Arguments("int", "var number = (int)Token.Open(); return number;")]
    [Arguments("int?", "var number = (int?)(int)Token.Open(); return number;")]
    [Arguments("int", "var token = Token.Open(); return (int)token;")]
    [Arguments("long", "var token = Token.Open(); return token;")]
    [Arguments("int", "return (int)Token.Open();")]
    [Arguments("Box", "var token = Token.Open(); return new Box(token);")]
    public async Task AUserDefinedConversionToAScalarIsNotATransfer(string type, string body)
    {
        var result = await CheckTokenFactoryAsync(type, body);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("Token", "var token = (Token)(object)Token.Open(); return token;")]
    [Arguments("IDisposable", "var token = Token.Open(); return token;")]
    [Arguments("Holder", "Holder holder = Token.Open(); return holder;")]
    [Arguments("Holder", "var token = Token.Open(); return token;")]
    [Arguments("Holder", "return Token.Open();")]
    public async Task ABuiltInCastOrAWrappingOperatorKeepsTheOwner(string type, string body)
    {
        var result = await CheckTokenFactoryAsync(type, body);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    /// <summary>A return of the same local does not return the resource that a write replaced.</summary>
    [Test]
    [Arguments("var token = Token.Open(); token = default; return token;")]
    [Arguments("var token = Token.Open(); if (Ready()) { token = null; } return token;")]
    [Arguments("var token = Token.Open(); Reset(out token); return token;")]
    [Arguments("var token = Token.Open(); if (token is not null) { token = null; } return token;")]
    [Arguments("var token = Token.Open(); if (token is null) { Ready(); } else { token = null; } return token;")]
    [Arguments("var token = Token.Open(); (token, _) = (null, 1); return token;")]
    [Arguments("Token? token; { token = Token.Open(); token = null; } return token;")]
    [Arguments("var token = Token.Open(); if (Ready()) { token.Dispose(); return null; } token = null; return token;")]
    public async Task APrimitiveCannotReplaceTheResourceBeforeItsTransfer(string body)
    {
        var result = await CheckTokenFactoryAsync("Token?", body);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("var token = Token.Open(); Ready(); return token;")]
    [Arguments("var token = Token.Open(); token ??= null; return token;")]
    [Arguments("Token? token = Ready() ? Token.Open() : null; if (token is null) { token = Token.Open(); } else { Ready(); } return token;")]
    [Arguments("Token? token = Ready() ? Token.Open() : null; if (token == null) { token = Token.Open(); } return token;")]
    [Arguments("var token = Token.Open(); token = Wrap(token); return token;")]
    [Arguments("var token = Token.Open(); token.Dispose(); token = null; return token;")]
    [Arguments("Token? token; if (Ready()) { token = Token.Open(); } else { token = Token.Open(); } return token;")]
    public async Task APrimitiveMayInitializeTheResourceBeforeItsTransfer(string body)
    {
        var result = await CheckTokenFactoryAsync("Token?", body);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    /// <summary>A transfer in a try body needs a release on each exceptional exit.</summary>
    [Test]
    [Arguments("try { return Wrap(token); } catch { throw; }")]
    [Arguments("try { return Wrap(token); } catch (InvalidOperationException) { token.Dispose(); throw; }")]
    [Arguments("try { return Wrap(token); } catch (Exception) when (Ready()) { token.Dispose(); throw; }")]
    [Arguments("try { return Wrap(token); } catch (InvalidOperationException) { throw; } catch { token.Dispose(); throw; }")]
    [Arguments("try { Ready(); return token; } finally { Ready(); }")]
    public async Task APrimitiveReleasesTheResourceWhenTheTransferFails(string attempt)
    {
        var result = await CheckTokenFactoryAsync("Token?", "var token = Token.Open(); " + attempt);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("try { return Wrap(token); } catch { token.Dispose(); throw; }")]
    [Arguments("try { return Wrap(token); } catch (Exception) { token?.Dispose(); throw; }")]
    [Arguments("try { return Wrap(token); } catch (InvalidOperationException) { token.Dispose(); return null; } catch { Release(token); throw; }")]
    [Arguments("var kept = false; try { kept = Ready(); return Wrap(token); } finally { if (!kept) { token.Dispose(); } }")]
    public async Task APrimitiveMayTransferUnderACleanupOnFailureBoundary(string attempt)
    {
        var result = await CheckTokenFactoryAsync("Token?", "var token = Token.Open(); " + attempt);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    private static Task<FixtureResult> CheckTokenAsync(string statement) =>
        CheckAsync(BfiCatalog.Bfi011, TokenTypes + $$"""
            public sealed class Service : IDisposable
            {
                private Token? lease;
                public void Dispose() => this.lease?.Dispose();
                public void Run()
                {
                    {{statement}}
                }
            }
            """);

    private static Task<FixtureResult> CheckTokenFactoryAsync(string type, string body) =>
        CheckAsync(BfiCatalog.Bfi011, TokenTypes + $$"""
            [ResourcePrimitive]
            public static class Factory
            {
                private static bool Ready() => DateTime.UtcNow.Day > 1;
                private static void Reset(out Token? token) => token = null;
                private static void Release(Token token) => token.Dispose();
                private static Token Wrap(Token token) => token;
                public static {{type}} Create()
                {
                    {{body}}
                }
            }
            """);

    [Test]
    public async Task AFieldAloneDoesNotMakeAnOwner()
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, """
            public sealed class Store
            {
                private readonly Lease first = Lease.Open();
                private readonly Lease second;
                public Store() => this.second = new Lease();
            }

            public sealed class Global : IDisposable
            {
                private static readonly Lease Shared = new();
                public void Dispose() { }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011]);
    }

    [Test]
    public async Task AServiceOrTransactionAccessorBorrowsOnlyFromItsCaller()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            using System;
            using Microsoft.Extensions.DependencyInjection;
            public sealed class Client
            {
                public static void Run(IServiceProvider provider, Npgsql.NpgsqlTransaction tx)
                {
                    var borrowed = FromServices(provider);
                    var other = FromTransaction(tx);
                    var leaked = NewConnection(tx);
                    var unsafeFallback = Fallback(tx);
                }

                private static IDisposable FromServices(IServiceProvider provider) =>
                    provider.GetRequiredKeyedService<IDisposable>("shared");

                private static IDisposable FromTransaction(Npgsql.NpgsqlTransaction tx)
                {
                    ArgumentNullException.ThrowIfNull(tx);
                    return tx.Connection ?? throw new InvalidOperationException();
                }

                private static IDisposable NewConnection(Npgsql.NpgsqlTransaction tx) => new System.IO.MemoryStream();
                private static IDisposable Fallback(Npgsql.NpgsqlTransaction tx) =>
                    tx.Connection ?? new System.IO.MemoryStream();
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty),
            others: [("src/Fixture.Product/Borrowed.cs", """
                namespace Npgsql
                {
                    public sealed class NpgsqlTransaction
                    {
                        public System.IDisposable? Connection => null;
                    }
                }

                namespace Microsoft.Extensions.DependencyInjection
                {
                    public static class ServiceProviderKeyedServiceExtensions
                    {
                        public static T GetRequiredKeyedService<T>(this System.IServiceProvider provider, object key) =>
                            (T)provider.GetService(typeof(T))!;
                    }
                }
                """)]);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011, BfiCatalog.Bfi011]);
    }

    [Test]
    public async Task OnlyTheBclLookupWithoutAFallbackBorrowsFromTheReadOnlyDictionary()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            using System.Collections.Generic;
            using System.IO;

            public static class Reader
            {
                public static void Read(IReadOnlyDictionary<int, MemoryStream> entries, MemoryStream fallback)
                {
                    var borrowed = entries.GetValueOrDefault(1);
                    var alsoBorrowed = CollectionExtensions.GetValueOrDefault(entries, 2);
                    var unknown = entries.GetValueOrDefault(3, fallback);
                    var other = Other.CollectionExtensions.GetValueOrDefault(entries, 4);
                }
            }

            namespace Other
            {
                public static class CollectionExtensions
                {
                    public static TValue GetValueOrDefault<TKey, TValue>(this IReadOnlyDictionary<TKey, TValue> map, TKey key)
                        where TValue : new() => new TValue();
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        var reported = result.Diagnostics.Select(diagnostic => diagnostic.Location.SourceTree?.GetText()
            .ToString(diagnostic.Location.SourceSpan) ?? string.Empty).ToList();
        await Assert.That(reported).IsEquivalentTo(
            ["entries.GetValueOrDefault(3, fallback)", "Other.CollectionExtensions.GetValueOrDefault(entries, 4)"]);
    }

    [Test]
    public async Task ASourceExtensionWithTheExactBclNameCannotImpersonateADictionaryRead()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            namespace System.Collections.Generic;
            public static class CollectionExtensions
            {
                public static TValue GetValueOrDefault<TKey, TValue>(this IReadOnlyDictionary<TKey, TValue> map, TKey key)
                    where TValue : new() => new TValue();
            }

            public static class Reader
            {
                public static void Read(IReadOnlyDictionary<int, System.IO.MemoryStream> entries)
                {
                    var leaked = CollectionExtensions.GetValueOrDefault(entries, 1);
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    public async Task AFluentBuilderMayBorrowTheOriginalOptionsButCannotHideAnAcquisition()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            namespace Wolverine;
            public sealed class WolverineOptions : System.IDisposable
            {
                public void Dispose() { }
            }

            public static class RuntimeCompilationExtensions
            {
                public static WolverineOptions UseRuntimeCompilation(this WolverineOptions options) => options;
            }

            public static class Registrations
            {
                public static WolverineOptions Configure(this WolverineOptions options)
                {
                    System.ArgumentNullException.ThrowIfNull(options);
                    return options;
                }

                public static WolverineOptions Chain(this WolverineOptions options) => options.Configure();

                public static WolverineOptions ReturnOther(this WolverineOptions options, WolverineOptions other) => other;

                public static WolverineOptions Shadow(this WolverineOptions options, WolverineOptions other) =>
                    ReturnOriginal(other: options, options: other);

                public static WolverineOptions ReturnOriginal(this WolverineOptions options, WolverineOptions other) => options;

                public static WolverineOptions Replace(this WolverineOptions options)
                {
                    options = new WolverineOptions();
                    return options;
                }

                public static WolverineOptions Either(this WolverineOptions options, bool replace)
                {
                    if (replace) return new WolverineOptions();
                    return options;
                }

                public static void Call(WolverineOptions options)
                {
                    options.Configure();
                    options.Chain().UseRuntimeCompilation();
                    using var owned = new WolverineOptions().Chain();
                    new WolverineOptions().UseRuntimeCompilation();
                    options.Replace();
                    options.Either(true);
                    options.ReturnOther(options);
                    options.Shadow(options);
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        var reported = result.Diagnostics.Select(diagnostic => diagnostic.Location.SourceTree?.GetText()
            .ToString(diagnostic.Location.SourceSpan) ?? string.Empty).ToList();
        await Assert.That(reported).IsEquivalentTo(
            ["new WolverineOptions()", "new WolverineOptions()", "options.Replace()", "options.Either(true)",
                "options.ReturnOther(options)", "options.Shadow(options)"]);
    }

    [Test]
    public async Task OnlyTheQuartzSchedulerFactoryReturnsAContainerOwnedScheduler()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            using System.Threading;
            using System.Threading.Tasks;
            namespace Quartz;
            public interface IScheduler : System.IAsyncDisposable { }
            public interface ISchedulerFactory
            {
                ValueTask<IScheduler> GetScheduler(CancellationToken token);
                ValueTask<IScheduler?> LookupScheduler(string name, CancellationToken token);
            }
            public interface IOtherFactory
            {
                ValueTask<IScheduler> GetScheduler(CancellationToken token);
            }

            public static class Client
            {
                public static async Task StartAsync(ISchedulerFactory host, IOtherFactory other, CancellationToken token)
                {
                    var shared = await host.GetScheduler(token);
                    var byName = await host.LookupScheduler("job", token).ConfigureAwait(true);
                    var leaked = await other.GetScheduler(token);
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
        var location = result.Diagnostics[0].Location;
        await Assert.That(location.SourceTree?.GetText().ToString(location.SourceSpan)).IsEqualTo("await other.GetScheduler(token)");
    }

    [Test]
    public async Task BatchSlotsMustBelongToTheDisposableOwner()
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, """
            public sealed class Batch : IAsyncDisposable
            {
                private readonly Lease[] slots = new Lease[2];
                private static readonly Lease[] Unowned = new Lease[1];
                public async Task OpenAsync(Lease[] borrowed)
                {
                    this.slots[0] = await Lease.OpenAsync();
                    this.slots[1] = new Lease();
                    Unowned[0] = Lease.Open();
                    borrowed[0] = Lease.Open();
                    var local = new Lease[1];
                    local[0] = Lease.Open();
                }

                public async ValueTask DisposeAsync()
                {
                    foreach (var slot in this.slots)
                    {
                        if (slot is not null) await slot.DisposeAsync();
                    }
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("Bifrost.Generators.Conventions")]
    [Arguments("Bifrost.Schema.Conventions")]
    [Arguments("Bifrost.Contracts.Conventions")]
    public async Task LinkedMarkersRequireAScopeWithoutAnInterface(string markerNamespace)
    {
        var result = await AnalyzerHarness.RunAsync(
            $$"""
            namespace {{markerNamespace}};
            public sealed class MustScopeResourceAttribute : System.Attribute { }
            [MustScopeResource]
            public readonly ref struct Handle
            {
                public void Dispose() { }
                public static Handle Open() => default;
                public static void Run()
                {
                    var leaked = Open();
                    using var valid = Open();
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("Bifrost.Generators.Conventions")]
    [Arguments("Bifrost.Schema.Conventions")]
    [Arguments("Bifrost.Contracts.Conventions")]
    public async Task OnlyTheLinkedResourcePrimitiveMayOwnTeardown(string markerNamespace)
    {
        var result = await AnalyzerHarness.RunAsync(
            $$"""
            namespace {{markerNamespace}};
            public sealed class ResourcePrimitiveAttribute : System.Attribute { }
            [ResourcePrimitive]
            public readonly struct Scope
            {
                public static void Run(System.IDisposable item)
                {
                    try { System.GC.KeepAlive(item); }
                    finally { item.Dispose(); }
                }
            }

            public static class Application
            {
                public static void Run(System.IDisposable item)
                {
                    try { System.GC.KeepAlive(item); }
                    finally { item.Dispose(); }
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi026, string.Empty));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
    }

    [Test]
    public async Task AMarkedTypeStillRequiresAScopeWithoutAnInterface()
    {
        var result = await CheckAsync(BfiCatalog.Bfi011, """
            [MustScopeResource]
            public readonly ref struct Handle
            {
                public void Dispose() { }
                public static Handle Open() => default;
                public static void Run()
                {
                    var leaked = Open();
                    using var valid = Open();
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    [Arguments("lease.Dispose();")]
    [Arguments("await lease.DisposeAsync();")]
    [Arguments("gate.Release();")]
    [Arguments("if (lease is not null) lease.Dispose();")]
    [Arguments("this.Current.Value = false;")]
    [Arguments("this.Closing -= lease.Dispose;")]
    [Arguments("Interlocked.Exchange(ref this.running, 0);")]
    [Arguments("cleanup();")]
    public async Task InlineTeardownRequiresAPrimitive(string teardown)
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, $$"""
            public sealed class Store
            {
                private readonly AsyncLocal<bool> Current = new();
                private event Action? Closing;
                private int running;
                internal async Task Run(Lease lease, SemaphoreSlim gate, Action cleanup)
                {
                    try { await Task.Yield(); }
                    finally { {{teardown}} }
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
        await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("ResourcePrimitive");
    }

    [Test]
    [Arguments("Console.WriteLine(\"finished\");")]
    [Arguments("await Task.Yield();")]
    public async Task ObservationInFinallyIsNotARelease(string observation)
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, $$"""
            public static class Probe
            {
                public static async Task RunAsync()
                {
                    try { await Task.Yield(); }
                    finally { {{observation}} }
                }
            }
            """);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    public async Task TeardownBelongsInAResourcePrimitiveOrDisposal()
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, """
            [ResourcePrimitive]
            internal readonly struct Scope
            {
                public void Release(Lease lease)
                {
                    try { Run(); }
                    finally { lease.Dispose(); }
                }

                private static void Run() { }
            }

            public sealed class Service : IDisposable, IAsyncDisposable
            {
                private readonly Lease lease = new();
                private readonly Lease nested = new();
                void IDisposable.Dispose()
                {
                    try { this.lease.Dispose(); }
                    finally { this.nested.Dispose(); }
                }

                public async ValueTask DisposeAsync()
                {
                    try { await this.lease.DisposeAsync(); }
                    finally { await this.nested.DisposeAsync(); }
                }

                public int Observe()
                {
                    var count = 0;
                    try { return count; }
                    finally { count++; }
                }
            }
            """);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    [Arguments("while (true) { try { Attempt(); } catch { continue; } }")]
    [Arguments("while (true) { try { Attempt(); return; } catch { } }")]
    [Arguments("while (true) { Again: try { Attempt(); return; } catch { goto Again; } }")]
    [Arguments("while (true) { try { Attempt(); return; } catch { goto Retry; } Retry: continue; }")]
    [Arguments("while (true) { try { Attempt(); return; } catch { } if (allow) break; }")]
    [Arguments("for (int n = 0; n < 3; n++) { try { Attempt(); break; } catch (TimeoutException) { } }")]
    [Arguments("do { try { Attempt(); return; } catch (Exception) { } } while (!token.IsCancellationRequested);")]
    [Arguments("while (true) { try { Attempt(); } catch (Exception) { await Task.Delay(1, token); } }")]
    [Arguments("while (true) { try { Attempt(); return; } catch (Exception e) when (policy.ShouldRetry(e) || allow) { } }")]
    [Arguments("while (true) { try { if (allow) return; } catch (Exception) { } await Task.Delay(1, token); }")]
    [Arguments("for (int n = 0; n < 3; n++) { try { if (allow) break; } catch (Exception) { Attempt(); } if (n == 2) break; await Task.Delay(1, token); }")]
    [Arguments("do { try { if (allow) return; } catch (Exception) { } await DelayReconnectAsync(); } while (!token.IsCancellationRequested);")]
    [Arguments("while (await TryDelayNextAsync()) { try { if (allow) return; } catch (Exception) { } }")]
    [Arguments("bool done = false; while (!done) { try { Attempt(); done = true; } catch (Exception) { } }")]
    [Arguments("bool pending = true; do { try { Attempt(); pending = false; } catch (Exception) { Attempt(); } } while (pending && !token.IsCancellationRequested);")]
    [Arguments("bool done = false; for (int n = 0; n < 3 && !done; n++) { try { Attempt(); done = true; } catch (Exception) { } }")]
    [Arguments("while (!this.stopped) { try { Attempt(); this.stopped = true; } catch (Exception) { } }")]
    [Arguments("while (!this.Done) { try { Attempt(); this.Done = true; } catch (Exception) { } }")]
    [Arguments("bool done = false; while (!done) { try { Attempt(out done); } catch (Exception) { } }")]
    [Arguments("bool done = false; while (!done) { try { Update(ref done); } catch (Exception) { } }")]
    [Arguments("bool done = false; int count = 0; while (!done) { try { (done, count) = (true, count + 1); } catch (Exception) { } }")]
    [Arguments("bool done = false; int count = 0; while (!done) { try { (count, (this.stopped, done)) = (1, (false, true)); } catch (Exception) { } }")]
    public async Task UngatedCatchThatRunsTheAttemptAgainFails(string loop)
    {
        var result = await RetryAsync(loop);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
        await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("RetryPolicy");
    }

    [Test]
    [Arguments("while (true) { try { Attempt(); } catch { throw; } }")]
    [Arguments("while (true) { try { Attempt(); return; } catch { } break; }")]
    [Arguments("while (true) { if (allow) { try { Attempt(); return; } catch { } } return; }")]
    [Arguments("do { try { Attempt(); return; } catch { continue; } } while (false);")]
    [Arguments("while (true) { try { Attempt(); } catch { goto Failed; } } Failed: return;")]
    [Arguments("while (true) { try { Attempt(); return; } catch { goto Failed; } Failed: break; }")]
    [Arguments("while (true) { try { Attempt(); } catch { return; } }")]
    [Arguments("while (true) { try { Attempt(); } catch { break; } }")]
    [Arguments("while (true) { try { Attempt(); return; } catch (Exception e) when (allow && policy.ShouldRetry(e)) { } }")]
    [Arguments("while (true) { void Local() { try { Attempt(); } catch { } } Local(); }")]
    [Arguments("foreach (var n in new[] { 1, 2 }) { try { Attempt(); } catch { continue; } }")]
    [Arguments("while (true) { try { if (allow) return; } catch (Exception e) when (policy.ShouldRetry(e)) { } await Task.Delay(1, token); }")]
    [Arguments("bool done = false; while (!done) { try { Attempt(); done = true; } catch (Exception e) when (policy.ShouldRetry(e)) { } }")]
    [Arguments("while (!token.IsCancellationRequested) { try { Attempt(); } catch (Exception) { Attempt(); } await Task.Delay(1, token); }")]
    [Arguments("while (!token.IsCancellationRequested) { try { if (allow) return; Attempt(); } catch (Exception) { Attempt(); } await Task.Yield(); }")]
    [Arguments("for (int n = 0; n < 3; n++) { try { Attempt(); allow = n > 1; } catch (Exception) { } }")]
    [Arguments("while (!token.IsCancellationRequested) { try { if (allow) return; await Task.Delay(1, token); } catch (Exception) { Attempt(); } }")]
    [Arguments("bool done = false; while (!done) { try { Action finish = () => done = true; finish(); } catch (Exception) { } }")]
    [Arguments("for (int n = 0; n < 3; n++) { try { Attempt(); } catch (Exception) { BackoffFailedItem(n); } }")]
    [Arguments("while (!this.Done) { try { Read(this.Done); } catch (Exception) { } }")]
    [Arguments("while (!this.Done) { try { Attempt(out allow); (allow, _) = (this.Done, 1); } catch (Exception) { } }")]
    [Arguments("while (true) { try { if (allow) return; } catch (Exception) { return; } await Task.Delay(1, token); }")]
    public async Task TerminalCatchesIsolatedItemsAndCanonicalFiltersAreAllowed(string loop)
    {
        var result = await RetryAsync(loop);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    public async Task PolicyDriversMayOwnRetryWithoutGrantingTheirCallersTheSamePermission()
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, """
            [RetryPolicy]
            public readonly struct Policy
            {
                public void Run()
                {
                    while (true) { try { return; } catch { continue; } }
                }
            }

            public static class Worker
            {
                internal static void Retry(Policy policy)
                {
                    while (true) { try { policy.Run(); return; } catch { continue; } }
                }
            }
            """);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
        await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("Worker.Retry");
    }

    [Test]
    public async Task AMethodCannotCarryTheMarkerAndIsReportedWhenItTries()
    {
        var result = await AnalyzerHarness.RunAsync(
            Prelude + """
            public static class Worker
            {
                [RetryPolicy]
                public static void Run()
                {
                    while (true) { try { return; } catch { continue; } }
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi026, string.Empty),
            markers: true);

        await Assert.That(result.CompilerErrors.Count(static error => error.ToString()!.Contains("CS0592", StringComparison.Ordinal))).IsEqualTo(1);
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
    }

    [Test]
    public async Task ADeclaredDriverMayLogAFaultAndBackOffAfterTheAttempt()
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, """
            [RetryPolicy]
            public readonly struct Driver
            {
                public async Task Run(Func<Task<bool>> attempt, Action<Exception> log, CancellationToken token)
                {
                    while (true)
                    {
                        try { if (await attempt()) return; }
                        catch (Exception error) { log(error); }
                        await Task.Delay(1, token);
                    }
                }
            }
            """);

        await Assert.That(result.Diagnostics).IsEmpty();
    }

    [Test]
    public async Task ALookalikeAttributeOrConfigurationOwnerCannotGrantPermission()
    {
        var result = await CheckAsync(BfiCatalog.Bfi026, """
            public sealed class ResourcePrimitiveAttribute : Attribute { }
            [ResourcePrimitive]
            public static class Fake
            {
                internal static void Try(Lease lease)
                {
                    try { } finally { lease.Dispose(); }
                }
            }
            """);
        var configured = await AnalyzerHarness.RunAsync(
            "namespace Fixture; public class Fake { }",
            AnalyzerHarness.Scope(BfiCatalog.Bfi026, "\"owners\":[\"Fixture.Fake\"]"));

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi026]);
        await Assert.That(configured.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    private static Task<FixtureResult> RetryAsync(string loop) =>
        CheckAsync(BfiCatalog.Bfi026, $$"""
            [RetryPolicy]
            public readonly struct Policy
            {
                public bool ShouldRetry(Exception error) => false;
            }

            public sealed class Worker
            {
                private bool stopped;

                private bool Done { get; set; }

                private static void Attempt() { }

                private static void Attempt(out bool done) => done = true;

                private static void Update(ref bool done) => done = true;

                private static void Read(bool done) { }

                private static void BackoffFailedItem(int item) { }

                private static Task DelayReconnectAsync() => Task.CompletedTask;

                private static Task<bool> TryDelayNextAsync() => Task.FromResult(true);

                public async Task Run(bool allow, Policy policy, CancellationToken token)
                {
                    {{loop}}
                }
            }
            """);

    private static async Task<FixtureResult> CheckAsync(string id, string source)
    {
        var result = await AnalyzerHarness.RunAsync(
            Prelude + source,
            AnalyzerHarness.Scope(id, string.Empty),
            markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty().Because(source);
        return result;
    }
}
