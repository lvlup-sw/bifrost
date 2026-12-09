using Bifrost.Primitives;

namespace Bifrost.Tests.Primitives;

public sealed class ResultEqualityTests
{
    private static readonly Error Missing = Error.Create("missing", "The value is missing.");

    [Test]
    public async Task SuccessesWithEqualValuesAreEqual()
    {
        var left = Result<int>.Success(7);
        var right = Result<int>.Success(7);

        await Assert.That(left == right).IsTrue();
        await Assert.That(left != right).IsFalse();
        await Assert.That(left.Equals(right)).IsTrue();
        await Assert.That(left.Equals((object)right)).IsTrue();
        await Assert.That(left.GetHashCode()).IsEqualTo(right.GetHashCode());
    }

    [Test]
    public async Task SuccessesWithDifferentValuesDiffer()
    {
        var left = Result<int>.Success(7);
        var right = Result<int>.Success(8);

        await Assert.That(left == right).IsFalse();
        await Assert.That(left != right).IsTrue();
        await Assert.That(left.Equals((object)right)).IsFalse();
    }

    [Test]
    public async Task FailuresWithEqualErrorsAreEqual()
    {
        var left = Result<int>.Failure(Missing);
        var right = Result<int>.Failure(Error.Create("missing", "The value is missing."));

        await Assert.That(left == right).IsTrue();
        await Assert.That(left.GetHashCode()).IsEqualTo(right.GetHashCode());
    }

    [Test]
    public async Task FailuresWithDifferentErrorsDiffer()
    {
        var left = Result<int>.Failure(Missing);
        var right = Result<int>.Failure(Error.Create("other", "Another failure."));

        await Assert.That(left == right).IsFalse();
    }

    [Test]
    public async Task SuccessAndFailureDiffer()
    {
        var success = Result<int>.Success(0);
        var failure = Result<int>.Failure(Missing);

        await Assert.That(success == failure).IsFalse();
        await Assert.That(success.Equals((object)failure)).IsFalse();
    }

    [Test]
    public async Task DefaultResultsAreEqual()
    {
        var left = default(Result<string>);
        var right = default(Result<string>);

        await Assert.That(left == right).IsTrue();
        await Assert.That(left.GetHashCode()).IsEqualTo(right.GetHashCode());
        await Assert.That(left == Result<string>.Success("value")).IsFalse();
    }

    [Test]
    public async Task OtherTypesAreNotEqual()
    {
        var result = Result<int>.Success(7);

        await Assert.That(result.Equals((object)7)).IsFalse();
        await Assert.That(result.Equals((object?)null)).IsFalse();
    }
}
