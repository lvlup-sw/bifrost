// =============================================================================
// <copyright file="BifrostHandlerSdkExceptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;

namespace Bifrost.Server.Sdk;

/// <summary>
/// Thrown when a remote memo write or external-effect callback is rejected by <c>Bifrost.Server</c>
/// because the attempt's scoped lease token expired, was superseded by a newer generation, or lost ownership.
/// </summary>
public sealed class BifrostLeaseLostException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="BifrostLeaseLostException"/> class.</summary>
    public BifrostLeaseLostException()
        : base("The Bifrost attempt lease token is no longer active on the server.")
    {
        this.StatusCode = HttpStatusCode.Conflict;
    }

    /// <summary>Initializes a new instance of the <see cref="BifrostLeaseLostException"/> class.</summary>
    /// <param name="message">The failure message.</param>
    public BifrostLeaseLostException(string message)
        : base(message)
    {
        this.StatusCode = HttpStatusCode.Conflict;
    }

    /// <summary>Initializes a new instance of the <see cref="BifrostLeaseLostException"/> class.</summary>
    /// <param name="message">The failure message.</param>
    /// <param name="innerException">The underlying exception.</param>
    public BifrostLeaseLostException(string message, Exception innerException)
        : base(message, innerException)
    {
        this.StatusCode = HttpStatusCode.Conflict;
    }

    /// <summary>Initializes a new instance of the <see cref="BifrostLeaseLostException"/> class.</summary>
    /// <param name="statusCode">The HTTP rejection status code returned by the server.</param>
    /// <param name="message">The failure message.</param>
    public BifrostLeaseLostException(HttpStatusCode statusCode, string message)
        : base(message)
    {
        this.StatusCode = statusCode;
    }

    /// <summary>Gets the HTTP rejection status code returned by <c>Bifrost.Server</c>.</summary>
    public HttpStatusCode StatusCode { get; }
}

/// <summary>
/// Thrown when <c>POST /bifrost/v1/effects:authorize</c> reports that an external effect permit
/// is quarantined in <c>ReviewRequired</c> and must not re-execute automatically.
/// </summary>
public sealed class BifrostEffectQuarantinedException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="BifrostEffectQuarantinedException"/> class.</summary>
    public BifrostEffectQuarantinedException()
        : base("The external effect permit is quarantined in ReviewRequired.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BifrostEffectQuarantinedException"/> class.</summary>
    /// <param name="message">The failure message.</param>
    public BifrostEffectQuarantinedException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BifrostEffectQuarantinedException"/> class.</summary>
    /// <param name="message">The failure message.</param>
    /// <param name="innerException">The underlying exception.</param>
    public BifrostEffectQuarantinedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Control-flow exception thrown by <see cref="HandlerAttemptContext.YieldUntil"/> to release the active step lease
/// with a <c>StepYieldFrameV1</c> recheck timestamp without consuming retry budget.
/// </summary>
public sealed class HandlerYieldException : Exception
{
    /// <summary>Initializes a new instance of the <see cref="HandlerYieldException"/> class.</summary>
    public HandlerYieldException()
        : base("The handler yielded its active step lease.")
    {
        this.RecheckAtUtc = DateTimeOffset.UtcNow.AddSeconds(5);
    }

    /// <summary>Initializes a new instance of the <see cref="HandlerYieldException"/> class.</summary>
    /// <param name="message">The yield reason.</param>
    public HandlerYieldException(string message)
        : base(message)
    {
        this.RecheckAtUtc = DateTimeOffset.UtcNow.AddSeconds(5);
        this.Reason = message;
    }

    /// <summary>Initializes a new instance of the <see cref="HandlerYieldException"/> class.</summary>
    /// <param name="message">The yield reason.</param>
    /// <param name="innerException">The underlying exception.</param>
    public HandlerYieldException(string message, Exception innerException)
        : base(message, innerException)
    {
        this.RecheckAtUtc = DateTimeOffset.UtcNow.AddSeconds(5);
        this.Reason = message;
    }

    /// <summary>Initializes a new instance of the <see cref="HandlerYieldException"/> class.</summary>
    /// <param name="recheckAtUtc">The UTC timestamp after which the server should re-grant the step.</param>
    /// <param name="reason">Optional diagnostic yield reason.</param>
    public HandlerYieldException(DateTimeOffset recheckAtUtc, string? reason = null)
        : base(reason ?? "The handler yielded its active step lease.")
    {
        this.RecheckAtUtc = recheckAtUtc;
        this.Reason = reason;
    }

    /// <summary>Gets the UTC timestamp after which <c>Bifrost.Server</c> should re-grant the step.</summary>
    public DateTimeOffset RecheckAtUtc { get; }

    /// <summary>Gets the optional diagnostic yield reason.</summary>
    public string? Reason { get; }
}
