namespace Bifrost.Execution;

/// <summary>Ends a job attempt with a failure that another attempt cannot fix.</summary>
/// <remarks>
/// <para>
/// Throw it from a job handler when the cause is in the request or the data, not in the environment. Examples are a
/// malformed input, a missing record, or a refusal that the provider gives every time.
/// </para>
/// <para>
/// A supervised durable step that throws it ends <c>Failed</c> at once, with the exception message as the outcome reason.
/// The supervisor schedules no retry, even when attempts of the step's retry policy remain, and the workflow follows the
/// step's failure edge. The effect reconciler still decides first. When it does not report the effects safe to retry, the
/// step goes to review, as for any other failure. A local runner treats it as any other exception.
/// </para>
/// </remarks>
public sealed class NonRetryableJobException : Exception
{
    /// <summary>Creates the exception with a default message.</summary>
    public NonRetryableJobException()
        : base("The job failed with a cause that another attempt cannot fix.")
    {
    }

    /// <summary>Creates the exception with a message that becomes the step's outcome reason.</summary>
    /// <param name="message">The reason. The supervisor keeps at most 256 characters of it.</param>
    public NonRetryableJobException(string? message)
        : base(message)
    {
    }

    /// <summary>Creates the exception with a reason and the exception that caused it.</summary>
    /// <param name="message">The reason. The supervisor keeps at most 256 characters of it.</param>
    /// <param name="innerException">The exception that caused the failure.</param>
    public NonRetryableJobException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
