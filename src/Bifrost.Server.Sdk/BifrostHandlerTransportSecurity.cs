// =============================================================================
// <copyright file="BifrostHandlerTransportSecurity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Bifrost.Buffers;

namespace Bifrost.Server.Sdk;

/// <summary>Outcome of evaluating transport-level mTLS or HMAC request authentication.</summary>
public enum TransportAuthVerdict
{
    /// <summary>The peer satisfied the configured transport authentication policy.</summary>
    Allowed = 0,

    /// <summary>Credentials were missing, malformed, expired, or failed cryptographic verification (<c>401 Unauthorized</c>).</summary>
    Unauthorized = 1,

    /// <summary>Credentials were authentic, but the authenticated identity is not permitted (<c>403 Forbidden</c>).</summary>
    Forbidden = 2,
}

/// <summary>
/// Cryptographic helpers for HMAC-SHA256 request signing and mTLS client-certificate verification between
/// <c>Bifrost.Server</c> and <c>Bifrost.Server.Sdk</c> handler endpoints.
/// </summary>
public static class BifrostHandlerTransportSecurity
{
    /// <summary>HTTP header carrying the UTC Unix timestamp (seconds) bound into <see cref="SignatureHeaderName"/>.</summary>
    public const string TimestampHeaderName = "X-Bifrost-Timestamp";

    /// <summary>HTTP header carrying the <c>v1=&lt;hex&gt;</c> HMAC-SHA256 request signature.</summary>
    public const string SignatureHeaderName = "X-Bifrost-Signature";

    /// <summary>
    /// HTTP header that names the key of an HMAC-SHA256 request signature. A peer that rotates its keys sends it, so that
    /// the receiver can accept the old key and the new key during the overlap.
    /// </summary>
    public const string KeyIdHeaderName = "X-Bifrost-Key-Id";

    private const string SignaturePrefix = "v1=";
    private const int MaxKeyIdLength = 64;

    /// <summary>
    /// Gets a value that tells if <paramref name="keyId"/> is a valid transport key id: 1 to 64 characters, each an ASCII
    /// letter, an ASCII digit, '.', '_' or '-'.
    /// </summary>
    /// <param name="keyId">The candidate key id.</param>
    /// <returns><see langword="true"/> when the key id is valid; otherwise <see langword="false"/>.</returns>
    public static bool IsValidKeyId(string? keyId)
    {
        if (string.IsNullOrEmpty(keyId) || keyId.Length > MaxKeyIdLength)
        {
            return false;
        }

        foreach (char c in keyId)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '.' && c != '_' && c != '-')
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Selects the key that verifies a signed request from the key id that the request names. A request without a key id
    /// is verified only with <paramref name="signingKey"/>. A request whose key id is <paramref name="signingKeyId"/> is
    /// verified with <paramref name="signingKey"/>. A request whose key id is in <paramref name="verificationKeys"/> is
    /// verified with that key. Every other key id selects no key, so the request is refused.
    /// </summary>
    /// <param name="signingKey">The active signing key of the receiver.</param>
    /// <param name="signingKeyId">The id of the active signing key, or <see langword="null"/> when it has no id.</param>
    /// <param name="verificationKeys">The other keys that the receiver accepts during a rotation, by key id.</param>
    /// <param name="keyIdHeader">The received <see cref="KeyIdHeaderName"/> value, or <see langword="null"/> when it is absent.</param>
    /// <param name="key">The selected key when the method returns <see langword="true"/>.</param>
    /// <returns><see langword="true"/> when a key of at least 32 bytes is selected; otherwise <see langword="false"/>.</returns>
    public static bool TrySelectVerificationKey(
        ReadOnlyMemory<byte> signingKey,
        string? signingKeyId,
        IReadOnlyDictionary<string, ReadOnlyMemory<byte>>? verificationKeys,
        string? keyIdHeader,
        out ReadOnlyMemory<byte> key)
    {
        key = ReadOnlyMemory<byte>.Empty;
        if (string.IsNullOrEmpty(keyIdHeader) || string.Equals(keyIdHeader, signingKeyId, StringComparison.Ordinal))
        {
            key = signingKey;
        }
        else if (verificationKeys is not null && verificationKeys.TryGetValue(keyIdHeader, out var candidate))
        {
            key = candidate;
        }

        return key.Length >= 32;
    }

    /// <summary>
    /// Computes the canonical <c>v1=&lt;hex&gt;</c> HMAC-SHA256 signature over timestamp, HTTP method, path-and-query,
    /// and the SHA-256 digest of <paramref name="bodyBytes"/>.
    /// </summary>
    /// <param name="signingKey">The shared 32+-byte HMAC-SHA256 key.</param>
    /// <param name="unixTimestampSeconds">UTC Unix timestamp in seconds.</param>
    /// <param name="httpMethod">The HTTP verb (for example, <c>POST</c> or <c>GET</c>).</param>
    /// <param name="pathAndQuery">The request path and query string.</param>
    /// <param name="bodyBytes">The raw HTTP request body bytes.</param>
    /// <returns>The formatted <c>v1=&lt;lowercase hex&gt;</c> signature header value.</returns>
    public static string ComputeSignature(
        ReadOnlySpan<byte> signingKey,
        long unixTimestampSeconds,
        string httpMethod,
        string pathAndQuery,
        ReadOnlySpan<byte> bodyBytes)
    {
        if (signingKey.Length < 32)
        {
            throw new ArgumentOutOfRangeException(nameof(signingKey), "Transport signing key must be at least 32 bytes.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(httpMethod);
        ArgumentException.ThrowIfNullOrWhiteSpace(pathAndQuery);

        Span<byte> mac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        ComputeMacBytes(signingKey, unixTimestampSeconds, httpMethod, pathAndQuery, bodyBytes, mac);
        return SignaturePrefix + Convert.ToHexStringLower(mac);
    }

    /// <summary>
    /// Verifies <paramref name="timestampHeader"/> against <paramref name="replayWindow"/> and checks
    /// <paramref name="signatureHeader"/> in constant time.
    /// </summary>
    /// <param name="signingKey">The shared 32+-byte HMAC-SHA256 key.</param>
    /// <param name="timestampHeader">The received <see cref="TimestampHeaderName"/> value.</param>
    /// <param name="signatureHeader">The received <see cref="SignatureHeaderName"/> value.</param>
    /// <param name="httpMethod">The HTTP verb.</param>
    /// <param name="pathAndQuery">The request path and query string.</param>
    /// <param name="bodyBytes">The raw HTTP request body bytes.</param>
    /// <param name="nowUtc">The current UTC timestamp.</param>
    /// <param name="replayWindow">Maximum tolerated clock skew and replay window.</param>
    /// <returns><see langword="true"/> when the timestamp is fresh and the HMAC matches; otherwise <see langword="false"/>.</returns>
    public static bool TryVerifySignature(
        ReadOnlySpan<byte> signingKey,
        string? timestampHeader,
        string? signatureHeader,
        string httpMethod,
        string pathAndQuery,
        ReadOnlySpan<byte> bodyBytes,
        DateTimeOffset nowUtc,
        TimeSpan replayWindow)
    {
        if (signingKey.Length < 32 ||
            string.IsNullOrWhiteSpace(timestampHeader) ||
            string.IsNullOrWhiteSpace(signatureHeader) ||
            string.IsNullOrWhiteSpace(httpMethod) ||
            string.IsNullOrWhiteSpace(pathAndQuery) ||
            !signatureHeader.StartsWith(SignaturePrefix, StringComparison.Ordinal))
        {
            return false;
        }

        if (!long.TryParse(timestampHeader.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long unixSeconds))
        {
            return false;
        }

        long nowSeconds = nowUtc.ToUnixTimeSeconds();
        long maxSkewSeconds = Math.Max(1L, (long)Math.Ceiling(replayWindow.TotalSeconds));
        if (unixSeconds < nowSeconds - maxSkewSeconds || unixSeconds > nowSeconds + maxSkewSeconds)
        {
            return false;
        }

        ReadOnlySpan<char> hex = signatureHeader.AsSpan(SignaturePrefix.Length).Trim();
        if (hex.Length != HMACSHA256.HashSizeInBytes * 2)
        {
            return false;
        }

        byte[] providedMac;
        try
        {
            providedMac = Convert.FromHexString(hex);
        }
        catch (FormatException)
        {
            return false;
        }

        Span<byte> expectedMac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        ComputeMacBytes(signingKey, unixSeconds, httpMethod, pathAndQuery, bodyBytes, expectedMac);
        return CryptographicOperations.FixedTimeEquals(providedMac, expectedMac);
    }

    /// <summary>
    /// Evaluates an mTLS client certificate for presence, validity window, and optional thumbprint or subject allowlists.
    /// </summary>
    /// <param name="certificate">The peer X.509 client certificate, or <see langword="null"/> if none was presented.</param>
    /// <param name="nowUtc">The current UTC timestamp.</param>
    /// <param name="allowedThumbprints">Optional SHA-1/SHA-256 thumbprint allowlist (empty permits any valid certificate).</param>
    /// <param name="allowedSubjects">Optional distinguished-name subject allowlist (empty permits any valid certificate).</param>
    /// <returns>The <see cref="TransportAuthVerdict"/>.</returns>
    public static TransportAuthVerdict VerifyClientCertificate(
        X509Certificate2? certificate,
        DateTimeOffset nowUtc,
        IReadOnlySet<string>? allowedThumbprints = null,
        IReadOnlySet<string>? allowedSubjects = null)
    {
        if (certificate is null)
        {
            return TransportAuthVerdict.Unauthorized;
        }

        DateTime utcDateTime = nowUtc.UtcDateTime;
        if (utcDateTime < certificate.NotBefore.ToUniversalTime() || utcDateTime > certificate.NotAfter.ToUniversalTime())
        {
            return TransportAuthVerdict.Unauthorized;
        }

        bool hasThumbprintPolicy = allowedThumbprints is not null && allowedThumbprints.Count > 0;
        bool hasSubjectPolicy = allowedSubjects is not null && allowedSubjects.Count > 0;
        if (!hasThumbprintPolicy && !hasSubjectPolicy)
        {
            return TransportAuthVerdict.Allowed;
        }

        string sha256Thumbprint = certificate.GetCertHashString(HashAlgorithmName.SHA256);
        bool thumbprintMatched = allowedThumbprints is not null &&
            allowedThumbprints.Count > 0 &&
            (allowedThumbprints.Contains(certificate.Thumbprint) || allowedThumbprints.Contains(sha256Thumbprint));
        bool subjectMatched = allowedSubjects is not null &&
            allowedSubjects.Count > 0 &&
            allowedSubjects.Contains(certificate.Subject);

        if ((hasThumbprintPolicy && thumbprintMatched) || (hasSubjectPolicy && subjectMatched))
        {
            return TransportAuthVerdict.Allowed;
        }

        return TransportAuthVerdict.Forbidden;
    }

    private static void ComputeMacBytes(
        ReadOnlySpan<byte> signingKey,
        long unixTimestampSeconds,
        string httpMethod,
        string pathAndQuery,
        ReadOnlySpan<byte> bodyBytes,
        Span<byte> destination)
    {
        Span<byte> bodyHash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(bodyBytes, bodyHash);
        string bodyHex = Convert.ToHexStringLower(bodyHash);
        string canonical = string.Create(
            CultureInfo.InvariantCulture,
            $"{unixTimestampSeconds}\n{httpMethod.ToUpperInvariant()}\n{pathAndQuery}\n{bodyHex}");
        HMACSHA256.HashData(signingKey, Encoding.UTF8.GetBytes(canonical), destination);
    }
}

/// <summary>
/// Outbound <see cref="DelegatingHandler"/> that attaches <see cref="BifrostHandlerTransportSecurity.TimestampHeaderName"/>
/// and <see cref="BifrostHandlerTransportSecurity.SignatureHeaderName"/> to HTTP/2 requests between
/// <c>Bifrost.Server</c> and <c>Bifrost.Server.Sdk</c>.
/// </summary>
public sealed class BifrostTransportSigningHandler : DelegatingHandler
{
    private readonly byte[] signingKey;
    private readonly TimeProvider timeProvider;

    /// <summary>Initializes a new instance of the <see cref="BifrostTransportSigningHandler"/> class.</summary>
    /// <param name="innerHandler">The inner HTTP message handler.</param>
    /// <param name="signingKey">The 32+-byte HMAC-SHA256 signing key.</param>
    /// <param name="timeProvider">Optional clock used for request timestamps.</param>
    public BifrostTransportSigningHandler(
        HttpMessageHandler innerHandler,
        ReadOnlyMemory<byte> signingKey,
        TimeProvider? timeProvider = null)
        : base(innerHandler)
    {
        ArgumentNullException.ThrowIfNull(innerHandler);
        if (signingKey.Length < 32)
        {
            throw new ArgumentOutOfRangeException(nameof(signingKey), "Transport signing key must be at least 32 bytes.");
        }

        this.signingKey = signingKey.ToArray();
        this.timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Gets the id of the signing key, sent in <see cref="BifrostHandlerTransportSecurity.KeyIdHeaderName"/>, or
    /// <see langword="null"/> to send no key id.
    /// </summary>
    public string? SigningKeyId
    {
        get;
        init
        {
            if (value is not null && !BifrostHandlerTransportSecurity.IsValidKeyId(value))
            {
                throw new ArgumentException("A transport key id has 1 to 64 ASCII letters, digits, '.', '_' or '-'.", nameof(value));
            }

            field = value;
        }
    }

    /// <inheritdoc />
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        Uri uri = request.RequestUri ?? throw new InvalidOperationException("Signed transport requests require an absolute RequestUri.");
        bool isDuplexSession = uri.AbsolutePath.EndsWith("/steps:session", StringComparison.Ordinal);
        byte[] bodyBytes = !isDuplexSession && request.Content is not null
            ? await BoundedStreamReader.ReadContentAsync(request.Content, BoundedStreamReader.DefaultMaxBytes, cancellationToken)
            : [];

        long unixSeconds = this.timeProvider.GetUtcNow().ToUnixTimeSeconds();
        string pathAndQuery = string.IsNullOrEmpty(uri.PathAndQuery) ? "/" : uri.PathAndQuery;
        string signature = BifrostHandlerTransportSecurity.ComputeSignature(
            this.signingKey,
            unixSeconds,
            request.Method.Method,
            pathAndQuery,
            bodyBytes);

        request.Headers.Remove(BifrostHandlerTransportSecurity.TimestampHeaderName);
        request.Headers.Remove(BifrostHandlerTransportSecurity.SignatureHeaderName);
        request.Headers.Remove(BifrostHandlerTransportSecurity.KeyIdHeaderName);
        if (this.SigningKeyId is not null)
        {
            request.Headers.TryAddWithoutValidation(BifrostHandlerTransportSecurity.KeyIdHeaderName, this.SigningKeyId);
        }

        request.Headers.TryAddWithoutValidation(
            BifrostHandlerTransportSecurity.TimestampHeaderName,
            unixSeconds.ToString(CultureInfo.InvariantCulture));
        request.Headers.TryAddWithoutValidation(
            BifrostHandlerTransportSecurity.SignatureHeaderName,
            signature);

        return await base.SendAsync(request, cancellationToken);
    }
}
