// =============================================================================
// <copyright file="DiscoveryContracts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Contracts.Generated;

namespace Bifrost.Discovery;

/// <summary>Validate the wire declarations before an operator accepts a target or a server hydrates it.</summary>
internal static class DiscoveryContracts
{
    internal const string PortableJobsCapability = "portable-jobs.v1";

    internal static string? Check(HandlerDiscoveryManifestV1 manifest)
    {
        var keys = new HashSet<string>(StringComparer.Ordinal);
        if (manifest.JobContracts is not { Count: > 0 } stated)
        {
            return null;
        }

        if (manifest.Capabilities is null || !manifest.Capabilities.Contains(PortableJobsCapability, StringComparer.Ordinal))
        {
            return $"Worker deployment '{manifest.DeploymentName}' states job contracts without the capability '{PortableJobsCapability}'.";
        }

        foreach (var contract in stated)
        {
            if (contract is null ||
                string.IsNullOrWhiteSpace(contract.JobName) ||
                contract.JobVersion < 1 ||
                string.IsNullOrWhiteSpace(contract.RequestSchemaId) ||
                string.IsNullOrWhiteSpace(contract.ResultSchemaId) ||
                !IsSchemaDigest(contract.RequestSchemaDigest) ||
                !IsSchemaDigest(contract.ResultSchemaDigest))
            {
                return $"Worker deployment '{manifest.DeploymentName}' states a job contract without a job key, schema ids, or two digests of 64 lowercase hexadecimal characters.";
            }

            string jobKey = string.Create(CultureInfo.InvariantCulture, $"{contract.JobName}@{contract.JobVersion}");
            if (!keys.Add(jobKey))
            {
                return $"Worker deployment '{manifest.DeploymentName}' states the job contract of '{jobKey}' twice.";
            }
        }

        return null;
    }

    private static bool IsSchemaDigest(string? text)
    {
        if (text is not { Length: 64 })
        {
            return false;
        }

        foreach (char ch in text)
        {
            if (!char.IsAsciiDigit(ch) && ch is not (>= 'a' and <= 'f'))
            {
                return false;
            }
        }

        return true;
    }
}
