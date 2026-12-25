// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Text.Json;
using System.Web;

namespace Bifrost.Release;

internal static partial class Program
{
    internal static void Probe(ReleaseIO io, string profile)
    {
        var workflow = ReleaseContract.Workflow(profile);
        var repository = ReleaseContract.Repository;
        Require(io.Env("GITHUB_REPOSITORY_ID") == ReleaseContract.RepositoryId.ToString(System.Globalization.CultureInfo.InvariantCulture) && io.Env("GITHUB_REPOSITORY") == repository
            && io.Env("GITHUB_EVENT_NAME") == "workflow_dispatch" && io.Env("GITHUB_REF") == "refs/heads/main"
            && io.Env("GITHUB_WORKFLOW_REF") == $"{repository}/.github/workflows/{workflow}@refs/heads/main", "Unexpected probe identity.");
        var packages = NpmPackages(profile);
        if (packages.Count > 0)
        {
            var issuer = new UriBuilder(io.Env("ACTIONS_ID_TOKEN_REQUEST_URL"));
            Require(issuer.Scheme == "https" && issuer.Port == 443 && issuer.Uri.UserInfo.Length == 0
                && issuer.Host.EndsWith(".actions.githubusercontent.com", StringComparison.OrdinalIgnoreCase), "Unexpected OIDC issuer.");
            var query = HttpUtility.ParseQueryString(issuer.Query);
            query.Set("audience", "npm:registry.npmjs.org");
            issuer.Query = query.ToString();
            issuer.Fragment = "";
            foreach (var package in packages)
            {
                var result = ReleaseIO.Json(io.Fetch(issuer.Uri, 65536, io.Env("ACTIONS_ID_TOKEN_REQUEST_TOKEN"))!);
                var token = (string?)result["value"];
                Require(!string.IsNullOrEmpty(token), "Issuer returned no token.");
                result = ReleaseIO.Json(io.Fetch(NpmExchange(package), 65536, token, post: true)!);
                Require(!string.IsNullOrEmpty((string?)result["token"]), "Registry returned no token.");
            }
        }

        Console.WriteLine(JsonSerializer.Serialize(new { profile, workflow, npm = packages, exchange = "passed" }));
    }

    /// <summary>Lists the npm packages of a profile in the roster. The probe asks the registry to trust the workflow for each one.</summary>
    internal static IReadOnlyList<string> NpmPackages(string profile)
    {
        using var stream = typeof(Program).Assembly.GetManifestResourceStream("release-roster.json")
            ?? throw new InvalidDataException("Embedded release-roster.json manifest resource is missing.");
        using var doc = JsonDocument.Parse(stream, new JsonDocumentOptions { AllowDuplicateProperties = false });
        return [.. doc.RootElement.GetProperty(profile).EnumerateArray()
            .Where(row => row.GetProperty("kind").GetString() == "npm")
            .Select(row => row.GetProperty("id").GetString()
                ?? throw new InvalidDataException($"npm roster entry in profile '{profile}' has a null package id."))];
    }

    /// <summary>The registry address that exchanges the workflow identity for a publish token of one scoped package.</summary>
    internal static Uri NpmExchange(string package) =>
        new("https://registry.npmjs.org/-/npm/v1/oidc/token/exchange/package/" + package.Replace("/", "%2f", StringComparison.Ordinal));
}
