// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.
using System.Text.Json;
using System.Web;

namespace Bifrost.Release;

internal static partial class Program
{
    internal static void Probe(ReleaseIO io, string profile)
    {
        var workflow = profile switch
        {
            "product" => "publish.yml",
            "strategos-contracts" => "publish-contracts.yml",
            "bifrost-contracts" => "publish-bifrost-contracts.yml",
            _ => throw new InvalidDataException("Unknown release profile."),
        };
        Require(io.Env("GITHUB_REPOSITORY_ID") == "1128754495" && io.Env("GITHUB_REPOSITORY") == "lvlup-sw/bifrost"
            && io.Env("GITHUB_EVENT_NAME") == "workflow_dispatch" && io.Env("GITHUB_REF") == "refs/heads/main"
            && io.Env("GITHUB_WORKFLOW_REF") == $"lvlup-sw/bifrost/.github/workflows/{workflow}@refs/heads/main", "Unexpected probe identity.");
        if (profile != "product")
        {
            var issuer = new UriBuilder(io.Env("ACTIONS_ID_TOKEN_REQUEST_URL"));
            Require(issuer.Scheme == "https" && issuer.Port == 443 && issuer.Uri.UserInfo.Length == 0
                && issuer.Host.EndsWith(".actions.githubusercontent.com", StringComparison.OrdinalIgnoreCase), "Unexpected OIDC issuer.");
            var query = HttpUtility.ParseQueryString(issuer.Query);
            query.Set("audience", "npm:registry.npmjs.org");
            issuer.Query = query.ToString();
            issuer.Fragment = "";
            var result = ReleaseIO.Json(io.Fetch(issuer.Uri, 65536, io.Env("ACTIONS_ID_TOKEN_REQUEST_TOKEN"))!);
            var token = (string?)result["value"];
            Require(!string.IsNullOrEmpty(token), "Issuer returned no token.");
            var exchange = new Uri("https://registry.npmjs.org/-/npm/v1/oidc/token/exchange/package/@lvlup-sw%2f" + profile);
            result = ReleaseIO.Json(io.Fetch(exchange, 65536, token, post: true)!);
            Require(!string.IsNullOrEmpty((string?)result["token"]), "Registry returned no token.");
        }

        Console.WriteLine(JsonSerializer.Serialize(new { profile, workflow, exchange = "passed" }));
    }
}
