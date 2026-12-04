"""Probe trusted publishing inside each enrolled GitHub workflow without uploading a package."""
import argparse
import json
import os
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import build_opener, HTTPRedirectHandler, Request

PROFILES = {
    'product': ('publish.yml', None),
    'strategos-contracts': ('publish-contracts.yml', '@lvlup-sw%2fstrategos-contracts'),
    'bifrost-contracts': ('publish-bifrost-contracts.yml', '@lvlup-sw%2fbifrost-contracts'),
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def exchange(url, token, method):
    request = Request(url, headers={'Authorization': 'Bearer ' + token, 'Accept': 'application/json'},
                      data=b'' if method == 'POST' else None, method=method)
    try:
        with build_opener(NoRedirect()).open(request, timeout=30) as response:
            return json.loads(response.read(64 * 1024))
    except HTTPError as error:
        raise RuntimeError(f'publisher credential exchange refused with HTTP {error.code}') from None
    except (URLError, TimeoutError, ValueError):
        raise RuntimeError('publisher credential exchange failed') from None


def probe(profile, env, call=exchange):
    workflow, package = PROFILES[profile]
    if (env.get('GITHUB_REPOSITORY_ID') != '1128754495' or env.get('GITHUB_REPOSITORY') != 'lvlup-sw/bifrost'
            or env.get('GITHUB_EVENT_NAME') != 'workflow_dispatch' or env.get('GITHUB_REF') != 'refs/heads/main'
            or env.get('GITHUB_WORKFLOW_REF') != f'lvlup-sw/bifrost/.github/workflows/{workflow}@refs/heads/main'):
        raise RuntimeError('unexpected repository, workflow or ref for publisher probe')
    # The preceding NuGet/login step in this job performs the NuGet exchange.
    if package:
        parts = urlsplit(env.get('ACTIONS_ID_TOKEN_REQUEST_URL', ''))
        if (parts.scheme != 'https' or parts.username or parts.password or parts.port not in (443, None)
                or not (parts.hostname or '').endswith('.actions.githubusercontent.com')):
            raise RuntimeError('GitHub OIDC issuer request URL unavailable')
        query = [(key, value) for key, value in parse_qsl(parts.query) if key != 'audience']
        query.append(('audience', 'npm:registry.npmjs.org'))
        url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ''))
        result = call(url, env['ACTIONS_ID_TOKEN_REQUEST_TOKEN'], 'GET')
        if not isinstance(result, dict) or not isinstance(result.get('value'), str) or not result['value']:
            raise RuntimeError('GitHub did not issue the npm OIDC token')
        result = call('https://registry.npmjs.org/-/npm/v1/oidc/token/exchange/package/' + package,
                      result['value'], 'POST')
        if not isinstance(result, dict) or not isinstance(result.get('token'), str) or not result['token']:
            raise RuntimeError('npm did not return a package-specific publishing credential')
    print(json.dumps({'profile': profile, 'workflow': workflow, 'exchange': 'passed'}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=PROFILES)
    try:
        probe(parser.parse_args().profile, os.environ)
    except (KeyError, ValueError, RuntimeError) as error:
        sys.exit(str(error))
