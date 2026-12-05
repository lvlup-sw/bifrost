import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';

const issuer = new URL(process.env.ACTIONS_ID_TOKEN_REQUEST_URL);
if (issuer.protocol !== 'https:' || issuer.username || issuer.password || issuer.port ||
    !issuer.hostname.endsWith('.actions.githubusercontent.com')) {
  throw new Error('Unexpected GitHub OIDC issuer.');
}

issuer.searchParams.set('audience', 'npm:registry.npmjs.org');
async function exchange(url, method, bearer, field) {
  const response = await fetch(url, {
    method, redirect: 'error', headers: { Authorization: 'Bearer ' + bearer },
  });
  if (!response.ok) throw new Error(url.hostname + ' returned HTTP ' + response.status);
  const value = (await response.json())[field];
  if (typeof value !== 'string' || !/^[A-Za-z0-9._~-]+$/.test(value)) {
    throw new Error('Invalid registry or issuer response.');
  }
  return value;
}

const idToken = await exchange(issuer, 'GET', process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN, 'value');
const registry = new URL('https://registry.npmjs.org/-/npm/v1/oidc/token/exchange/package/@lvlup-sw%2fbifrost-contracts');
const token = await exchange(registry, 'POST', idToken, 'token');
console.log('::add-mask::' + token);
const dir = await mkdtemp(join(process.env.RUNNER_TEMP, 'bifrost-npm-'));
const config = join(dir, 'npmrc');
try {
  await writeFile(config, '//registry.npmjs.org/:_authToken=' + token + '\n', { mode: 0o600 });
  const result = spawnSync('bash', ['eng/release/publish-bifrost-contracts-replay.sh'], {
    env: { ...process.env, NPM_CONFIG_USERCONFIG: config }, stdio: 'inherit',
  });
  if (result.error) throw result.error;
  process.exitCode = result.status ?? 1;
} finally {
  await rm(dir, { recursive: true, force: true });
}
