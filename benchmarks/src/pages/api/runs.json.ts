import type { APIRoute } from 'astro';
import runsCatalog from '../../data/runs.json';

export const prerender = true;

/** Serve the static benchmark history catalog for dashboard and API consumers. */
export const GET: APIRoute = () =>
  new Response(JSON.stringify(runsCatalog, null, 2), {
    status: 200,
    headers: {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'public, max-age=300',
    },
  });
