import type { APIRoute } from 'astro';
import suites from '../../data/suites.json';

export const prerender = true;

/** Serve the plan of Suites A to D and every row of the qualified sessions. */
export const GET: APIRoute = () =>
  new Response(JSON.stringify(suites), {
    status: 200,
    headers: {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'public, max-age=300',
    },
  });
