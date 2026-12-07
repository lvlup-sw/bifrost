import { defineConfig } from 'cf/config';

export default defineConfig({
  worker: {
    name: 'bifrost-benchmarks',
    compatibilityDate: '2026-12-06',
    observability: {
      enabled: true,
      logs: { enabled: true, invocationLogs: true },
    },
    assets: {
      htmlHandling: 'auto-trailing-slash',
      notFoundHandling: '404-page',
    },
  },
});
