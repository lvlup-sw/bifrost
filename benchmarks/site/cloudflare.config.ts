import { defineConfig } from 'cf/config';

// Production (`--mode production`) publishes to the custom domain only, the way lvlup-sw/remit
// serves remit.lvlup.software; every other mode deploys a separate preview Worker on workers.dev.
export default defineConfig(({ mode }) => {
  const production = mode === 'production';
  return {
    worker: {
      name: production ? 'bifrost-benchmarks' : 'bifrost-benchmarks-preview',
      compatibilityDate: '2026-12-06',
      workersDev: !production,
      previewUrls: false,
      ...(production ? { domains: ['bifrost.lvlup.software'] } : {}),
      observability: {
        enabled: true,
        logs: { enabled: true, invocationLogs: true },
      },
      assets: {
        htmlHandling: 'auto-trailing-slash',
        notFoundHandling: '404-page',
      },
    },
  };
});
