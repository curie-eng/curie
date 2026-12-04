import { defineConfig } from '@playwright/test';

export default defineConfig({
  testMatch: '**/*.spec.js',
  use: { baseURL: 'http://127.0.0.1:4173' },
  webServer: {
    command: 'npm exec -- vite preview --host 127.0.0.1 --port 4173 --strictPort',
    port: 4173,
  },
});
