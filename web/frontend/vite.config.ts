import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';
import { readFileSync } from 'node:fs';
import { execSync } from 'node:child_process';
import { fileURLToPath, URL } from 'node:url';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');
  const pkg = JSON.parse(readFileSync(new URL('./package.json', import.meta.url), 'utf-8'));
  const gitSha = (() => {
    try {
      return execSync('git rev-parse --short HEAD', {
        cwd: fileURLToPath(new URL('.', import.meta.url)),
        stdio: ['ignore', 'pipe', 'ignore'],
      })
        .toString()
        .trim();
    } catch {
      return 'dev';
    }
  })();
  const apiTarget = env.VITE_API_HOST || 'http://127.0.0.1:8080';

  return {
    plugins: [react(), tailwindcss()],
    resolve: {
      alias: {
        '@': fileURLToPath(new URL('./src', import.meta.url)),
      },
    },
    define: {
      'import.meta.env.VITE_APP_VERSION': JSON.stringify(env.VITE_APP_VERSION || pkg.version || 'dev'),
      'import.meta.env.VITE_APP_BUILD_SHA': JSON.stringify(env.VITE_APP_BUILD_SHA || gitSha),
      'import.meta.env.VITE_APP_BUILD_TIME': JSON.stringify(
        env.VITE_APP_BUILD_TIME || new Date().toISOString()
      ),
      'import.meta.env.VITE_APP_ENV': JSON.stringify(env.VITE_APP_ENV || mode),
    },
    build: {
      outDir: '../static',
      emptyOutDir: true,
      rollupOptions: {
        output: {
          manualChunks(id) {
            if (!id.includes('node_modules')) return;
            if (id.includes('/node_modules/@tanstack/')) {
              return 'vendor-tanstack';
            }
            if (id.includes('/node_modules/lucide-react/')) {
              return 'vendor-icons';
            }
            if (id.includes('/node_modules/@radix-ui/')) {
              return 'vendor-radix';
            }
          },
        },
      },
    },
    server: {
      host: '0.0.0.0',
      port: 3030,
      proxy: {
        '/api': {
          target: apiTarget,
          changeOrigin: false,
        },
        '/ws': {
          target: apiTarget,
          ws: true,
          changeOrigin: false,
        },
      },
    },
  };
});
