// Plugins
import Components from 'unplugin-vue-components/vite';
import Vue from '@vitejs/plugin-vue';
import Vuetify, { transformAssetUrls } from 'vite-plugin-vuetify';
import VueRouter from 'vue-router/vite';
import { defineConfig, loadEnv, type Plugin } from 'vite';
import { readFileSync } from 'node:fs';
import { execSync } from 'node:child_process';
import { fileURLToPath, URL } from 'node:url';

function mdiWoff2OnlyPlugin(): Plugin {
  return {
    name: 'mdi-woff2-only',
    enforce: 'pre',
    load(id) {
      const cleanId = id.split('?', 1)[0].replace(/\\/g, '/');
      if (!cleanId.endsWith('/@mdi/font/css/materialdesignicons.css')) return null;
      const css = readFileSync(cleanId, 'utf-8');
      return css.replace(/@font-face\s*\{[^}]*\}/, block =>
        block.replace(/src:[^;]+;/g, decl => {
          const woff2 = decl.match(/url\([^)]*\.woff2[^)]*\)\s*format\(["']woff2["']\)/);
          return woff2 ? `src: ${woff2[0]};` : '';
        })
      );
    },
  };
}

export default defineConfig(({ command, mode }) => {
  const isBuild = command === 'build';
  const env = loadEnv(mode, process.cwd());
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
  const buildTime = new Date().toISOString();
  const apiTarget = env.VITE_API_HOST || 'http://127.0.0.1:8080';

  return {
    plugins: [
      mdiWoff2OnlyPlugin(),
      VueRouter({
        routesFolder: [
          {
            src: 'src/views',
            path: '',
            exclude: exclude =>
              exclude.concat([
                '**/components/**',
                '**/login.vue',
                '**/not-found.vue',
                '**/forbidden.vue',
              ]),
          },
        ],
        dts: 'src/types/vue-router.d.ts',
        // Disable chokidar watchers during production builds to avoid hitting OS file watch limits.
        watch: !isBuild,
      }),
      Vue({
        template: { transformAssetUrls },
      }),
      Vuetify({
        autoImport: true,
        // Why: vite-plugin-vuetify only injects `@use` when configFile is set.
        styles: { configFile: 'src/styles/settings.scss' },
      }),
      Components({
        dts: 'src/types/components.d.ts',
      }),
    ],
    optimizeDeps: {
      exclude: ['vuetify', 'vue-router'],
    },
    define: {
      'process.env': {},
      'import.meta.env.VITE_APP_VERSION': JSON.stringify(pkg.version || 'dev'),
      'import.meta.env.VITE_APP_BUILD_SHA': JSON.stringify(env.VITE_APP_BUILD_SHA || gitSha),
      'import.meta.env.VITE_APP_BUILD_TIME': JSON.stringify(env.VITE_APP_BUILD_TIME || buildTime),
      'import.meta.env.VITE_APP_ENV': JSON.stringify(env.VITE_APP_ENV || mode),
    },
    resolve: {
      alias: {
        '@': fileURLToPath(new URL('./src', import.meta.url)),
      },
      extensions: ['.json', '.ts', '.vue'],
    },
    build: {
      outDir: '../static',
      emptyOutDir: true,
      rolldownOptions: {
        output: {
          codeSplitting: {
            groups: [
              {
                name: 'vendor-vue',
                test: /node_modules[\\/](vue|vue-router|pinia|@vue)[\\/]/,
                priority: 20,
              },
              {
                name: 'vendor-vuetify',
                test: /node_modules[\\/](vuetify|@vuetify)[\\/]/,
                entriesAware: true,
                priority: 15,
              },
            ],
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
