<template>
  <footer class="app-footer">
    <div class="footer-links">
      <a
        href="https://github.com/wgzhao/Addax"
        target="_blank"
        rel="noopener noreferrer"
        class="footer-link"
      >
        GitHub
      </a>
      <a
        :href="APP_DOCS_URL"
        target="_blank"
        rel="noopener noreferrer"
        class="footer-link"
      >
        文档
      </a>
    </div>
    <v-spacer />
    <span class="footer-meta">© {{ year }} {{ APP_COMPANY }} · {{ APP_LICENSE }}</span>
    <span class="footer-meta footer-meta--version" :title="buildTitle">
      {{ versionLabel }}
    </span>
  </footer>
</template>

<script setup lang="ts">
  import { computed } from 'vue';
  import { APP_COMPANY, APP_DOCS_URL, APP_LICENSE } from '@/config/branding';
  import { APP_BUILD_SHA, APP_BUILD_TIME, APP_ENV_LABEL, APP_VERSION } from '@/config/version';

  const year = new Date().getFullYear();
  const versionLabel = computed(() =>
    APP_BUILD_SHA && APP_BUILD_SHA !== 'dev'
      ? `v${APP_VERSION} · ${APP_BUILD_SHA}`
      : `v${APP_VERSION}`
  );
  const buildTitle = computed(
    () => `环境：${APP_ENV_LABEL}\n构建：${APP_BUILD_SHA}\n时间：${APP_BUILD_TIME || '未知'}`
  );
</script>

<style scoped>
  .app-footer {
    display: flex;
    align-items: center;
    flex: none;
    gap: 12px;
    min-height: 40px;
    padding: 0 20px;
    border-top: 1px solid var(--ds-border-subtle);
    background: rgb(var(--v-theme-surface));
    color: var(--ds-text-3);
    font-size: 12px;
  }

  .footer-links {
    display: inline-flex;
    align-items: center;
    gap: 14px;
  }

  .footer-link {
    color: var(--ds-text-2);
    text-decoration: none;
    font-size: 12px;
  }

  .footer-link:hover {
    color: rgb(var(--v-theme-primary));
  }

  .footer-meta {
    font-size: 12px;
    color: var(--ds-text-3);
    white-space: nowrap;
  }

  .footer-meta--version {
    margin-inline-start: 14px;
    font-variant-numeric: tabular-nums;
  }

  @media (max-width: 760px) {
    .footer-meta {
      display: none;
    }
  }
</style>
