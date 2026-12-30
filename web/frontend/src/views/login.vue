<template>
  <div class="login-container">
    <section class="login-brand" aria-label="产品介绍">
      <div class="brand-lockup">
        <img :src="APP_LOGO" class="brand-mark" alt="" width="40" height="40" />
        <div class="brand-copy">
          <div class="brand-name">{{ APP_NAME }}</div>
          <div class="brand-sub">{{ APP_SUBTITLE }}</div>
        </div>
      </div>

      <div class="brand-message">
        <h2>离线数据采集，统一调度与治理</h2>
        <p>
          面向 Addax Go 引擎的单二进制控制面，统一纳管数据源、采集契约、补数任务、
          实时日志与告警审计，支持免认证与 JWT/RBAC 双模式。
        </p>
      </div>

      <ul class="brand-points">
        <li>
          <v-icon size="18">mdi-database-sync-outline</v-icon>
          <span>纯静态原生引擎 · 内置多源读写插件与 JDBC Bridge</span>
        </li>
        <li>
          <v-icon size="18">mdi-chart-timeline-variant</v-icon>
          <span>实时可观测 · SSE 流式日志、失败指纹聚合与多渠道告警</span>
        </li>
        <li>
          <v-icon size="18">mdi-shield-check-outline</v-icon>
          <span>细粒度授权 · RBAC 角色与源级 OPERATE 权限审计</span>
        </li>
      </ul>

      <div class="brand-meta">
        <span>v{{ APP_VERSION }}</span>
        <span>{{ APP_ENV_LABEL }}环境</span>
        <a :href="APP_DOCS_URL" target="_blank" rel="noopener noreferrer">使用文档</a>
      </div>
    </section>

    <section class="login-panel" aria-label="登录">
      <div class="panel-head">
        <h1>登录</h1>
        <p>使用系统账号登录以继续</p>
      </div>

      <v-alert
        v-if="authStore.probeError"
        type="warning"
        variant="tonal"
        density="compact"
        class="mb-4"
      >
        {{ authStore.probeError }}
      </v-alert>

      <v-form ref="formRef" v-model="form" class="login-form" @submit.prevent="login">
        <v-text-field
          v-model="credentials.username"
          :readonly="loading"
          :rules="[required]"
          class="modern-input"
          clearable
          autocomplete="username"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          enterkeyhint="next"
          label="用户名"
          prepend-inner-icon="mdi-account-circle"
          variant="outlined"
          density="comfortable"
          flat
          color="primary"
        />
        <v-text-field
          v-model="credentials.password"
          :type="showPassword ? 'text' : 'password'"
          :readonly="loading"
          :rules="[required]"
          class="modern-input"
          clearable
          autocomplete="current-password"
          autocorrect="off"
          autocapitalize="none"
          spellcheck="false"
          enterkeyhint="done"
          label="密码"
          prepend-inner-icon="mdi-lock"
          variant="outlined"
          density="comfortable"
          flat
          color="primary"
        >
          <template #append-inner>
            <button
              type="button"
              class="password-toggle"
              :aria-pressed="showPassword"
              :aria-label="showPassword ? '隐藏密码' : '显示密码'"
              @click="showPassword = !showPassword"
            >
              <v-icon size="18">{{
                showPassword ? 'mdi-eye-off-outline' : 'mdi-eye-outline'
              }}</v-icon>
            </button>
          </template>
        </v-text-field>

        <v-btn
          :disabled="loading"
          :loading="loading"
          block
          color="primary"
          size="large"
          type="submit"
          variant="flat"
          class="login-btn"
        >
          登录
        </v-btn>
      </v-form>

      <div class="panel-foot">
        <span>遇到问题？</span>
        <a :href="APP_SUPPORT_URL" target="_blank" rel="noopener noreferrer">联系支持</a>
      </div>
    </section>
  </div>
</template>

<script setup lang="ts">
  import { ref } from 'vue';
  import { useRoute, useRouter } from 'vue-router';
  import {
    APP_DOCS_URL,
    APP_LOGO,
    APP_NAME,
    APP_SUBTITLE,
    APP_SUPPORT_URL,
  } from '@/config/branding';
  import { APP_ENV_LABEL, APP_VERSION } from '@/config/version';
  import { authService } from '@/service/auth-service';
  import { useAuthStore } from '@/stores/auth';
  import { notify } from '@/stores/notifier';
  import { resolveSafeRedirect } from '@/utils/auth-redirect';

  const formRef = ref<{ validate: () => Promise<{ valid: boolean }>; $el?: HTMLElement } | null>(
    null
  );
  const form = ref(false);
  const showPassword = ref(false);
  const loading = ref(false);
  const credentials = ref({
    username: '',
    password: '',
  });

  const route = useRoute();
  const router = useRouter();
  const authStore = useAuthStore();

  const required = (v: string): boolean | string => !!v?.trim() || '此项为必填项';

  async function login() {
    if (loading.value) return;
    const result = await formRef.value?.validate();
    if (result && !result.valid) {
      const firstInvalid = formRef.value?.$el?.querySelector<HTMLElement>(
        '[aria-invalid="true"], .v-input--error input'
      );
      firstInvalid?.focus();
      return;
    }

    loading.value = true;
    try {
      const res = await authService.login({
        username: credentials.value.username.trim(),
        password: credentials.value.password,
      });
      authStore.applyLogin(res.token, res.user, res.operateSources || []);
      const redirect = resolveSafeRedirect(route.query.redirect);
      await router.replace(redirect);
    } catch (err: any) {
      notify(err?.message || '登录失败', 'error');
    } finally {
      loading.value = false;
    }
  }
</script>

<style scoped>
  .login-container {
    min-height: 100vh;
    width: 100%;
    display: grid;
    grid-template-columns: minmax(0, 1.1fr) minmax(360px, 0.9fr);
    background: rgb(var(--v-theme-background));
  }

  .login-brand {
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: 28px;
    padding: 64px clamp(40px, 7vw, 112px);
    background:
      radial-gradient(circle at 18% 18%, rgba(var(--v-theme-primary), 0.16), transparent 42%),
      radial-gradient(circle at 82% 82%, rgba(var(--v-theme-info), 0.1), transparent 46%),
      rgb(var(--v-theme-surface));
    border-inline-end: 1px solid var(--ds-border-subtle);
  }

  .brand-lockup {
    display: inline-flex;
    align-items: center;
    gap: 12px;
  }

  .brand-mark {
    width: 40px;
    height: 40px;
    border-radius: 11px;
  }

  .brand-name {
    font-size: 18px;
    font-weight: 700;
    color: rgb(var(--v-theme-on-surface));
    letter-spacing: 0.1px;
  }

  .brand-sub {
    margin-top: 3px;
    font-size: 12px;
    color: var(--ds-text-3);
  }

  .brand-message h2 {
    margin: 0;
    max-width: 560px;
    font-size: clamp(26px, 3vw, 38px);
    line-height: 1.22;
    font-weight: 700;
    letter-spacing: -0.02em;
    color: rgb(var(--v-theme-on-surface));
  }

  .brand-message p {
    max-width: 520px;
    margin: 14px 0 0;
    font-size: 14px;
    line-height: 1.8;
    color: var(--ds-text-2);
  }

  .brand-points {
    display: flex;
    flex-direction: column;
    gap: 12px;
    margin: 0;
    padding: 0;
    list-style: none;
    color: var(--ds-text-2);
    font-size: 13px;
  }

  .brand-points li {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .brand-points .v-icon {
    color: rgb(var(--v-theme-primary));
  }

  .brand-meta {
    display: inline-flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 14px;
    font-size: 12px;
    color: var(--ds-text-3);
  }

  .brand-meta a {
    color: rgb(var(--v-theme-primary));
    text-decoration: none;
  }

  .login-panel {
    align-self: center;
    width: min(420px, calc(100% - 48px));
    margin: 0 auto;
    padding: 40px 36px 32px;
    border-radius: 16px;
    border: 1px solid var(--ds-border-default);
    background: rgb(var(--v-theme-surface));
    box-shadow: 0 18px 48px rgba(2, 6, 23, 0.08);
  }

  .panel-head h1 {
    margin: 0;
    font-size: 22px;
    font-weight: 600;
    color: rgb(var(--v-theme-on-surface));
  }

  .panel-head p {
    margin: 8px 0 24px;
    font-size: 13px;
    color: var(--ds-text-2);
  }

  .login-form {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .password-toggle {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    padding: 4px;
    border: none;
    border-radius: var(--ds-radius-sm);
    background: transparent;
    color: var(--ds-text-2);
    cursor: pointer;
  }

  .password-toggle:hover {
    color: rgb(var(--v-theme-on-surface));
  }

  .login-btn {
    margin-top: 18px;
    height: 46px;
    font-weight: 600;
    letter-spacing: 0;
  }

  .panel-foot {
    display: flex;
    justify-content: center;
    gap: 4px;
    margin-top: 22px;
    font-size: 12px;
    color: var(--ds-text-3);
  }

  .panel-foot a {
    color: rgb(var(--v-theme-primary));
    text-decoration: none;
  }

  @media (max-width: 960px) {
    .login-container {
      grid-template-columns: 1fr;
    }

    .login-brand {
      display: none;
    }

    .login-panel {
      margin-top: 12vh;
      margin-bottom: 12vh;
    }
  }

  @media (max-width: 480px) {
    .login-panel {
      width: calc(100% - 32px);
      padding: 28px 20px 24px;
    }
  }
</style>
