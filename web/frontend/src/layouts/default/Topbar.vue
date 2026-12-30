<template>
  <v-app-bar app color="surface" class="topbar-bar" elevation="0">
    <template #default>
      <v-btn
        v-if="compactNav"
        class="mr-1"
        icon="mdi-menu"
        variant="text"
        aria-label="打开导航菜单"
        @click="drawerOpen = true"
      />
      <router-link to="/" class="brand-lockup" :aria-label="`${APP_NAME} 首页`">
        <img :src="APP_LOGO" class="brand-mark" alt="" width="28" height="28" />
        <span class="brand-copy">
          <span class="brand-name">{{ APP_NAME }}</span>
          <span v-if="!compactNav" class="brand-sub">{{ APP_SUBTITLE }}</span>
        </span>
        <span v-if="showEnv" class="brand-env">{{ APP_ENV_LABEL }}</span>
      </router-link>
      <NavCluster v-if="!compactNav" :items="navItems" />
    </template>

    <template #append>
      <v-chip
        v-if="authStore.authChecked && !authStore.authEnabled"
        size="small"
        variant="tonal"
        color="warning"
        prepend-icon="mdi-shield-off-outline"
        class="mr-2"
      >
        免认证模式
      </v-chip>
      <v-btn
        icon
        :title="isDarkTheme ? '切换为浅色模式' : '切换为深色模式'"
        :aria-label="isDarkTheme ? '切换为浅色模式' : '切换为深色模式'"
        @click="toggleTheme"
      >
        <v-icon>mdi-theme-light-dark</v-icon>
      </v-btn>
      <v-btn
        v-if="authStore.authChecked && !authStore.authEnabled"
        icon
        title="系统版本"
        aria-label="系统版本"
        @click="versionDialog = true"
      >
        <v-icon>mdi-information-outline</v-icon>
      </v-btn>
      <UserMenu v-else-if="authStore.isLoggedIn" @logout="logout" />
      <v-btn v-else-if="authStore.authEnabled" class="top-nav-btn" variant="text" @click="goLogin">
        登录
      </v-btn>
    </template>
  </v-app-bar>

  <NavDrawer v-model="drawerOpen" :items="navItems" />
  <VersionDialog v-model="versionDialog" />
</template>

<script setup lang="ts">
  import { computed, ref, watch } from 'vue';
  import { useRoute, useRouter } from 'vue-router';
  import { useDisplay } from 'vuetify';
  import { useAppTheme } from '@/composables/useAppTheme';
  import { APP_LOGO, APP_NAME, APP_SUBTITLE } from '@/config/branding';
  import { buildNavMenu, type NavItem } from '@/config/navigation';
  import { APP_ENV, APP_ENV_LABEL } from '@/config/version';
  import { useAuthStore } from '@/stores/auth';
  import NavCluster from './NavCluster.vue';
  import NavDrawer from './NavDrawer.vue';
  import UserMenu from './UserMenu.vue';
  import VersionDialog from './VersionDialog.vue';

  const router = useRouter();
  const route = useRoute();
  const { width } = useDisplay();

  const compactNav = computed(() => width.value < 1000);
  const showEnv = computed(() => APP_ENV !== 'production');
  const drawerOpen = ref(false);
  const versionDialog = ref(false);

  watch(
    () => route.fullPath,
    () => {
      drawerOpen.value = false;
    }
  );

  const authStore = useAuthStore();
  const { isDarkTheme, toggleTheme } = useAppTheme();

  const navItems = computed<NavItem[]>(() =>
    buildNavMenu(router.getRoutes(), {
      role: authStore.role,
      authEnabled: authStore.authEnabled,
    })
  );

  const logout = () => {
    authStore.logout();
    router.replace('/login');
  };

  const goLogin = () => {
    router.replace('/login');
  };
</script>

<style lang="scss" scoped>
  @use './topbar-menu-shared' as *;

  .topbar-bar {
    position: fixed !important;
    top: 0 !important;
    left: 0;
    right: 0;
    z-index: 1005;
    border-bottom: 1px solid rgba(var(--v-theme-on-surface), 0.16);
  }

  .topbar-bar :deep(.v-toolbar__content) {
    padding-inline: 20px;
  }

  .topbar-bar :deep(.v-toolbar__append) {
    margin-inline-end: 0;
  }

  @media (max-width: 760px) {
    .topbar-bar :deep(.v-toolbar__content) {
      padding-inline: 12px;
    }
  }

  .brand-lockup {
    display: inline-flex;
    align-items: center;
    gap: 9px;
    min-width: 0;
    margin-inline-end: 18px;
    color: inherit;
    text-decoration: none;
  }

  .brand-mark {
    width: 28px;
    height: 28px;
    border-radius: 8px;
    flex: none;
  }

  .brand-copy {
    display: inline-flex;
    flex-direction: column;
    min-width: 0;
    line-height: 1.1;
  }

  .brand-name {
    font-size: 15px;
    font-weight: 700;
    letter-spacing: 0.1px;
    color: rgb(var(--v-theme-on-surface));
    white-space: nowrap;
  }

  .brand-sub {
    margin-top: 2px;
    font-size: 11px;
    color: var(--ds-text-3);
    white-space: nowrap;
  }

  .brand-env {
    margin-inline-start: 2px;
    padding: 1px 6px;
    border-radius: 999px;
    font-size: 10px;
    font-weight: 600;
    color: rgb(var(--v-theme-warning));
    background: rgba(var(--v-theme-warning), 0.12);
    white-space: nowrap;
  }

  @media (max-width: 1280px) {
    .brand-sub {
      display: none;
    }

    .brand-lockup {
      margin-inline-end: 10px;
    }
  }

  .topbar-bar :deep(.top-nav-btn) {
    border-radius: 8px;
    min-height: 34px;
    font-weight: 500;
  }

  .topbar-bar :deep(.top-nav-btn--active) {
    background: rgba(var(--v-theme-primary), 0.1) !important;
    color: rgb(var(--v-theme-primary)) !important;
    font-weight: 600;
  }

  .topbar-bar :deep(.top-nav-btn--active .v-btn__overlay) {
    opacity: 0 !important;
  }
</style>
