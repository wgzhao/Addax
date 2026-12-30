<template>
  <v-menu offset-y :min-width="0">
    <template #activator="{ props }">
      <v-btn
        v-bind="props"
        class="top-nav-btn user-menu-btn"
        variant="text"
        prepend-icon="mdi-account-circle-outline"
        append-icon="mdi-chevron-down"
        aria-label="账号菜单"
      >
        {{ authStore.displayName || authStore.currentUserName }}
      </v-btn>
    </template>
    <v-list density="compact" nav class="top-nav-menu-list user-nav-menu-list">
      <v-list-item
        class="top-nav-menu-item"
        prepend-icon="mdi-account-circle-outline"
        slim
        @click="router.push('/account')"
      >
        <v-list-item-title>我的账号</v-list-item-title>
      </v-list-item>
      <v-divider class="my-1" />
      <v-list-item
        class="top-nav-menu-item"
        prepend-icon="mdi-information-outline"
        slim
        @click="versionDialog = true"
      >
        <v-list-item-title>系统版本</v-list-item-title>
      </v-list-item>
      <v-list-item
        class="top-nav-menu-item"
        prepend-icon="mdi-message-text-outline"
        slim
        @click="openFeedback"
      >
        <v-list-item-title>问题反馈</v-list-item-title>
      </v-list-item>
      <v-list-item
        class="top-nav-menu-item"
        prepend-icon="mdi-logout"
        slim
        @click="$emit('logout')"
      >
        <v-list-item-title>注销</v-list-item-title>
      </v-list-item>
    </v-list>
  </v-menu>

  <VersionDialog v-model="versionDialog" />
</template>

<script setup lang="ts">
  import { ref } from 'vue';
  import { useRouter } from 'vue-router';
  import { APP_SUPPORT_URL } from '@/config/branding';
  import { useAuthStore } from '@/stores/auth';
  import VersionDialog from './VersionDialog.vue';

  defineEmits(['logout']);

  const router = useRouter();
  const authStore = useAuthStore();
  const versionDialog = ref(false);

  const openFeedback = () => {
    window.open(APP_SUPPORT_URL, '_blank', 'noopener');
  };
</script>

<style lang="scss" scoped>
  @use './topbar-menu-shared' as *;
</style>
